# M3 · Interactive coordinator, previews, and two-stage trial

[Roadmap](../roadmap.md) · [M3 findings](M3-findings.md) · [RFC 0001](../rfcs/0001-tokeiflow.md) · [M2 Python guide](M2-python.md) · [M1 core design](M1-core.md)

**M3 completes the first usable TokeiFlow MVP.** It adds a single authoritative interactive `Coordinator` on top of the M1 evaluator and M2 Python boundary with concurrent host workers, reactive subscriptions, sync and async requests, bounded work sharing, generation-checked publication authority, opt-in provisional previews, strict read isolation, bounded automatic and explicit retry semantics, all five execution policies, and a four-step two-stage integration trial.

---

## 1. Architecture and authority boundaries

- **Single authoritative state owner:** [`Coordinator`](../../crates/tokeiflow/src/coordinator/mod.rs) serializes all graph, catalog, generation, attempt, subscription, and preview-cache transitions behind one internal state mutex. Every side effect—worker job submission, cancellation tokens, request completion callbacks, subscription notifications, and wakers—is collected as an `OutboundAction` and executed strictly *after* releasing the state lock.
- **Pluggable host execution and time:** Workers run behind [`ExecutionAdapter`](../../crates/tokeiflow/src/executor.rs) (`ThreadPoolExecutor` for production concurrency; `ManualExecutor` for deterministic out-of-order testing). Virtual/real timers run behind [`Clock`](../../crates/tokeiflow/src/clock.rs) (`SystemClock` with a lazy timer thread; `ManualClock` for zero-sleep deterministic tests). Zero new third-party Rust crates were added.
- **Publication authority:** Every attempt captures `(SessionEpoch, Generation, ComputationKey, AttemptId)` at launch. Before any completion can become a target's current binding, [`evaluate_publication_authority`](../../crates/tokeiflow/src/decision.rs) verifies matching epoch, generation, key, active attempt ownership, valid output, absence of conflicts, non-cancellation, and non-provisional status. Late `A -> B -> A` completions and cancelled or provisional runs can never publish as current.
- **Separate bounded preview cache:** Provisional previews live in a dedicated LRU [`PreviewCache`](../../crates/tokeiflow/src/preview.rs) keyed by a domain-separated `PROVISIONAL_KEY`. [`evaluate_retention_authority`](../../crates/tokeiflow/src/decision.rs) guarantees provisional outputs never enter the authoritative `Catalog`, and [`evaluate_preview_eligibility`](../../crates/tokeiflow/src/decision.rs) guarantees `ReadMode::Strict` never receives a provisional preview.
- **Independent freshness and work status:** `TargetSnapshot` separates `freshness` (`Current`, `Provisional`, `Unavailable`) from `work_status` (`Idle`, `Queued`, `Debouncing`, `Running`, `PendingUpstream`, `Completed`, `Cancelled`, `Failed`, `Blocked`). When an upstream fails and a preview rule permits `allow_on_failed`, a `Preview` consumer receives the marked provisional value *alongside* the visible underlying `failure` metadata while `Strict` consumers observe the failure directly.

---

## 2. Policies and lifecycle semantics

| Dimension | Options | Behavior |
|---|---|---|
| **Execution policy** (`ExecutionPolicy`) | `Immediate`, `OnDemand` (default), `Manual`, `LatestOnly`, `Debounced { delay }` | Controls when active demand dispatches work. `LatestOnly` collapses rapid edit bursts into at most one queued successor after an in-flight run; `Debounced` resets a quiet window per edit; `Manual` runs only on explicit `trigger()` or `trigger_manual=True`. |
| **Supersession policy** (`SupersessionPolicy`) | `CancelCooperative` (default), `CompleteForReuse` | Applied when edits advance a target's generation or the last consumer detaches. `CancelCooperative` signals the `CancellationToken` and discards late outputs; `CompleteForReuse` lets the attempt finish and retain validated evidence in the catalog without publishing it as current for the newer generation. |
| **Read mode** (`ReadMode`) | `Strict` (default), `Preview` | `Strict` requires current validated evidence for every reachable input (safe for exports and durable host caches). `Preview` allows marked provisional previews when the target declares an explicit `PreviewRule` covering the pending or failed port(s). |
| **Failure & retry** (`RetryPolicy`) | `RetryPolicy::none()` (default), `RetryPolicy::bounded(max_auto_retries, backoff)` | Non-retryable failures are latched and preserved across repeated reads without retry storms. Explicitly safe temporary failures (`ComputationError::TemporaryFailure` / Python `tf.TemporaryFailure`) auto-retry up to `max_auto_retries` with bounded backoff. Explicit `retry(target)` clears retryable failures and coalesces concurrent callers onto at most one new attempt. |
| **Bounds** (`CoordinatorConfig`) | `max_concurrency`, `max_queue_size`, `max_event_buffer`, `max_preview_entries` | Queue saturation returns structured `QueueSaturated` errors; preview cache evicts LRU entries cleanly; lagging subscribers receive `EventsLagged { dropped }` and recover with `sub.snapshot()`. |

---

## 3. Rust interactive API

```rust
use tokeiflow::{
    ComputationDefinition, Coordinator, CoordinatorConfig, ExecutionPolicy, GraphBuilder,
    InputState, NodeBuilder, NodePolicy, PreviewRule, ReadMode, Scope, SemanticVersion,
    SupersessionPolicy,
};

// Build graph (identical to M1; cooperative callbacks may use .build_interactive(|inv, ctx| ...))
let policy = NodePolicy::new()
    .execution(ExecutionPolicy::OnDemand)
    .supersession(SupersessionPolicy::CompleteForReuse)
    .preview(PreviewRule::for_ports(["players"]));
let config = CoordinatorConfig::new()
    .node_policy("seg145/flight", policy);
let coord = Coordinator::with_config(graph, config)?;

// Synchronous or async (std::future::Future) requests
let snap = coord.request("seg145/flight", ReadMode::Strict)?;
let handle = coord.request_async("seg145/flight", ReadMode::Preview)?;
let preview = handle.wait()?; // or `handle.await?` inside any async runtime

// Reactive subscriptions (auto-detach on Drop)
let sub = coord.subscribe("seg145/flight", ReadMode::Preview)?;
let status = sub.snapshot()?;
let maybe_event = sub.try_recv(); // or `sub.next_event().await`

// Clean verification without mutating catalog evidence
assert!(coord.verify_clean("seg145/flight")?.matches);
coord.shutdown();
```

Run the standalone Rust walkthrough:

```sh
cargo run --locked --example interactive_trial
```

---

## 4. Python sync and `asyncio` API

All M2 synchronous `GraphBuilder.build() -> Engine` APIs remain unchanged and backwards-compatible. Call `GraphBuilder.build_coordinator(...)` to construct an authoritative M3 `Coordinator`:

```python
import asyncio
import tokeiflow as tf

graph = tf.GraphBuilder(workspace="demo-match")
graph.add_input("shots", int, 11)
graph.add_input("players", int, 7)

@graph.computation(
    "ball_flight",
    version=(1, 0, 0),
    inputs={"shots": int},
    optional={"players": int},
    output=int,
)
def ball_flight(shots: int, players: int | None) -> int:
    tf.report_progress(0.5, "fitting")
    if tf.is_cancelled():
        raise tf.RequestCancelledError("cancelled")
    return shots * 100 + (0 if players is None else players)

graph.add_node("flight", "ball_flight", {"shots": "shots", "players": "players"})
policy = tf.NodePolicy(
    execution="on_demand",
    supersession="complete_for_reuse",
    preview_ports=["players"],
)

async def main() -> None:
    async with graph.build_coordinator(policies={"flight": policy}) as coord:
        # 1. Strict current read
        current = await coord.request_async("flight", mode="strict")
        assert current.is_current and current.value == 1107

        # 2. Hold players pending, edit shots -> shared provisional preview
        coord.set_input("players", tf.pending("P8"))
        coord.set_input("shots", 12)
        preview = await coord.request_async("flight", mode="preview")
        assert preview.is_provisional and preview.value == 1207
        assert coord.status("flight", mode="strict").freshness == "Unavailable"

        # 3. Reactive async event stream
        async with coord.subscribe("flight", mode="preview") as sub:
            coord.set_input("players", 9)
            async for ev in sub:
                if "ResultPublished" in ev["kind"]:
                    break

asyncio.run(main())
```

### GIL, cancellation, and GC safety guarantees

- **Deadlock-free GIL release:** Every blocking coordinator, request, and subscription wait (`request`, `RequestHandle.result`, `Subscription.next_event`, `verify_clean`, `shutdown`, and `tf.report_progress`) releases the Python GIL via `py.detach`, allowing background Rust worker threads to call Python callbacks without lock-order inversion. `NativeCoordinator`'s `Drop` uses non-blocking shutdown (`Coordinator::shutdown_nonblocking`) so garbage collection never joins a worker waiting on the GIL.
- **Native `asyncio` cancellation:** Cancelling an `asyncio.Task` awaiting a `RequestHandle` immediately cancels the underlying Rust handle, propagating cooperative cancellation (`tf.is_cancelled()`) if no other consumer shares the attempt.
- **Lossless cyclic GC:** The native bridge holds only a Python `weakref` to the coordinator's callback registry (`_FunctionsHolder`), so cyclic references between host objects and bound computation methods remain collectable by Python's GC while live `RequestHandle`s and `Subscription`s keep the coordinator alive.
- **Redacted diagnostics:** Unhandled Python callback exceptions inside coordinator workers are recorded with a safe generic message (`"Python callback failed"`) so private input payloads and tracebacks do not leak into metadata or subscription events. Callbacks opting into bounded automatic retry raise `tf.TemporaryFailure(code, message)`.
- **Deterministic testing:** Pass `manual_clock=True` to `build_coordinator(...)` to drive `Debounced` delays and retry backoffs deterministically via `coord.advance_clock(seconds)` and `coord.poll_timers()`.

---

## 5. Two-stage integration trial and rollback

Both [`crates/tokeiflow/tests/two_stage_trial.rs`](../../crates/tokeiflow/tests/two_stage_trial.rs) and [`python/examples/two_stage_trial.py`](../../python/examples/two_stage_trial.py) exercise the four-step Roadmap M3 sequence using synthetic host adapters (zero dependency on `pb-tokei`):

1. **Shadow read-only planner replay:** Replay host inputs through `plan()` with zero executions or writes while legacy paths remain authoritative.
2. **Reversible rollout:** Enable `ball_flight` first while `automatic_events` stays legacy, then enable `automatic_events` on the *same* shared `Coordinator` while keeping the host's authoritative durable cache isolated (written only on validated `Current` outputs).
3. **Interactive stress sequence:** Hold player solve `P8` pending, issue repeated reads across both stages (sharing one cached provisional preview per stage), apply a bounce edit (`S12`) that updates only `flight` without touching `events`, verify strict export isolation, supersede `P8` with `P9`, verify clean-run parity (`verify_clean`), and undo back to `(P7, S11)` with zero executions.
4. **Clean rollback:** Disable the feature flag (`RolloutMode::LegacyOnly`) and verify the original host path resumes with all user edits intact, zero paid-work duplication, and zero provisional artifacts in durable storage.
