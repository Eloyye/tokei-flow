# Advanced Interactive Scheduling

[Documentation index](../README.md) · [Roadmap](../roadmap.md) · [Rust scheduling core](../../crates/tokeiflow/src/coordinator/scheduling.rs) · [Shared fixture](../../fixtures/scheduling-v1.json) · [Acceptance matrix](../verification/strategy.md#acceptance-matrix)

TokeiFlow provides four opt-in scheduling controls on [`Coordinator`](../../crates/tokeiflow/src/coordinator/mod.rs) while preserving default identity semantics, publication guards, and durable storage boundaries:

1. **Configurable named execution pools (Q43)** isolate interactive work from slow or saturated background work using independent concurrency limits, bounded queues, aging quanta, speculative caps, and dedicated host worker executors.
2. **Dynamic 4-level priorities with starvation-free aging (Q40)** order queued demand across `Background`, `Normal`, `High`, and `Critical`, propagate demand urgency upward onto queued dependencies (priority inheritance), and bound wait time so lower-priority demand never starves under bursts.
3. **Isolated transient preview scopes (Q37, A17)** layer temporary scrubbing input overrides over committed state without mutating committed snapshots, committed bindings, the authoritative catalog, or persistent storage until the host explicitly commits.
4. **Bounded speculative prefetch (Q41, A17)** warms opt-in in-memory targets behind strict authorization gates, strictly yields to and is evicted by real demand, never writes to persistent storage while purely speculative, coalesces and promotes to real demand on arrival, and cancels promptly when navigation moves away.

## Quick example

```python
import tokeiflow as tf

graph = tf.GraphBuilder(workspace="m6-demo")
graph.add_input("slider", int, 10)
graph.add_input("next_seg", int, 20)

@graph.computation("render", version=(1, 0, 0), inputs={"x": int}, output=int, cache="combined")
def render(x):
    return x * 10

graph.add_node("live", "render", {"x": "slider"})
graph.add_node("seg_next", "render", {"x": "next_seg"})

pools = {
    "interactive": tf.PoolConfig(max_concurrency=2, max_queue_size=32, fairness_aging_steps=2),
    "background": tf.PoolConfig(
        max_concurrency=1, max_queue_size=32, max_speculative_concurrency=1
    ),
}
policies = {
    "live": tf.NodePolicy(pool="interactive", priority="critical", execution="latest_only"),
    "seg_next": tf.NodePolicy(pool="background", priority="background", allow_speculative=True),
}

with graph.build_coordinator(pools=pools, policies=policies, preview_capacity=16) as coord:
    # 1. Speculatively warm the next segment in memory (never writes persistent storage).
    coord.set_prefetch_window(["seg_next"])

    # 2. Scrub interactively inside an isolated transient scope (zero catalog/storage writes).
    with coord.begin_transient_scope() as scope:
        for val in (11, 12, 13):
            scope.set_input("slider", val)
            preview = scope.request("live")
            assert preview.is_transient and preview.freshness == "Provisional"
        # Promote atomically on release, or omit commit() to discard on context exit.
        scope.commit()

    # 3. Dynamic reprioritization if the user focuses a background target.
    coord.set_target_priority("seg_next", "high")
    assert coord.request("live").value == 130
```

In Rust, configure pools on `CoordinatorConfig::pool(PoolId, PoolConfig)` and assign nodes via `NodePolicy::pool`, `NodePolicy::priority`, and `NodePolicy::allow_speculative`. Supply custom per-pool adapters with `Coordinator::with_pool_adapters`, manage scopes via `Coordinator::begin_transient_scope` (`TransientScope`), reprioritize via `Coordinator::set_target_priority` / `RequestHandle::set_priority` / `Subscription::set_priority`, and manage prefetch windows via `Coordinator::prefetch`, `Coordinator::set_prefetch_window`, `Coordinator::cancel_speculative_for`, and `Coordinator::cancel_all_speculative`. Inspect live pool queues and budgets with `Coordinator::inspect_scheduler`.

## Configurable execution pools (Q43)

Every node belongs to a named [`PoolId`](../../crates/tokeiflow/src/id.rs) (default `"default"`). `CoordinatorConfig::validate()` rejects undeclared node or default pools, zero concurrency, and zero queue size before construction.

| Pool setting | Default | Purpose |
|---|---|---|
| `max_concurrency` | `CoordinatorConfig::max_concurrency` (`4`) | Maximum simultaneously running attempts in this pool |
| `max_queue_size` | `CoordinatorConfig::max_queue_size` (`1024`) | Bounded ready-queue capacity for this pool |
| `fairness_aging_steps` | `CoordinatorConfig::fairness_aging_steps` (`4`) | Dispatches waited per +1 priority boost (`0` disables aging) |
| `max_speculative_concurrency` | `min(max_concurrency, max_speculative_in_flight)` | Per-pool concurrent speculative cap |

`Coordinator::with_config`, `Coordinator::with_storage`, and Python's `GraphBuilder.build_coordinator` construct a dedicated `ThreadPoolExecutor` per named pool so blocked or saturated background workers cannot stall interactive pool workers or trigger `QueueSaturated` on interactive targets.

## Dynamic priorities and starvation-free fairness (Q40)

Demand work carries one of four priorities: `Background` (0), `Normal` (1), `High` (2), `Critical` (3). Effective priority for an attempt is the maximum of:

- any dynamic target override (`set_target_priority` / `clear_target_priority`),
- every attached consumer's explicit priority (`RequestOptions::priority`, `RequestHandle::set_priority`, `subscribe_with`, `Subscription::set_priority`), or the consumer target's effective priority (inheriting urgency onto queued upstream dependencies), and
- the node's static `NodePolicy::priority` when no override is present.

Queued demand is ordered by `effective_demand_rank(priority, waited_dispatches, aging_quantum) = min(priority.rank() + waited_dispatches / aging_quantum, Critical.rank())`, breaking ties by oldest `enqueue_seq` (FIFO). With `aging_quantum > 0`, waiting `3 * aging_quantum` dispatches lifts even `Background` demand to `Critical` rank, guaranteeing bounded wait and zero starvation against both co-enqueued and newly arriving `Critical` bursts. During attempt completion, ready downstream nodes enter the queue before pool pumping so high-priority continuations compete fairly rather than losing slots to lower-priority queued items.

## Isolated transient preview scopes (Q37, A17)

`Coordinator::begin_transient_scope()` returns a [`TransientScope`](../../crates/tokeiflow/src/coordinator/mod.rs) layering temporary input overrides (`set_input`, `set_input_absent`, `set_input_unavailable`, `set_input_failed`, `clear_override`) on top of the committed input snapshot.

- **Strict isolation:** committed snapshots, committed bindings, `Coordinator::status`, `Coordinator::verify_clean`, and strict subscriptions remain completely untouched while a scope is open.
- **Explicit freshness tagging:** any output affected by a transient override returns `Freshness::Provisional`, `ProvisionalReason::TransientOverride`, and `transient_scope = Some(scope_id)` (`snapshot.is_transient() == true`), even if queried under `ReadMode::Strict`, so export paths checking `is_current()` can never mistake a transient scrub preview for committed evidence.
- **Bounded preview retention & zero durable writes:** transient outputs may read the authoritative `Catalog` read-only for unaffected subgraphs, retain transient results only in the bounded LRU `PreviewCache` (or scope-local generation cache for `CachePolicy::Disabled`), and **never** write to the authoritative `Catalog` or M4 persistent `Storage`.
- **Policy adherence & host lifecycle:** `Manual` and `LatestOnly` policies continue to apply inside transient scopes; rapid override updates cancel obsolete transient attempts immediately. `commit()` atomically promotes all layered overrides into the committed snapshot, closes the scope, and notifies affected subscribers. `discard()` (also triggered automatically on `Drop` or Python `with`/`async with` exit) cancels active transient attempts and discards overrides cleanly; subsequent calls on a closed scope fail with `TransientScopeClosed` (`TransientScopeClosedError` in Python).

## Bounded speculative prefetch (Q41, A17)

Speculative prefetch is **off by default** (`NodePolicy::allow_speculative == false`) and strictly bounded by global (`max_speculative_in_flight`, `max_speculative_queued`) and per-pool (`max_speculative_concurrency`) caps.

- **Authorization gate (`evaluate_prefetch_authorization`):** `prefetch(target)` admits new speculative work **only** when the node explicitly opted in, does **not** use `ExecutionPolicy::Manual`, retains in memory (`InMemory` or `Combined` — never `Disabled` or `Persistent`-only), its pool allows speculative work, inputs are ready, the key is neither conflicted nor latched-failed, no compatible entry is already cached or in flight, and speculative budgets have room.
- **Demand dominance & eviction:** queued speculative jobs strictly rank below every demand job. If real demand arrives when a pool queue is full, the coordinator evicts the newest queued speculative entry rather than failing real demand with `QueueSaturated`.
- **Zero persistent writes while speculative:** purely speculative completions retain in the in-memory `Catalog` only and never write to M4 persistent `Storage`, never latch failures, and never publish unsolicited strict events.
- **Coalescing, promotion, and navigation cancellation:** if real demand arrives for a running or queued speculative attempt, it coalesces onto the same `AttemptId`, promotes the attempt to real demand (`PrefetchStatus::Promoted`), frees the speculative budget slot, and shields it from `cancel_all_speculative()` / `cancel_speculative_for()`. Declarative `set_prefetch_window(targets)` cancels speculative predictions outside the new window while preserving overlapping predictions without thrashing.

## Verification and adoption

The [Rust integration suite](../../crates/tokeiflow/tests/scheduling.rs), [shared conformance suite](../../crates/tokeiflow/tests/conformance.rs), and [Python tests](../../python/tests/test_scheduling.py) replay [`fixtures/scheduling-v1.json`](../../fixtures/scheduling-v1.json) and verify pool isolation, dynamic priority inheritance, starvation bounds, transient isolation with zero durable writes, speculative eviction/promotion/windowing, and multi-threaded scrub/navigation stress.

```sh
cargo test --locked --all-features --test scheduling --test conformance
cargo kani --lib -p tokeiflow --harness prove_m6_
cargo run --locked --release --example scheduling_trial
cargo bench --locked --bench scheduling_benchmarks
python python/check_wheel.py
```

### Formal verification & exhaustive truth tables

Three new pure M6 decision predicates in [`crates/tokeiflow/src/decision.rs`](../../crates/tokeiflow/src/decision.rs) are covered by exhaustive unit tests (2,048-state prefetch authorization table, 256-state M6 retention table, and queue selection/eviction cases) and three Kani formal proof harnesses (executed in CI on `main`):

- `prove_m6_queue_selection_fairness_and_dominance`: proves demand strictly dominates speculative work, speculative capacity gates speculative dispatch, speculative eviction never selects demand, and an older `Background` job waiting `3 * aging_quantum` dispatches beats any newer `Critical` job regardless of that newer job's wait count.
- `prove_m6_prefetch_authorization_soundness`: proves `PrefetchAuthDecision::Admit` holds if and only if all 11 opt-in, local-execution, policy, memory-cache, readiness, conflict, failure, deduplication, and budget conditions hold.
- `prove_m6_retention_storage_isolation`: proves transient and provisional outputs never write to the authoritative `Catalog` or persistent `Storage`, and purely speculative outputs never write to persistent `Storage`.

### Synthetic trial (`scheduling_trial`)

The release example exercises starvation-free aging, 100-step transient scrubbing with a 16-entry preview budget, and sequential vs jump-away prefetch windowing:

| Check | Measured outcome |
|---|---|
| Starvation-free aging (`aging_steps = 2`, 12 `Critical` tasks) | `bg_task` dispatched at index `7 / 13` (bounded wait, zero starvation) |
| 100-step isolated transient scrub (`max_preview_entries = 16`) | `16 / 16` preview entries retained, `83` LRU evictions, `0` committed catalog entries added, `verify_clean` matched |
| Speculative prefetch windowing (4 sequential + 2-item jump away) | `4 / 4` sequential warm hits, `2 / 2` jump-away predictions cancelled before execution (`0` wasted executions) |

### Release benchmarks (`scheduling_benchmarks`)

Measured on Linux 6.18.65 x86_64, Intel Xeon CPU @ 2.30 GHz (4 vCPUs), 15 GiB RAM, `rustc 1.100.0`, release/bench profile (`cargo bench --locked --bench scheduling_benchmarks`):

| Workload | Execs/iter | p50 (µs) | p95 (µs) | Max (µs) |
|---|---:|---:|---:|---:|
| `interactive_under_2ms_bg_burst_shared_pool` | 1 | 2,534.64 | 2,743.41 | 2,873.63 |
| `interactive_under_blocked_bg_dedicated_pool` | 1 | 113.24 | 180.50 | 505.75 |
| `priority_aging_dispatch_64_mixed_jobs` | 64 | 3,839.97 | 4,871.43 | 6,993.25 |
| `transient_scrub_100_unique_edits_bounded16` | 100 | 3,486.75 | 3,964.52 | 5,179.29 |
| `transient_scrub_preview_cache_hit_1step` | 0 | 15.89 | 18.49 | 69.10 |
| `speculative_prefetched_warm_hit_1seg` | 0 | 9.63 | 10.55 | 57.15 |
| `prefetch_window_slide_and_cancel_24seg` | 0 | 181.15 | 256.92 | 387.19 |

**Adoption decision.** Adopt named execution pools, dynamic priorities with aging, and isolated transient preview scopes whenever interactive scrubbing or background contention is present: dedicated pools cut interactive p95 latency from `2.74 ms` to `0.18 ms` (15× faster) even against completely blocked background workers, and 100-step transient scrubbing completes in `3.96 ms` p95 (~40 µs/step) with strictly bounded preview memory and zero durable storage pollution. Keep speculative prefetch explicitly opt-in (`allow_speculative = false` by default) and enable it only on targets whose real host navigation hit rate justifies background CPU/memory use; drop prefetch on targets where jump-away rates cause more wasted compute than saved wait time.
