# Authorized External Execution

[Documentation index](../README.md) · [Roadmap](../roadmap.md) · [Rust module](../../crates/tokeiflow/src/external/mod.rs) · [Python module](../../python/tokeiflow/_external.py) · [Shared fixture](../../fixtures/external-v1.json) · [Acceptance matrix](../verification/strategy.md#acceptance-matrix)

TokeiFlow supports graph computations that only an external service can run, such as a remote GPU job that costs money. It describes the missing work, checks the host's approval, records every submission durably, and publishes verified results. The host keeps its credentials, prices, spending limits and consent.

Everything here ran against simulated providers. No live service, account or charge was involved, and a live trial still needs its own authorized environment and budget.

## The approval path

External work has one entrance, the `ExternalCoordinator`. It is separate from the `Coordinator` on purpose.

1. **Propose.** List the missing external work of a target with the backend's estimate. This starts, uploads and reserves nothing.
2. **Approve.** The host turns the proposal into an approval that names one proposal, works once and expires.
3. **Dispatch.** Check everything again, ask the host's authority, write each submission to the journal, then contact the backend.
4. **Reconcile.** Ask providers about recorded submissions and publish verified results.

A request, subscription, retry, forced request, transient edit or prefetch never starts external work. It reports `ExternalResultRequired` with the current status: authorization required, in progress, uncertain or cancelling. `Coordinator::verify_clean` reports `requires_external` instead of paying for a second run.

```python
import tokeiflow as tf

graph = tf.GraphBuilder(workspace="m7-demo")
graph.add_input("frames", int, 12)
graph.external("track", version=(1, 0, 0), profile="gpu.track.v1", inputs={"x": int}, output=int)
graph.register("report", lambda x: x + 5, version=(1, 0, 0), inputs={"x": int}, output=int)
graph.add_node("tracks", "track", {"x": "frames"})
graph.add_node("summary", "report", {"x": "tracks"})


class Simulated:
    """Replace this with a client for a real service."""

    def __init__(self):
        self.jobs = {}

    def capabilities(self):
        return tf.BackendCapabilities(revision="prices-2026-12", profiles={"gpu.track.v1"})

    def estimate(self, work):
        return tf.ResourceEstimate(wall_time_ms=90_000, cost=tf.CostEstimate("USD", 120_000))

    def submit(self, submission, work):  # submission is the idempotency token
        self.jobs[submission] = work.inputs["x"] * 10
        return f"job-{len(self.jobs)}"

    def lookup(self, submission, remote_id):
        if submission not in self.jobs:
            return tf.JobStatus.absent()
        return tf.JobStatus.succeeded(remote_id or "job-1", self.jobs[submission])

    def cancel(self, submission, remote_id):
        return False  # this service cannot cancel


def within_budget(proposal, approval):
    cost = proposal.inspect()["total"]["cost"]
    return cost["micros"] <= 500_000 or "over budget"


external = tf.ExternalCoordinator(journal="external-jobs", authority=within_budget)
external.register_backend("gpu", Simulated())

with graph.build_coordinator() as coordinator:
    assert coordinator.request("summary").value is None  # needs authorization

    proposal = external.propose(coordinator, "summary", "gpu", valid_for=600)
    print(proposal.inspect()["total"])  # show this to the operator
    external.dispatch(coordinator, proposal.approve("operator approval 17"))

    external.reconcile(coordinator)
    assert coordinator.request("summary").value == 125
```

In Rust, declare the computation with `ComputationBuilder::build_external(profile)` and use `ExternalCoordinator::open(journal, authority)`. The method names match. The [trial example](../../crates/tokeiflow/examples/external_trial.rs) has a complete `ExternalBackend`.

There is no background thread. The host decides when to reconcile: after a restart, on a provider notification, or on a schedule. `reconcile_one` in Rust, or `reconcile(..., submission=...)` in Python, handles a single job.

## Proposals and approvals (Q46, Q47, A11)

A proposal covers the external work whose inputs are known now. Everything related but left out is listed with a reason: a verified result exists, a submission is active, the same work is already in the proposal, inputs are not ready, local work must run first, or evidence conflicts. When one external result feeds another, propose again after the first arrives.

Dispatch authorizes only when every condition holds. The first failing condition is reported.

| Denied when | Decision |
|---|---|
| This session did not issue the proposal, or no longer holds it | `DeniedMissingProposal` |
| The approval names another workspace or backend | `DeniedScopeMismatch` |
| The proposal was dispatched before | `DeniedAlreadyUsed` |
| The proposal or the approval expired | `DeniedExpired` |
| The proposal contains no work | `DeniedNothingToDispatch` |
| The same work is running or uncertain | `DeniedActiveObligation` |
| Inputs, algorithm, parameters or available results changed | `DeniedChanged` |
| The backend's revision or profiles changed since the estimate | `DeniedBackendChanged` |
| The host's authority said no, failed or answered unclearly | `DeniedByHost` |

- **Evidence and backend terms** are checked again after the authority answers, because a person may take minutes to decide.
- **Proposals live in memory.** After a restart, every earlier approval is invalid. Expiry also counts time the computer spent asleep.
- **Estimates can be unknown.** A missing value stays `None`. A total exists only if every item has one and currencies match, so an unknown price never looks like zero.
- **To run finished work again**, propose it with `force`. This applies to the target itself, needs its own approval, and quarantines both results if they differ.
- **Fifty threads dispatching one approval** start one job per item.

## Submissions and recovery (Q48, Q49, A12)

Each submission is written to the journal as `Uncertain` *before* the backend is contacted. If that write fails, nothing is sent.

| Phase | Meaning | Blocks the same work |
|---|---|---|
| `Uncertain` | The job may or may not exist | Yes |
| `Active` | The provider confirmed the job | Yes |
| `Succeeded` | Finished with a result | A verified result does |
| `Failed` | The job failed, or its result was unusable | No |
| `Cancelled` | The provider confirmed cancellation | No |
| `Rejected`, `Absent` | No job was started | No |
| `Lost` | The provider no longer has a job it once confirmed | No |

A timeout, exception or malformed reply never counts as a refusal. The submission stays `Uncertain` until a lookup finds the job or states that it does not exist. If the provider cannot answer, the host settles it with `confirm_submitted` or `confirm_never_submitted` (`resolve_uncertain` in Rust). TokeiFlow never resubmits by itself, and "does not block" only means that a new proposal and approval are possible.

**Backend requirements.** Pass the submission identifier to the provider as its idempotency token and store it with the job, or a lost reply cannot be matched to its job. Report *absent* only when the job does not exist and cannot appear later. When in doubt, report *unknown*. Return the same result for every lookup of a finished job. A changed result is rejected, or quarantined when another copy is already held.

### Choosing the journal owner

Exactly one owner writes submission records. They are kept apart from result caches, so clearing a cache cannot lose track of a paid job.

- **Your application** implements `JournalAdapter` (`load` and an atomic, durable `commit`). Choose this when the application already manages jobs, as pb-tokei does.
- **`FileJournal`**, or a directory path in Python, keeps a private file in `.tokeiflow-journal`. It takes an exclusive lock, replaces the file atomically with a checksum, and refuses to open damaged data instead of forgetting jobs. It is limited to 32 MiB and rewritten on each change, so `forget` finished submissions. As with the result store, the path must not pass through symbolic links.

Python host adapters must keep the JSON encoding of the full journal load within 32 MiB and each backend estimate within 1 MiB. Prune finished submissions before reaching this limit. Approval references must be nonblank, contain no control characters and fit in 512 UTF-8 bytes.

Records contain identifiers, digests, phases, estimates and the approval reference. They contain no input values, results or provider messages. Do not put secrets or personal data in the approval reference.

## Cancellation, edits and workspace switches (Q50, A12, A15)

- **Cancel** records the intent first and then asks the provider. From that point the result is never published, even if the job finishes. The submission blocks the same work until the provider confirms an outcome.
- **Supersession** is chosen per proposal. By default a job continues after an edit, and its result is kept for reuse if the edit is undone. With `cancel`, the next reconcile asks the provider to stop work that is no longer needed.
- **Leaving a workspace** withdraws its proposals. The host decides whether its jobs keep running (`detach`) or are cancelled. A result is accepted only by a graph with the same workspace, algorithm, version, profile, parameters and inputs.

## Several backends (Q45, Q51, Q52)

Each computation names an execution profile, and a backend must offer that profile to receive the work. The profile is part of the computation's identity, so results are shared between backends only under the same profile. Use the same profile name only when their results are truly interchangeable.

The host picks a backend for every proposal. TokeiFlow never switches backends, balances load or manages clusters.

## Limits

- Coordination covers one process. The journal lock prevents two processes from using one file journal.
- `CachePolicy::Disabled` is rejected for external computations, because a paid result must be kept. With memory caching, results are fetched from the provider again after a restart. Use combined caching to keep them locally.
- The synchronous `Engine` reports external work as blocked. Publishing external results needs a `Coordinator`.
- The library cannot check what a provider charged or whether it honored the idempotency token.

## Verification

```sh
cargo test --locked --all-features --test external --test conformance
cargo kani --tests -p tokeiflow --harness prove_m7_
cargo run --locked --release --all-features --example external_trial
python python/check_wheel.py
```

The [Rust suite](../../crates/tokeiflow/tests/external.rs) and [Python suite](../../python/tests/test_external.py) use a simulated provider that rejects work, loses requests and replies, goes offline, crashes and returns wrong or changing results. They cover each denial, journal failure at each write, restarts, workspace and model switches, races between cancellation and delivery, and 50 concurrent dispatches. A property test runs random histories and checks that no work is ever running twice and no result is published for the wrong inputs. Both languages replay [`fixtures/external-v1.json`](../../fixtures/external-v1.json), which also fixes the computation keys.

Three Kani proofs cover the pure decisions in [`decision/external.rs`](../../crates/tokeiflow/src/decision/external.rs):

- `prove_m7_dispatch_authorization_soundness`: dispatch is authorized exactly when all conditions hold.
- `prove_m7_obligation_transition_soundness`: settled submissions never reopen, and an unclear answer never settles one.
- `prove_m7_external_delivery_soundness`: only a verified, wanted and uncancelled result can publish.

The proofs do not cover provider behavior, journal durability or host policy.

### Synthetic trial (`external_trial`)

The release example asks two simulated providers for 300 results. They reject about 10% of submissions, lose 10% of requests, lose 20% of replies and fail 25% of lookups. The host restarts after every round and keeps only its journal.

| Fault trial | Outcome |
|---|---:|
| Rounds until every result was published | 4 |
| Submissions attempted, each approved | 372 |
| Rejected / requests lost / replies lost | 30 / 42 / 74 |
| Failed lookups | 400 |
| Jobs started | 300 |
| **Duplicate jobs** | **0** |

Each of the 74 lost replies belonged to a job that was already running. A blind retry would have started all of them twice.

Library overhead without any provider time, using a file journal that grows to 300 records. Measured on Linux x86_64, Intel Xeon @ 2.10 GHz (4 vCPUs), `rustc 1.100.1`, ext4, median of three release runs:

| Operation | Samples | p50 | p95 |
|---|---:|---:|---:|
| Propose 30 items | 100 | 0.14 ms | 0.18 ms |
| Dispatch 1 item, 2 durable commits | 300 | 4.39 ms | 6.46 ms |
| Reconcile 300 running jobs | 1 | 4.19 ms total | |
| Publish 300 results | 1 | 833 ms total | |

Durable journal writes dominate dispatch and publication. Occasional writes took up to 101 ms. Both costs are small next to a remote job.

**Adoption decision.** Keep external execution opt-in and per computation. The simulated trial supports the recovery and approval contracts, but not a claim about any real service. Before a live trial, confirm that the provider supports an idempotency token and lookup by that token, choose one journal owner, and set a budget.
