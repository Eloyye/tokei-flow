# Roadmap and adoption decisions

[Documentation index](../README.md) · [RFC 0001](rfcs/0001-tokeiflow.md) · [Verification strategy](verification/strategy.md)

**The first usable MVP ends at M3.** M0–M5 are merged. [M6 advanced interactive scheduling](milestones/M6-scheduling.md) is implemented with opt-in pools, priorities, transient preview scopes, and bounded speculative prefetch. [M7 authorized external execution](milestones/M7-external.md) is implemented against simulated providers only. [M8 developer tooling](milestones/M8-tooling.md) adds snapshots, comparison, profiling and a graph viewer. Production partial inference, live external trials, stable releases and further platforms remain conditional on host evidence.

| Milestone | Deliverable | Status | Prerequisite |
|---|---|---|---|
| M0 | Workload baseline and architecture decision | Accepted ([ADR 0001](decisions/0001-m0-engine.md)) | Representative fixtures and access to the pinned reference for host claims |
| M1 | Standalone Rust evaluator | Merged ([M1 findings](milestones/M1-findings.md)) | M0 engine decision |
| M2 | Python binding and developer workflow | Merged ([M2 Python guide](milestones/M2-python.md)) | M1 review approval and M0 packaging experiment |
| M3 | Interactive manager and two-stage trial | Merged ([M3 guide](milestones/M3-interactive.md) · [M3 findings](milestones/M3-findings.md)) | M2 conformance, opt-in host integration |
| M4 | Durable, pluggable result storage | Implemented ([M4 guide and findings](milestones/M4-persistence.md)) | Evidence of value across restarts |
| M5 | Temporal coverage and worker-aware reuse | Implemented, synthetic profiles only ([M5 guide](milestones/M5-temporal.md)) | Measured opportunity and trustworthy input contracts |
| M6 | Advanced interactive scheduling | Implemented, opt-in ([M6 guide and findings](milestones/M6-scheduling.md)) | Measured responsiveness or capacity problem |
| M7 | External execution adapters | Implemented, simulated providers only ([M7 guide and findings](milestones/M7-external.md)) | Confirmed need, sole journal owner, recovery and approval contracts |
| M8 | Inspection, snapshots and wider adoption | Tooling implemented, releases and platforms deferred ([M8 guide and findings](milestones/M8-tooling.md)) | Demonstrated use and maintenance capacity for each addition |

At each review, record the evidence, remaining risks and a decision to continue, revise, defer or stop. A failing correctness case blocks the affected path. Keep a conservative fallback while investigating.

## M0 · Baseline and selection

Follow the [investigation brief](milestones/M0-validation.md). Inventory the existing application, capture replayable workloads, compare Rust engine candidates, try Python packaging and record trade-offs. Use synthetic equivalents where host evidence is unavailable. Mark the resulting limits explicitly.

**Outcome.** Accepted under M0-Q1, M0-Q2, and M0-Q3 ([ADR 0001](decisions/0001-m0-engine.md)): proceed with an explicit `petgraph`-backed Rust graph, exact numerical identity by default with opt-in versioned canonicalization, and narrowed M1 scope.

## M1 · Rust core

Deliver the smallest independently usable evaluator. Implement typed registration and graph validation, parameterized targets, immutable inputs, in-memory identity and cache lookup, demand-driven evaluation, change pruning, historical reuse and structured reasons. Include a simple independent evaluator and generated edits. Avoid worker infrastructure in the pure planner.

**Implementation.** Delivered in [`crates/tokeiflow`](../crates/tokeiflow/Cargo.toml). See [M1 core design](milestones/M1-core.md) for architecture and identity contracts and [M1 findings](milestones/M1-findings.md) for acceptance scenarios, differential testing, Kani proofs, coverage, mutation results, and benchmarks.

**Demonstration.** Let C = 2 × A, D = B + 5 and E = C + D. Start at A = 5 and B = 10. Keep the three results resident for this demonstration.

| Operation | C | D | E |
|---|---|---|---|
| First request | Compute 10 | Compute 15 | Compute 25 |
| Set A to 7 | Compute 14 | Reuse 15 | Compute 29 |
| Restore A to 5 | Reuse 10 | Reuse 15 | Reuse 25 |

Also test a changed input whose derived value is identical. Verify the downstream stage can reuse its result. Reject an invalid graph with an actionable path.

**Continue** when clean and incremental evaluations agree on the corpus, decisions are reproducible and a Rust consumer needs neither Python nor pb-tokei. **Reconsider** the representation if it requires opaque global dependencies or explanations disagree with execution.

## M2 · Python integration

Deliver isolated installation, typed registration of existing functions, decorator convenience, result handles, inline outputs and external references, exception translation, basic offline graph inspection and a standalone example. Validate both initial platforms. Keep native and Python tests on the same behavioral fixtures.

**Implementation.** The [Python adapter](../crates/tokeiflow-python/), [standalone example](../python/examples/basic_incremental.py) and [inspector](../crates/tokeiflow-inspect/) use the M1 Rust evaluator and its structural metadata. The [M2 guide](milestones/M2-python.md) tracks conformance evidence and open platform checks.

**Continue** when a developer can register an unchanged algorithm without writing invalidation code and both interfaces produce equivalent answers and reasons. **Reconsider** the binding if normal requests need large data copies, unsafe object lifetimes or changes to algorithm internals.

## M3. Interactive MVP

**M3** delivers one authoritative coordinator with concurrent host workers, reactive subscriptions, sync and async requests, event notifications, bounded work sharing, cancellation, generations, safe retry, provisional reads and strict reads. Exercise immediate, on-demand, manual, latest-only and debounced work. Keep the host's durable cache authoritative while TokeiFlow manages in-memory state.

**Implementation.** Delivered in [`crates/tokeiflow`](../crates/tokeiflow/src/coordinator/mod.rs), [`crates/tokeiflow-python`](../crates/tokeiflow-python/src/coordinator.rs), [`python/tokeiflow`](../python/tokeiflow/__init__.py), [`fixtures/interactive-v1.json`](../fixtures/interactive-v1.json), [`crates/tokeiflow/tests/two_stage_trial.rs`](../crates/tokeiflow/tests/two_stage_trial.rs), and [`python/examples/two_stage_trial.py`](../python/examples/two_stage_trial.py). See the [M3 interactive guide](milestones/M3-interactive.md) and [M3 findings](milestones/M3-findings.md) for API contracts, Kani proofs, mutation audit, benchmarks, and trial evaluation.

### Integration sequence

1. Replay the same saved inputs through the host and the read-only planner. Classify differences before allowing writes.
2. Enable a reversible flight path first, then automatic events. Keep the existing algorithms, host response formats and application-owned data. Isolate any experimental artifacts.
3. Hold a player solve pending, repeat requests, change a shot, supersede a solve, undo and try a strict export. Compare results, executions, response latency and application glue against M0.
4. Disable the feature and verify that the original application resumes without losing user edits, duplicating paid work or reading experimental cache entries.

**Continue** when both stages share freshness and publication logic, final results match clean evaluation, stale publication tests pass, and the trial shows a maintenance or responsiveness benefit with acceptable integration overhead. **Reconsider** if adapters duplicate the same state machine or the operator experiences worse interaction. A measured saving of zero GPU seconds is acceptable.

### Release decision

After M3, an experimental package is eligible for review. Before release, settle licensing, ownership, dependency notices, supported platforms, package installation evidence, limitations and rollback instructions. Public source availability is a separate choice. Stable API commitments wait for successful real-world integration. No automatic publication is implied.

## M4 · Persistence

Add default and application-provided storage, persistent and combined cache policies, validated lineage, budgets, pinning, eviction, inspection and recovery. Test restarts, failed writes, corrupt bytes, missing objects and pinned dependencies. Keep remote obligations and edits outside disposable storage.

**Outcome.** The [M4 restart and recovery tests](milestones/M4-persistence.md#verification-and-adoption-decision) demonstrate validated reuse and safe misses with local and application-provided storage. Keep persistence opt-in pending production measurements.

## M5 · Video specialization

Implement the [temporal contract](architecture/temporal-computation.md) using fixtures first. Compare sampling policies, contextual dependencies, valid assembly and the real work required by each worker. Validate each real algorithm separately.

**Enable** only profiles with clean-output parity and demonstrated benefit. **Keep exact reuse** for unsupported workers or inconclusive trials. A synthetic demonstration cannot authorize a production model change.

**Outcome.** The [M5 replay and benchmark](milestones/M5-temporal.md#verification-and-adoption) exercise planning and assembly in isolation. Keep production profiles on complete, exact segments pending individual parity and cost trials.

## M6 · Interactive optimization

Introduce configurable pools, dynamic priorities, transient preview scopes and bounded speculative prefetch as evidence warrants. Maintain fairness and prevent temporary edits from filling persistent storage. Stress rapid scrubbing and navigation away from predicted work.

**Keep** improvements that reduce time to useful feedback without starvation or excessive memory. **Drop** policies that cost more than they save. Throttling and custom scheduling remain undecided.

**Outcome.** Delivered across [`crates/tokeiflow`](../crates/tokeiflow/src/coordinator/scheduling.rs), [`crates/tokeiflow-python`](../crates/tokeiflow-python/src/coordinator.rs), [`python/tokeiflow`](../python/tokeiflow/__init__.py), [`fixtures/scheduling-v1.json`](../fixtures/scheduling-v1.json), [`crates/tokeiflow/examples/scheduling_trial.rs`](../crates/tokeiflow/examples/scheduling_trial.rs), and [`crates/tokeiflow/benches/scheduling_benchmarks.rs`](../crates/tokeiflow/benches/scheduling_benchmarks.rs). See the [M6 scheduling guide and findings](milestones/M6-scheduling.md#verification-and-adoption) for measured pool isolation, starvation bounds, bounded transient preview memory, zero persistent storage writes, and speculative prefetch trade-offs. Keep speculative prefetch opt-in per target pending host hit-rate measurements.

## M7 · External coordination

Integrate host executors behind immutable approval-bound plans. Exercise multiple backends, resource estimates, independent supersession policies and recovery adapters with simulated failures first. Existing pb-tokei submission and financial controls remain authoritative.

**Continue** only after lost receipts, workspace switches, cancellation and restarts reconcile without uncontrolled dispatch. **Stop** when ownership or approval is uncertain. Any live trial requires a separate authorized environment and budget.

**Outcome.** External work now has a single approval path that is separate from requests, retries and prefetch. The [M7 guide and findings](milestones/M7-external.md#verification) cover the simulated recovery trial, in which lost replies, rejections and repeated restarts produced no duplicate job. A host can own the journal, so existing pb-tokei submission and financial controls stay authoritative. No live provider was used.

## M8 · Tooling and maturity

Evaluate interactive graph visualization, named snapshots, comparisons, profiling, stable releases and additional platforms or bindings individually. Explain whether a snapshot preserves provenance, actual artifacts or all prerequisites for replay.

**Adopt** features with a demonstrated developer workflow and a maintenance owner. **Defer** unsupported compatibility promises, full experiment tracking and tooling that merely duplicates adequate host capabilities.

**Outcome.** Named snapshots, comparison, profiling and an offline graph viewer are implemented in Rust, Python and the command line. A snapshot preserves provenance only. It explains a difference and cannot restore or replay a result. The [M8 guide](milestones/M8-tooling.md) records the evidence and [what would unblock each deferred item](milestones/M8-tooling.md#deferred), including stable releases, more platforms and more bindings.
