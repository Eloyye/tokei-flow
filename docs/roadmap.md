# Roadmap and adoption decisions

[Documentation index](../README.md) · [RFC 0001](rfcs/0001-tokeiflow.md) · [Verification strategy](verification/strategy.md)

**The first usable MVP ends at M3.** M0–M3 form the initial development sequence. M4–M8 describe conditional capabilities. M0 has been accepted ([ADR 0001](decisions/0001-m0-engine.md)), **M1 and M2 are merged** ([M1 core design](milestones/M1-core.md) · [M1 findings](milestones/M1-findings.md) · [M2 Python guide](milestones/M2-python.md)), and **M3 is implemented** ([M3 interactive guide](milestones/M3-interactive.md) · [M3 findings](milestones/M3-findings.md)).

| Milestone | Deliverable | Status | Prerequisite |
|---|---|---|---|
| M0 | Workload baseline and architecture decision | Accepted ([ADR 0001](decisions/0001-m0-engine.md)) | Representative fixtures and access to the pinned reference for host claims |
| M1 | Standalone Rust evaluator | Merged ([M1 findings](milestones/M1-findings.md)) | M0 engine decision |
| M2 | Python binding and developer workflow | Merged ([M2 Python guide](milestones/M2-python.md)) | M1 review approval and M0 packaging experiment |
| M3 | Interactive manager and two-stage trial | Implemented ([M3 guide](milestones/M3-interactive.md) · [M3 findings](milestones/M3-findings.md)) | M2 conformance, opt-in host integration |
| M4 | Durable, pluggable result storage | Conditional | Evidence of value across restarts |
| M5 | Temporal coverage and worker-aware reuse | Conditional | Measured opportunity and trustworthy input contracts |
| M6 | Advanced interactive scheduling | Conditional | Measured responsiveness or capacity problem |
| M7 | External execution adapters | Conditional | Confirmed need, sole journal owner, recovery and approval contracts |
| M8 | Inspection, snapshots and wider adoption | Conditional | Demonstrated use and maintenance capacity for each addition |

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

**Continue** if retained results survive interruptions without false hits and the host adapter remains straightforward. **Defer** the default store if existing storage meets the need more simply.

## M5 · Video specialization

Implement the [temporal contract](architecture/temporal-computation.md) using fixtures first. Compare sampling policies, contextual dependencies, valid assembly and the real work required by each worker. Validate each real algorithm separately.

**Enable** only profiles with clean-output parity and demonstrated benefit. **Keep exact reuse** for unsupported workers or inconclusive trials. A synthetic demonstration cannot authorize a production model change.

## M6 · Interactive optimization

Introduce configurable pools, dynamic priorities, transient preview scopes and bounded speculative prefetch as evidence warrants. Maintain fairness and prevent temporary edits from filling persistent storage. Stress rapid scrubbing and navigation away from predicted work.

**Keep** improvements that reduce time to useful feedback without starvation or excessive memory. **Drop** policies that cost more than they save. Throttling and custom scheduling remain undecided.

## M7 · External coordination

Integrate host executors behind immutable approval-bound plans. Exercise multiple backends, resource estimates, independent supersession policies and recovery adapters with simulated failures first. Existing pb-tokei submission and financial controls remain authoritative.

**Continue** only after lost receipts, workspace switches, cancellation and restarts reconcile without uncontrolled dispatch. **Stop** when ownership or approval is uncertain. Any live trial requires a separate authorized environment and budget.

## M8 · Tooling and maturity

Evaluate interactive graph visualization, named snapshots, comparisons, profiling, stable releases and additional platforms or bindings individually. Explain whether a snapshot preserves provenance, actual artifacts or all prerequisites for replay.

**Adopt** features with a demonstrated developer workflow and a maintenance owner. **Defer** unsupported compatibility promises, full experiment tracking and tooling that merely duplicates adequate host capabilities.
