# Roadmap and adoption decisions

[Documentation index](README.md) · [RFC 0001](history/rfcs/0001-tokeiflow.md) · [Verification strategy](verification/strategy.md)

**All eight planned milestones (M0–M8) are implemented in `v0.1.0`** under the [MIT License](../LICENSE). Production partial inference, live external execution trials, registry publication (crates.io / PyPI), and additional platforms or language bindings remain post-0.1 items conditional on real-world host evidence.

| Milestone | Deliverable | Status (`v0.1.0`) | Documentation |
|---|---|---|---|
| M0 | Workload baseline and architecture decision | Complete | [ADR 0001](history/decisions/0001-m0-engine.md) · [M0 findings](history/milestones/M0-findings.md) |
| M1 | Standalone Rust evaluator | Complete | [Core engine architecture](architecture/core-engine.md) · [M1 findings](history/milestones/M1-findings.md) |
| M2 | Python binding and developer workflow | Complete | [Python integration guide](guides/python.md) |
| M3 | Interactive coordinator and two-stage trial (MVP) | Complete | [Interactive coordinator guide](guides/interactive-coordinator.md) · [M3 findings](history/milestones/M3-findings.md) |
| M4 | Durable, pluggable result storage | Complete (opt-in) | [Durable result storage guide](guides/persistence.md) |
| M5 | Temporal coverage and worker-aware reuse | Complete (synthetic profiles) | [Temporal planning guide](guides/temporal.md) |
| M6 | Advanced interactive scheduling | Complete (opt-in) | [Advanced scheduling guide](guides/scheduling.md) |
| M7 | Authorized external execution | Complete (simulated providers) | [External execution guide](guides/external-execution.md) |
| M8 | Snapshots, comparison, profiling, and graph viewer | Complete | [Developer tooling guide](guides/tooling.md) |

At each review, record the evidence, remaining risks and a decision to continue, revise, defer or stop. A failing correctness case blocks the affected path. Keep a conservative fallback while investigating.

## M0 · Baseline and selection

Follow the [investigation brief](history/milestones/M0-validation.md). Inventory the existing application, capture replayable workloads, compare Rust engine candidates, try Python packaging and record trade-offs. Use synthetic equivalents where host evidence is unavailable. Mark the resulting limits explicitly.

**Outcome.** Accepted under M0-Q1, M0-Q2, and M0-Q3 ([ADR 0001](history/decisions/0001-m0-engine.md)): proceed with an explicit `petgraph`-backed Rust graph, exact numerical identity by default with opt-in versioned canonicalization, and narrowed M1 scope.

## M1 · Rust core

Deliver the smallest independently usable evaluator. Implement typed registration and graph validation, parameterized targets, immutable inputs, in-memory identity and cache lookup, demand-driven evaluation, change pruning, historical reuse and structured reasons. Include a simple independent evaluator and generated edits. Avoid worker infrastructure in the pure planner.

**Implementation.** Delivered in [`crates/tokeiflow`](../crates/tokeiflow/Cargo.toml). See [Core engine architecture](architecture/core-engine.md) for architecture and identity contracts and [M1 findings](history/milestones/M1-findings.md) for acceptance scenarios, differential testing, Kani proofs, coverage, mutation results, and benchmarks.

**Demonstration.** Let C = 2 × A, D = B + 5 and E = C + D. Start at A = 5 and B = 10. Keep the three results resident for this demonstration.

| Operation | C | D | E |
|---|---|---|---|
| First request | Compute 10 | Compute 15 | Compute 25 |
| Set A to 7 | Compute 14 | Reuse 15 | Compute 29 |
| Restore A to 5 | Reuse 10 | Reuse 15 | Reuse 25 |

Also test a changed input whose derived value is identical. Verify the downstream stage can reuse its result. Reject an invalid graph with an actionable path.

## M2 · Python integration

Deliver isolated installation, typed registration of existing functions, decorator convenience, result handles, inline outputs and external references, exception translation, basic offline graph inspection and a standalone example. Validate both initial platforms. Keep native and Python tests on the same behavioral fixtures.

**Implementation.** The [Python adapter](../crates/tokeiflow-python/), [standalone example](../python/examples/basic_incremental.py) and [inspector](../crates/tokeiflow-inspect/) build on the Rust core and its structural metadata. See the [Python integration guide](guides/python.md).

## M3 · Interactive MVP

**M3** delivers one authoritative coordinator with concurrent host workers, reactive subscriptions, sync and async requests, event notifications, bounded work sharing, cancellation, generations, safe retry, provisional reads and strict reads. Exercise immediate, on-demand, manual, latest-only and debounced work. Keep the host's durable cache authoritative while TokeiFlow manages in-memory state.

**Implementation.** Delivered in [`crates/tokeiflow`](../crates/tokeiflow/src/coordinator/mod.rs), [`crates/tokeiflow-python`](../crates/tokeiflow-python/src/coordinator.rs), [`python/tokeiflow`](../python/tokeiflow/__init__.py), [`fixtures/interactive-v1.json`](../fixtures/interactive-v1.json), [`crates/tokeiflow/tests/two_stage_trial.rs`](../crates/tokeiflow/tests/two_stage_trial.rs), and [`python/examples/two_stage_trial.py`](../python/examples/two_stage_trial.py). See the [Interactive coordinator guide](guides/interactive-coordinator.md) and [M3 findings](history/milestones/M3-findings.md) for API contracts, Kani proofs, mutation audit, benchmarks, and trial evaluation.

### Integration sequence

1. Replay the same saved inputs through the host and the read-only planner. Classify differences before allowing writes.
2. Enable a reversible flight path first, then automatic events. Keep the existing algorithms, host response formats and application-owned data. Isolate any experimental artifacts.
3. Hold a player solve pending, repeat requests, change a shot, supersede a solve, undo and try a strict export. Compare results, executions, response latency and application glue against M0.
4. Disable the feature and verify that the original application resumes without losing user edits, duplicating paid work or reading experimental cache entries.

## M4 · Persistence

Add default and application-provided storage, persistent and combined cache policies, validated lineage, budgets, pinning, eviction, inspection and recovery. Test restarts, failed writes, corrupt bytes, missing objects and pinned dependencies. Keep remote obligations and edits outside disposable storage.

**Outcome.** The [restart and recovery tests](guides/persistence.md#verification-and-adoption-decision) demonstrate validated reuse and safe misses with local and application-provided storage. Keep persistence opt-in pending production measurements.

## M5 · Video specialization

Implement the [temporal contract](architecture/temporal-computation.md) using fixtures first. Compare sampling policies, contextual dependencies, valid assembly and the real work required by each worker. Validate each real algorithm separately.

**Outcome.** The [temporal replay and benchmark](guides/temporal.md#verification-and-adoption) exercise planning and assembly in isolation. Keep production profiles on complete, exact segments pending individual parity and cost trials.

## M6 · Interactive optimization

Introduce configurable pools, dynamic priorities, transient preview scopes and bounded speculative prefetch as evidence warrants. Maintain fairness and prevent temporary edits from filling persistent storage. Stress rapid scrubbing and navigation away from predicted work.

**Outcome.** Delivered across [`crates/tokeiflow`](../crates/tokeiflow/src/coordinator/scheduling.rs), [`crates/tokeiflow-python`](../crates/tokeiflow-python/src/coordinator.rs), [`python/tokeiflow`](../python/tokeiflow/__init__.py), [`fixtures/scheduling-v1.json`](../fixtures/scheduling-v1.json), [`crates/tokeiflow/examples/scheduling_trial.rs`](../crates/tokeiflow/examples/scheduling_trial.rs), and [`crates/tokeiflow/benches/scheduling_benchmarks.rs`](../crates/tokeiflow/benches/scheduling_benchmarks.rs). See the [Advanced scheduling guide](guides/scheduling.md#verification-and-adoption) for measured pool isolation, starvation bounds, bounded transient preview memory, zero persistent storage writes, and speculative prefetch trade-offs. Keep speculative prefetch opt-in per target pending host hit-rate measurements.

## M7 · External coordination

Integrate host executors behind immutable approval-bound plans. Exercise multiple backends, resource estimates, independent supersession policies and recovery adapters with simulated failures first. Existing host submission and financial controls remain authoritative.

**Outcome.** External work has a single approval path separate from requests, retries and prefetch. The [External execution guide](guides/external-execution.md#verification) covers the simulated recovery trial, in which lost replies, rejections and repeated restarts produced no duplicate job. A host can own the journal so existing submission and financial controls stay authoritative. No live provider has been exercised yet.

## M8 · Tooling and maturity

Evaluate interactive graph visualization, named snapshots, comparisons, profiling, releases and additional platforms or bindings individually. Explain whether a snapshot preserves provenance, actual artifacts or all prerequisites for replay.

**Outcome.** Named snapshots, comparison, profiling and an offline graph viewer are implemented in Rust, Python and the CLI. A snapshot preserves provenance only—it explains a difference and cannot restore or replay a result. See the [Developer tooling guide](guides/tooling.md).

## Post-0.1 goals

`v0.1.0` establishes the open-source MIT-licensed pre-1.0 baseline covering M0–M8. Remaining items wait on demonstrated real-host need:

- **Real-host integration trials:** opt-in `pb-tokei` integration, production partial temporal inference parity checks, and live authorized external execution trials.
- **Package registry publication:** publishing `tokeiflow` / `tokeiflow-inspect` to crates.io and `tokeiflow` wheels to PyPI once real-world integration settles pre-1.0 APIs (crates currently keep `publish = false`).
- **Additional platforms and bindings:** Windows support (including a non-Unix file store) and bindings beyond Rust/Python.
- **1.0 stability commitment:** SemVer stability guarantees after real-world adoption.
