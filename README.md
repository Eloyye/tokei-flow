# TokeiFlow

TokeiFlow is an embeddable, incremental and interactive computation engine in Rust with synchronous and `asyncio`-compatible Python bindings designed for interactive video analysis applications. When an operator edits inputs, TokeiFlow determines which derived results remain valid, recomputes only the necessary dependency closure on demand or via concurrent host workers, coalesces compatible requests, guards publication with session epochs and generations, serves opt-in provisional previews without contaminating strict exports, prunes propagation on equivalent intermediate outputs, recovers compatible historical results after undo, and explains every decision in structured form.

**M8 developer tooling implemented · No stable release yet · RFC 0001 revision 0.2**

## Python quick start

From the repository root with Rust 1.88+ and a GIL-enabled CPython 3.10+ installation on Linux or macOS, build and install the local package in an isolated environment.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install .
python -I python/examples/basic_incremental.py
python -I python/examples/two_stage_trial.py
python -I python/examples/basic_incremental.py --export | tokeiflow inspect - --target C
python -I python/examples/diagnose_change.py --out report
tokeiflow compare report/before.json report/after.json
tokeiflow inspect report/after.json --html --profile report/profile.json > graph.html
```

`basic_incremental.py` demonstrates M2 synchronous incremental evaluation (25 → 29 → 25 with zero executions on undo), while `two_stage_trial.py` demonstrates the M3 interactive `Coordinator` across ball flights and automatic events (shared provisional previews, bounce isolation, strict export isolation, clean verification, and historical undo). See the [M3 interactive guide](docs/milestones/M3-interactive.md), [M6 scheduling guide](docs/milestones/M6-scheduling.md), and [M2 Python guide](docs/milestones/M2-python.md) for full Rust/Python API details.

## Rust core

The standalone Rust core crate lives in [`crates/tokeiflow`](crates/tokeiflow/Cargo.toml) (isolated from the historical M0 probes in [`experiments/m0`](experiments/m0/README.md)):

- **Explicit computation definitions** (`ComputationDefinition`): stable kind, semantic version (`SemanticVersion`), named typed required and optional ports, declared output schema (`ValueSchema`), semantic scope (`Scope`), parameters (`Parameters`), caching policy (`CachePolicy`), and output equivalence contract (`EquivalenceContract`).
- **Validated dependency DAG** (`DependencyGraph`, `GraphBuilder` backed by `petgraph`): rejects cycles with a deterministic cycle path, dangling dependencies, duplicate identifiers, missing/unknown ports, incompatible schemas, required absence, and cross-workspace edges.
- **Persistent-ready exact identity** (`ComputationKey`, `ArtifactId`, `PlanId`): versioned, prefix-free, domain-separated BLAKE3 encoding; exact IEEE-754 finite bits by default (rejecting `NaN`); explicit opt-in versioned canonicalizers (`EquivalenceContract::Canonicalized`); conflict quarantine when differing outputs share a deterministic key (M0-Q2).
- **Four-state optional inputs** (`InputState`): strictly distinguishes `Available`, `IntentionallyAbsent`, `Unavailable`, and `Failed` without collapsing unavailable or failed evidence into intentional absence.
- **Side-effect-free planning & demand-driven evaluation** (`Engine::plan`, `Engine::evaluate`): immutable `&self` planning with deferred downstream decisions and zero algorithm execution; synchronous evaluation over reachable nodes only; change pruning; in-memory historical reuse; structured typed explanations (`Plan`, `EvaluationExplanation`, optional `serde` export).
- **Authoritative interactive coordinator (M3)** (`Coordinator`, `ExecutionAdapter`, `RequestHandle`, `Subscription`, `PreviewCache`): concurrent host workers, reactive subscriptions, `std::future::Future` support, bounded work sharing/coalescing, cooperative cancellation and `CompleteForReuse` supersession, session-epoch + generation publication authority, separate bounded provisional preview cache with strict read isolation, bounded auto-retry and explicit retry coalescing, all five execution policies (`Immediate`, `OnDemand`, `Manual`, `LatestOnly`, `Debounced`), and non-mutating clean verification (`verify_clean`).
- **[Durable result storage (M4)](docs/milestones/M4-persistence.md)** supports per-computation persistent and combined caching, an application adapter, a local file store, validated restart reuse, budgets, pins, leases, inspection and recovery. Enable the Rust `storage` feature or use the Python wheel. Memory caching remains the default.
- **[Temporal planning (M5)](docs/milestones/M5-temporal.md)** separates frame coverage from executable work. A host-registered profile controls reuse. The Rust and Python APIs validate manifests, resolve conflicts, recheck proposals and assemble ordered results. Existing graphs and model policies stay unchanged.
- **[Advanced interactive scheduling (M6)](docs/milestones/M6-scheduling.md)** adds configurable named execution pools (`PoolConfig`, `PoolId`), 4-level dynamic priorities with upstream priority inheritance and starvation-free dispatch aging (`Priority`, `set_target_priority`), isolated transient preview scopes (`TransientScope` with explicit `commit`/`discard` and zero persistent storage writes), and opt-in bounded speculative prefetch (`prefetch`, `set_prefetch_window`, `PrefetchReceipt`) that strictly yields to real demand and never writes to durable storage while purely speculative.
- **[Authorized external execution (M7)](docs/milestones/M7-external.md)** adds computations that only an external service can run. An `ExternalCoordinator` proposes the missing work with estimates, requires a single-use approval, records every submission before contacting the backend, and recovers after lost replies and restarts without resubmitting. Requests, retries and prefetch cannot start external work. It has been tested with simulated providers only.
- **[Developer tooling (M8)](docs/milestones/M8-tooling.md)** adds named snapshots that explain why a result changed, opt-in profiling of runs and reuse, and an interactive graph page that works offline. Snapshots hold identities, never values, so they cannot restore a result.

Production partial inference, live external trials, stable releases and further platforms remain conditional on demonstrated host need.

## Rust quick start

Run the core test suite, examples, and benchmarks (requires Rust 1.88+ stable, zero Python or `pb-tokei` dependencies):

```sh
cargo test --locked --all-features
cargo run --locked --example basic_incremental
cargo run --locked --example video_pipeline
cargo run --locked --example interactive_trial
cargo run --locked --release --example temporal_trial
cargo run --locked --release --example scheduling_trial
cargo run --locked --release --all-features --example external_trial
cargo bench --locked --bench tooling_benchmarks
cargo bench --locked --bench temporal_benchmarks
cargo bench --locked --bench scheduling_benchmarks
cargo bench --locked --bench engine_benchmarks
cargo bench --locked --bench coordinator_benchmarks
```

## Documentation

| To understand… | Read |
|---|---|
| Why a result changed, which computation is slow, and the graph viewer | [M8 tooling guide](docs/milestones/M8-tooling.md) |
| Remote jobs, approvals, the submission journal and recovery | [M7 external execution guide](docs/milestones/M7-external.md) |
| Named pools, dynamic priorities, transient preview scopes, and bounded prefetch | [M6 scheduling guide](docs/milestones/M6-scheduling.md) |
| Sampling, verified manifests, worker capabilities and synthetic measurements | [M5 temporal guide](docs/milestones/M5-temporal.md) |
| Durable caching, the host adapter, recovery and restart evidence | [M4 persistence](docs/milestones/M4-persistence.md) |
| M3 interactive coordinator, previews, Rust/Python async API, and two-stage trial | [M3 interactive guide](docs/milestones/M3-interactive.md) |
| M3 verification, Kani proofs, coverage, mutations, benchmarks, and trial comparison | [M3 findings](docs/milestones/M3-findings.md) |
| M2 synchronous Python API, offline CLI, and installation | [M2 Python integration](docs/milestones/M2-python.md) |
| M1 core engine architecture, identity semantics, and API guide | [M1 core design](docs/milestones/M1-core.md) |
| M1 verification, Kani proofs, coverage, mutations, and benchmarks | [M1 findings](docs/milestones/M1-findings.md) |
| The problem, intended users, and evidence for building a library | [Product vision](docs/vision.md) |
| The computation model and its guarantees | [RFC 0001](docs/rfcs/0001-tokeiflow.md) |
| The 84 interview decisions, including the Q72-C coverage correction | [Decision register](docs/decisions.md) |
| What ships in the M3 MVP and what waits | [Roadmap](docs/roadmap.md) |
| M0 baseline investigation and accepted architecture decision | [M0 findings](docs/milestones/M0-findings.md) · [ADR 0001](docs/decisions/0001-m0-engine.md) · [M0 probes](experiments/m0/README.md) |
| Which failures block a release and how coverage informs review | [Verification strategy](docs/verification/strategy.md) |
| How frame sampling and worker capabilities interact (M5) | [Temporal reuse examples](docs/architecture/temporal-computation.md) |
| The difference between a target, key, attempt, and artifact | [Glossary](docs/terminology.md) |

The first reference consumer is [pb-tokei](https://github.com/Eloyye/pb-tokei/tree/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00). TokeiFlow builds and passes its entire test and verification suite without that application, private footage, credentials, or a GPU.
