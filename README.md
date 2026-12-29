# TokeiFlow

TokeiFlow is an embeddable, incremental computation engine in Rust with a synchronous Python interface designed for interactive video analysis applications. When an operator edits inputs, TokeiFlow determines which derived results remain valid, recomputes only the necessary dependency closure on demand, prunes propagation on equivalent intermediate outputs, recovers compatible historical results after undo, and explains every decision in structured form.

**M2 implemented · Linux x86-64 verified · macOS arm64 verification pending · RFC 0001 revision 0.2**

## Python quick start

From the repository root with Rust 1.88+ and a GIL-enabled CPython 3.10+ installation on Linux or macOS, build and install the local package in an isolated environment.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install .
python -I python/examples/basic_incremental.py
python -I python/examples/basic_incremental.py --export | tokeiflow inspect - --target C
```

The example computes 25, updates one input to get 29 and restores 25 from history with zero executions. The last command shows the part of the graph needed for C. See the [M2 guide and handoff](docs/milestones/M2-python.md) for explicit registration, decorators, external references, exceptions, packaging and verification.

## Rust core

The standalone Rust core crate lives in [`crates/tokeiflow`](crates/tokeiflow/Cargo.toml) (isolated from the historical M0 probes in [`experiments/m0`](experiments/m0/README.md)):

- **Explicit computation definitions** (`ComputationDefinition`): stable kind, semantic version (`SemanticVersion`), named typed required and optional ports, declared output schema (`ValueSchema`), semantic scope (`Scope`), parameters (`Parameters`), caching policy (`CachePolicy`), and output equivalence contract (`EquivalenceContract`).
- **Validated dependency DAG** (`DependencyGraph`, `GraphBuilder` backed by `petgraph`): rejects cycles with a deterministic cycle path, dangling dependencies, duplicate identifiers, missing/unknown ports, incompatible schemas, required absence, and cross-workspace edges.
- **Persistent-ready exact identity** (`ComputationKey`, `ArtifactId`, `PlanId`): versioned, prefix-free, domain-separated BLAKE3 encoding; exact IEEE-754 finite bits by default (rejecting `NaN`); explicit opt-in versioned canonicalizers (`EquivalenceContract::Canonicalized`); conflict quarantine when differing outputs share a deterministic key (M0-Q2).
- **Four-state optional inputs** (`InputState`): strictly distinguishes `Available`, `IntentionallyAbsent`, `Unavailable`, and `Failed` without collapsing unavailable or failed evidence into intentional absence.
- **Side-effect-free planning & demand-driven evaluation** (`Engine::plan`, `Engine::evaluate`): immutable `&self` planning with deferred downstream decisions and zero algorithm execution; synchronous evaluation over reachable nodes only; change pruning; in-memory historical reuse; structured typed explanations (`Plan`, `EvaluationExplanation`, optional `serde` export).

M2 is an internal engineering milestone. Interactive coordination and previews are scheduled for M3, the first usable MVP. Persistence and temporal coverage are conditional later milestones.

## Rust quick start

Run the core test suite and examples (requires Rust 1.88+ stable, zero Python or `pb-tokei` dependencies):

```sh
cargo test --locked --all-features
cargo run --locked --example basic_incremental
cargo run --locked --example video_pipeline
cargo bench --locked --bench engine_benchmarks
```

## Documentation

| To understand… | Read |
|---|---|
| M2 Python API, offline CLI, installation and remaining checks | [M2 Python integration](docs/milestones/M2-python.md) |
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
