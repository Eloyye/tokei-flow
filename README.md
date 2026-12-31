# TokeiFlow

[![CI](https://github.com/Eloyye/tokei-flow/actions/workflows/ci.yml/badge.svg)](https://github.com/Eloyye/tokei-flow/actions/workflows/ci.yml)
[![Version](https://img.shields.io/badge/version-0.1.1-blue.svg)](CHANGELOG.md)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Rust 1.88+](https://img.shields.io/badge/rust-1.88%2B-orange.svg)](Cargo.toml)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776ab.svg)](pyproject.toml)

An embeddable, incremental, and interactive computation engine written in safe Rust (`unsafe_code = "forbid"`) with synchronous and `asyncio`-compatible Python bindings and an offline developer CLI.

When an operator edits inputs in an interactive pipeline—such as video analysis, annotation, or scientific workflows—TokeiFlow determines which derived results remain valid, recomputes only the necessary dependency closure on demand or via concurrent host workers, coalesces compatible requests, guards publication with session epochs and generations, serves opt-in provisional previews without contaminating strict exports, prunes propagation on equivalent intermediate outputs, recovers validated historical results after undo, and explains every decision in structured form.

## Table of Contents

- [Features](#features)
- [Workspace Structure](#workspace-structure)
- [Requirements & Supported Platforms](#requirements--supported-platforms)
- [Quick Start](#quick-start)
  - [Python](#python)
  - [Rust](#rust)
- [Command-Line Interface](#command-line-interface)
- [Documentation](#documentation)
- [Status & Versioning](#status--versioning)
- [Contributing](#contributing)
- [License](#license)

## Features

- **Validated Computation DAG & Exact Identity** ([Architecture](docs/architecture/core-engine.md)): Explicit typed computation definitions with semantic versions, required/optional ports, schemas, scopes, and equivalence contracts; `petgraph`-backed DAG validation with deterministic cycle diagnostics; domain-separated BLAKE3 identities (`ComputationKey`, `ArtifactId`, `PlanId`), exact IEEE-754 float bits by default (rejecting `NaN`), explicit versioned canonicalizers, and automatic conflict quarantine.
- **Four-State Inputs & Demand-Driven Evaluation** ([Architecture](docs/architecture/core-engine.md)): Strictly separates `Available`, `IntentionallyAbsent`, `Unavailable`, and `Failed` states; side-effect-free planning (`Engine::plan`), demand-driven evaluation (`Engine::evaluate`), change pruning on equivalent outputs, historical undo reuse, and structured explanations.
- **Interactive Coordinator & Provisional Previews** ([Guide](docs/guides/interactive-coordinator.md)): Concurrent host workers, reactive subscriptions, `std::future::Future` and Python `asyncio` handles, bounded work coalescing, cooperative cancellation and `CompleteForReuse` supersession, session-epoch + generation publication guards, isolated LRU preview cache with strict read isolation, bounded retries, five execution policies (`Immediate`, `OnDemand`, `Manual`, `LatestOnly`, `Debounced`), and non-mutating `verify_clean`.
- **Durable Result Storage** ([Guide](docs/guides/persistence.md)): Opt-in per-computation `Persistent` and `Combined` cache policies, custom `StorageAdapter` trait and local atomic file store, validated restart reuse, byte budgets, pins, leases, and crash recovery.
- **Temporal Planning & Assembly** ([Guide](docs/guides/temporal.md)): Separates logical frame coverage from executable worker work via `TemporalIndex`, validates manifests against host-registered profiles, resolves conflicts, rechecks proposals, and assembles ordered results.
- **Advanced Interactive Scheduling** ([Guide](docs/guides/scheduling.md)): Configurable named execution pools, 4-level dynamic priorities with upstream priority inheritance and starvation-free aging, isolated `TransientScope` scrubbing previews with explicit `commit`/`discard` and zero durable storage writes, and opt-in bounded speculative prefetch.
- **Authorized External Execution** ([Guide](docs/guides/external-execution.md)): `ExternalCoordinator` separates side-effect-free proposals and cost/resource estimates from single-use host approvals, journals every submission before contacting remote backends, and reconciles lost replies and restarts without duplicate dispatch.
- **Offline Developer Tooling** ([Guide](docs/guides/tooling.md)): Named provenance snapshots (identities only, never values), cross-run `compare` diffs, opt-in per-node profiling, and a self-contained offline `--html` interactive graph viewer.

## Workspace Structure

| Crate | Path | Description |
|---|---|---|
| `tokeiflow` | [`crates/tokeiflow`](crates/tokeiflow/README.md) | Standalone safe-Rust core library (zero Python dependencies) |
| `tokeiflow-inspect` | [`crates/tokeiflow-inspect`](crates/tokeiflow-inspect/README.md) | Read-only offline graph/snapshot/profile inspector library and `tokeiflow` CLI |
| `tokeiflow-python` | [`crates/tokeiflow-python`](crates/tokeiflow-python/README.md) | PyO3/maturin native extension backing the `python/tokeiflow` package |

Shared cross-language behavioral conformance fixtures live in [`fixtures/`](fixtures/), and historical M0 baseline probes live in [`experiments/m0/`](experiments/m0/README.md).

## Requirements & Supported Platforms

- **Rust:** `1.88+` stable (Rust 2024 edition)
- **Python:** `3.10+` GIL-enabled CPython (zero third-party Python runtime dependencies)
- **Supported platforms (tested in CI):** Linux x86-64 and macOS arm64. [Releases](https://github.com/Eloyye/tokei-flow/releases) also have tested wheels for Linux arm64 (Windows support is deferred; see [Roadmap](docs/roadmap.md#post-01-goals))

## Quick Start

### Python

Each [release](https://github.com/Eloyye/tokei-flow/releases) has wheels for CPython 3.10 to 3.15 on Linux (glibc 2.28+, x86-64 and arm64) and macOS (arm64), which need no Rust. To build the package instead, install it into an isolated virtual environment from the repository root:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install .
```

Define a small incremental graph without writing invalidation glue:

```python
import tokeiflow as tf

graph = tf.GraphBuilder(workspace="demo")
a = graph.add_input("A", int, 5)
b = graph.add_input("B", int, 10)

@graph.computation("double", version=(1, 0, 0), inputs={"x": int}, output=int)
def double(x: int) -> int:
    return 2 * x

@graph.computation("add_five", version=(1, 0, 0), inputs={"x": int}, output=int)
def add_five(x: int) -> int:
    return x + 5

@graph.computation("sum", version=(1, 0, 0), inputs={"lhs": int, "rhs": int}, output=int)
def total(lhs: int, rhs: int) -> int:
    return lhs + rhs

c = graph.add_node("C", "double", {"x": a})
d = graph.add_node("D", "add_five", {"x": b})
graph.add_node("E", "sum", {"lhs": c, "rhs": d})

engine = graph.build()
assert engine.evaluate("E").value == 25              # 3 executions (C, D, E)
engine.set_input("A", 7)
assert engine.evaluate("E").value == 29              # 2 executions (C, E; D reused)
engine.set_input("A", 5)
restored = engine.evaluate("E")
assert restored.value == 25
assert restored.explanation["executed_count"] == 0   # 0 executions on undo
```

Run the bundled Python walkthroughs and CLI examples:

```sh
python -I python/examples/basic_incremental.py
python -I python/examples/two_stage_trial.py
python -I python/examples/basic_incremental.py --export | tokeiflow inspect - --target C
python -I python/examples/diagnose_change.py --out report
tokeiflow compare report/before.json report/after.json
tokeiflow profile report/profile.json
tokeiflow inspect report/after.json --html --profile report/profile.json > graph.html
```

See the [Python Integration Guide](docs/guides/python.md) and [Interactive Coordinator Guide](docs/guides/interactive-coordinator.md) for `asyncio` coordinators, provisional previews, and `ExternalRef` handling.

### Rust

The standalone core crate in [`crates/tokeiflow`](crates/tokeiflow/README.md) requires no Python installation or external services:

```sh
# Standalone core (zero optional features)
cargo test --locked -p tokeiflow --no-default-features

# Full core test suite (including serde & durable storage)
cargo test --locked --all-features

# Runnable examples
cargo run --locked --example basic_incremental
cargo run --locked --example video_pipeline
cargo run --locked --example interactive_trial
cargo run --locked --release --example temporal_trial
cargo run --locked --release --example scheduling_trial
cargo run --locked --release --all-features --example external_trial

# Benchmarks
cargo bench --locked --bench engine_benchmarks
cargo bench --locked --bench coordinator_benchmarks
cargo bench --locked --bench temporal_benchmarks
cargo bench --locked --bench scheduling_benchmarks
cargo bench --locked --bench tooling_benchmarks
```

## Command-Line Interface

Both the Python wheel (`tokeiflow`) and the native Rust binary (`cargo run --locked -p tokeiflow-inspect --`) share the same offline inspector:

```sh
tokeiflow inspect FILE [--target NODE] [--json | --html [--profile PROFILE]]
tokeiflow compare BEFORE AFTER [--json]
tokeiflow profile FILE
```

Use `-` to read from `stdin`. Exported documents contain structural names, content hashes, and timings—never input, parameter, or result values—and the `--html` viewer operates completely offline with a strict Content Security Policy. See the [Developer Tooling Guide](docs/guides/tooling.md) for details.

## Documentation

Browse the full [Documentation Index](docs/README.md):

| Area | Document |
|---|---|
| Getting Started | [Python Integration Guide](docs/guides/python.md) · [Core Engine Architecture](docs/architecture/core-engine.md) |
| Interactive Execution | [Interactive Coordinator & Previews](docs/guides/interactive-coordinator.md) · [Advanced Interactive Scheduling](docs/guides/scheduling.md) |
| Storage, Video & Remote | [Durable Result Storage](docs/guides/persistence.md) · [Temporal Planning & Assembly](docs/guides/temporal.md) · [Authorized External Execution](docs/guides/external-execution.md) |
| Diagnostics | [Developer Tooling (Snapshots, Profiling, Graph Viewer)](docs/guides/tooling.md) |
| Design & Verification | [Product Vision](docs/vision.md) · [Roadmap](docs/roadmap.md) · [Verification Strategy](docs/verification/strategy.md) · [Glossary](docs/terminology.md) |
| Historical Records | [RFC 0001, ADR 0001, Decisions & Milestone Findings](docs/history/README.md) · [M0 Baseline Probes](experiments/m0/README.md) |

## Status & Versioning

TokeiFlow follows [Semantic Versioning](https://semver.org/) and is currently at **`0.1.1`** (pre-1.0). All eight planned capability milestones (M0–M8) are implemented and verified across Rust and Python conformance suites.

- **Pre-1.0 APIs:** Public Rust and Python interfaces may evolve prior to `1.0.0` based on real-host integration experience.
- **Registry publication:** Workspace crates currently retain `publish = false` pending real-application adoption and distribution review.
- **Simulated trials:** External execution has been exercised against simulated fault-injecting providers only; production partial temporal inference and live paid providers remain opt-in and require host-specific parity and budget controls.
- **Reference consumer:** The first reference consumer is [pb-tokei](https://github.com/Eloyye/pb-tokei/tree/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00). TokeiFlow builds and passes its entire test and verification suite independently without that application, private footage, credentials, or a GPU.

See [CHANGELOG.md](CHANGELOG.md) for release notes.

## Contributing

Contributions, bug reports, and design feedback are welcome. Please read:

- [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, verification commands, and pull request guidelines
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) for community standards
- [SECURITY.md](SECURITY.md) for vulnerability reporting and trust-boundary notes

## License

TokeiFlow is licensed under the [MIT License](LICENSE).
