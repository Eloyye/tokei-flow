# TokeiFlow Documentation

[Project README](../README.md) · [Changelog](../CHANGELOG.md) · [Contributing](../CONTRIBUTING.md)

Welcome to the TokeiFlow documentation. TokeiFlow `0.1.0` delivers an embeddable, incremental and interactive computation engine in Rust with synchronous and `asyncio`-compatible Python bindings and an offline developer CLI.

## User Guides

| Guide | Topics Covered |
|---|---|
| [Python Integration](guides/python.md) | Installation, graph registration, value types, `ExternalRef`, error handling, and offline CLI |
| [Interactive Coordinator](guides/interactive-coordinator.md) | Concurrent workers, reactive subscriptions, sync/`asyncio` requests, previews, policies, retries, and cancellation |
| [Durable Result Storage](guides/persistence.md) | `CachePolicy`, local file store, `StorageAdapter`, budgets, pins, leases, and crash recovery |
| [Temporal Planning & Assembly](guides/temporal.md) | Frame sampling, `TemporalIndex`, worker capability modes, and manifest assembly |
| [Advanced Interactive Scheduling](guides/scheduling.md) | Named execution pools, dynamic 4-level priorities with aging, transient preview scopes, and bounded prefetch |
| [Authorized External Execution](guides/external-execution.md) | `ExternalCoordinator`, proposals, single-use approvals, durable submission journals, and restart recovery |
| [Developer Tooling](guides/tooling.md) | Provenance snapshots, `tokeiflow compare`, profiling, and the offline `--html` graph viewer |

## Architecture & Contracts

| Document | Topics Covered |
|---|---|
| [Core Engine Architecture](architecture/core-engine.md) | Workspace structure, typing strategy, BLAKE3 identity & equivalence rules, DAG traversal, and change pruning |
| [Temporal Computation Contract](architecture/temporal-computation.md) | Sampling grid rules, contextual reuse boundaries, and worked examples |
| [Verification Strategy](verification/strategy.md) | Independent clean-run oracles, acceptance matrix (A01–A18), formal verification (Kani), and benchmark protocol |
| [Glossary](terminology.md) | Definitions of targets, keys, attempts, artifacts, scopes, and policies |

## Project Overview

| Document | Topics Covered |
|---|---|
| [Product Vision](vision.md) | Problem statement, target personas, and success criteria |
| [Roadmap](roadmap.md) | Completed milestones (M0–M8 in `v0.1.0`) and post-0.1 adoption criteria |

## Historical Records

Original pre-implementation design documents, architecture decisions, and milestone verification packets are preserved under [Historical Records](history/README.md), alongside the baseline [M0 experiments](../experiments/m0/README.md).
