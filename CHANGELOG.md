# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.1] - 2026-12-31

### Added

- Prebuilt Python wheels and a source distribution on each GitHub Release, with `SHA256SUMS`. The wheels cover CPython 3.10 to 3.15 on Linux (glibc 2.28+, x86-64 and arm64) and macOS (arm64), and each is tested installed before it is published.

### Changed

- The local store and `FileJournal` now require their reserved directories and files to belong to the current user, and refuse files with more than one hard link. ([#13](https://github.com/Eloyye/tokei-flow/pull/13))
- Approval references must be nonblank, contain no control characters and fit in 512 bytes. A journal holding a record that breaks this, or that repeats a sequence number, no longer loads. ([#15](https://github.com/Eloyye/tokei-flow/pull/15))
- Python journal adapters must keep a full load within 32 MiB of JSON, and backend estimates within 1 MiB. ([#15](https://github.com/Eloyye/tokei-flow/pull/15))

### Security

- The local store and `FileJournal` open files relative to a locked directory, so swapping a path for a symlink or FIFO can no longer redirect or block them. New directories and files are private to their owner, and existing reserved directories are tightened. ([#13](https://github.com/Eloyye/tokei-flow/pull/13))
- Concurrent dispatches of one approval, or of the same work, ask the host's `DispatchAuthority` only once. ([#14](https://github.com/Eloyye/tokei-flow/pull/14))
- `FileJournal` reloads from disk after a failed write, so the next commit can't drop submissions that were already saved. ([#15](https://github.com/Eloyye/tokei-flow/pull/15))
- The offline HTML viewer allows only its own script and style by hash, escapes all embedded data, and handles large graphs. ([#16](https://github.com/Eloyye/tokei-flow/pull/16))
- `Coordinator::verify_clean` no longer overflows the stack on deep graphs. ([#17](https://github.com/Eloyye/tokei-flow/pull/17))

## [0.1.0] - 2026-12-30

Initial pre-1.0 open-source release under the MIT License, delivering all eight planned capability milestones (M0–M8).

### Added

- **Core incremental computation engine (`tokeiflow`):**
  - Explicit typed computation definitions (`ComputationDefinition`), semantic versions, required/optional ports, schemas, scopes, caching policies, parameters, and equivalence contracts.
  - Validated `petgraph`-backed `DependencyGraph` and `GraphBuilder` with deterministic topological ordering and cycle diagnostics.
  - Domain-separated BLAKE3 canonical identities (`ComputationKey`, `ArtifactId`, `PlanId`), exact IEEE-754 floating-point hashing (rejecting `NaN`), explicit versioned canonicalizers, and automatic conflict quarantine.
  - Four-state `InputState` (`Available`, `IntentionallyAbsent`, `Unavailable`, `Failed`), side-effect-free `Engine::plan`, demand-driven `Engine::evaluate`, change pruning on equivalent intermediate outputs, historical undo reuse, and structured explanations.
- **Python bindings (`tokeiflow-python` / `python/tokeiflow`):**
  - PyO3 + maturin native extension with zero third-party Python runtime dependencies and PEP 561 type stubs (`py.typed`, `_native.pyi`).
  - Explicit registration (`GraphBuilder.register`) and optional decorator (`@graph.computation`), inline value snapshotting, `ExternalRef` digest handles, structured exception hierarchy, and shared cross-language conformance suites.
- **Interactive coordinator & provisional previews:**
  - Single authoritative `Coordinator` with pluggable `ExecutionAdapter` (`ThreadPoolExecutor`, `ManualExecutor`) and `Clock` (`SystemClock`, `ManualClock`).
  - Concurrent host workers, reactive subscriptions, synchronous and `std::future::Future` / Python `asyncio` request handles, bounded work coalescing, cooperative cancellation and `CompleteForReuse` supersession, session-epoch + generation publication guards, isolated LRU `PreviewCache` with strict read isolation, bounded retry policies, five execution policies (`Immediate`, `OnDemand`, `Manual`, `LatestOnly`, `Debounced`), and non-mutating `verify_clean`.
- **Durable result storage (`storage` feature):**
  - Per-computation `Persistent` and `Combined` cache policies, pluggable `StorageAdapter` trait, local atomic Unix file store, validated restart reuse, memory and durable byte budgets, pins, leases, eviction, conflict persistence, and crash recovery.
- **Temporal planning & assembly:**
  - `TemporalIndex` separating logical frame coverage from executable worker work across `Segment`, `Stateful`, `Independent`, `Window`, `Range`, and `Global` dependency profiles, worker capability modes, conflict resolution, pre-dispatch rechecking, and ordered manifest assembly.
- **Advanced interactive scheduling:**
  - Configurable named execution pools (`PoolConfig`, `PoolId`), dynamic 4-level priorities (`Background`, `Normal`, `High`, `Critical`) with upstream priority inheritance and starvation-free dispatch aging, isolated `TransientScope` scrubbing previews with explicit `commit`/`discard` and zero durable storage writes, and opt-in bounded speculative prefetch.
- **Authorized external execution:**
  - `ExternalCoordinator` separating side-effect-free proposals and cost/resource estimates from single-use host approvals, durable `JournalAdapter` / `FileJournal` submission recording before backend dispatch, and restart reconciliation without duplicate jobs (verified with simulated fault-injecting providers).
- **Offline developer tooling (`tokeiflow-inspect` & `tokeiflow` CLI):**
  - Named provenance snapshots (`ProvenanceSnapshot`), cross-run `compare` diffs with direct change causes, opt-in per-node `ProfileReport` execution/queue/reuse metrics, and a self-contained offline `--html` interactive graph viewer.
- **Open-source licensing & documentation:**
  - MIT License, reorganized product guides and architecture docs (`docs/`), archived RFC/ADR/milestone history (`docs/history/`), crate-level READMEs, and community guidelines (`CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md`).

[Unreleased]: https://github.com/Eloyye/tokei-flow/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/Eloyye/tokei-flow/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/Eloyye/tokei-flow/releases/tag/v0.1.0
