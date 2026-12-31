# M3 findings · Verification, benchmarks, trial comparison, and release readiness

30 December 2026 · [Historical records](../README.md) · [Interactive coordinator guide](../../guides/interactive-coordinator.md) · [Roadmap](../../roadmap.md) · [Verification strategy](../../verification/strategy.md) · [M0 findings](M0-findings.md) · [M1 findings](M1-findings.md)

> [!NOTE]
> **Historical record.** Point-in-time verification packet recorded at M3 MVP completion. Milestones M4–M8 have since been implemented and MIT licensing has been adopted for `v0.1.0`.

**Summary.** M3 delivers the interactive MVP: a single authoritative safe-Rust (`unsafe_code = "forbid"`) `Coordinator` with concurrent host workers, reactive subscriptions, sync and async Rust/Python interfaces, generation-guarded publication authority, separate bounded provisional previews, bounded retry/backoff, all five execution policies, and a four-step two-stage integration trial. Zero new third-party Rust dependencies were added (`Cargo.lock` unchanged). All 9 Kani proof harnesses (5 M1 + 4 M3), 8 targeted M3 correctness mutations, 1,024-case differential property testing, shared Rust/Python conformance (`incremental-v1.json` + `interactive-v1.json`), isolated Python release wheel checks, and M3 latency benchmarks pass on Linux x86-64.

---

## 1. Environment and verification scope

| Field | Measured local environment |
|---|---|
| Host OS / kernel | Linux x86-64 (`Linux 6.18.65`, Ubuntu 24.04) |
| Rust toolchain | `rustc 1.100.0` · `cargo 1.100.0` (Rust 2024 edition, workspace MSRV `1.88`) |
| Python toolchain | CPython `3.12.16` · `PyO3 0.30.1` · `maturin 1.17.3` · `ruff` · `mypy --strict` |
| Formal verifier | `kani-verifier 0.69.0` |
| Coverage toolchain | Rust `llvm-tools` (`llvm-profdata` + `llvm-cov`, `-C instrument-coverage`) |
| Core production crates | `petgraph 0.8.3`, `blake3 1.8.9`, `thiserror 2.0.27`, optional `serde 1.0.230` (unchanged from M1) |

### Local vs CI matrix

| Check | Linux x86-64 (local) | CI matrix (`.github/workflows/ci.yml`) |
|---|---|---|
| `cargo fmt --all -- --check` | Executed — Pass | `ubuntu-latest` + `macos-latest` |
| `cargo test --locked -p tokeiflow --no-default-features` | Executed — Pass | `ubuntu-latest` + `macos-latest` |
| `cargo clippy --locked --workspace --all-targets` (default & `--all-features`, `-D warnings`) | Executed — Pass (0 warnings) | `ubuntu-latest` + `macos-latest` |
| `cargo test --locked --workspace` (default & `--all-features`) | Executed — Pass | `ubuntu-latest` + `macos-latest` |
| Standalone examples (`basic_incremental`, `video_pipeline`, `interactive_trial`) | Executed — Pass | `ubuntu-latest` + `macos-latest` |
| `cargo bench --locked --workspace --no-run` | Executed — Pass | `ubuntu-latest` + `macos-latest` |
| `RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps --all-features` | Executed — Pass (0 warnings) | `ubuntu-latest` + `macos-latest` |
| `ruff format --check python`, `ruff check python`, `mypy --strict python/tokeiflow` | Executed — Pass | `ubuntu-latest` |
| Isolated release wheel + 31 Python tests + both examples + CLI parity (`python/check_wheel.py`) | Executed — Pass (CPython 3.12.16) | `ubuntu-latest` + `macos-latest` (arm64) × CPython `3.10` & `3.15` |
| Extended `PROPTEST_CASES=1024` differential sweep | Executed — Pass | `extended-verification` (Linux) |
| `cargo kani --tests -p tokeiflow` (9 harnesses) | Executed — Pass (9/9 verified) | `extended-verification` (Linux) |
| LLVM source-based coverage (`llvm-cov`) | Executed — Reported below | `extended-verification` (Linux) |
| Release M3 benchmarks (`cargo bench --bench coordinator_benchmarks`) | Executed — Reported below | Linux baseline only (not run locally on Apple Silicon) |

---

## 2. Automated test & conformance inventory

| Suite | Location | Scope | Result |
|---|---|---|---|
| Exhaustive predicate unit tests | `crates/tokeiflow/src/decision.rs` | M1 truth tables + exhaustive M3 truth tables over `evaluate_publication_authority` (256 states), `evaluate_preview_eligibility` (512 states), `evaluate_retry_eligibility` (64 states), and `evaluate_retention_authority` (32 states) | 5/5 Pass |
| Interactive coordinator acceptance & races | `crates/tokeiflow/tests/interactive_coordinator.rs` | A06 interactive pruning & multithreaded stress, A08 `A -> B -> A` out-of-order late completions (`CancelCooperative` & `CompleteForReuse`), A09 RFC §2 worked edit + shared preview + strict export + failure coexistence, A13/A16 async `Future` + progress + redaction + drop safety + non-mutating `verify_clean`, A14 bounded queue/preview/event lag, A15 50-way coalescing + partial/final cancel + failure preservation + bounded auto-retry + explicit retry coalescing, A17 all 5 execution policies | 11/11 Pass |
| Two-stage integration trial (Rust) | `crates/tokeiflow/tests/two_stage_trial.rs` | All 4 Roadmap M3 steps (shadow planner -> flights-only -> flights+events shared coordinator -> held P8, 5x repeated reads, bounce S12, strict export, P9 supersession, undo, rollback) | 1/1 Pass |
| Shared Rust/Python conformance | `fixtures/incremental-v1.json`, `fixtures/interactive-v1.json`, `crates/tokeiflow/tests/conformance.rs`, `python/tests/test_conformance.py` | Exact behavioral parity across M1/M2 incremental and M3 interactive scenarios (strict vs preview, bounce isolation, generation bump on undo, failure+preview coexistence) | Rust 2/2, Python 2/2 Pass |
| Python M3 coordinator, `asyncio`, and GC tests | `python/tests/test_coordinator.py` | 50-thread sync & 50-task `asyncio` coalescing, `asyncio.Task.cancel()` propagating to Rust workers, dropped handles, cyclic callback GC collectability, `CompleteForReuse` supersession, all 5 policies (`manual_clock` debounce + `latest_only`), redacted failures, `TemporaryFailure` auto-retry, `async for` progress events, bounded queue/preview/event lag, error boundaries | 7/7 Pass (31/31 total Python wheel tests) |
| M1 & M2 regression suites | `acceptance_scenarios`, `catalog_lifecycle`, `graph_validation`, `identity_and_contracts`, `plan_identity`, `proptest_differential` (1,024 cases), `tokeiflow-inspect`, `test_binding.py`, `test_cli.py` | Zero regressions across all M1/M2 contracts | All Pass |

---

## 3. Selective formal verification (Kani)

All 9 Kani harnesses in `crates/tokeiflow/src/decision.rs` verify the **production decision predicates** directly (`cargo kani --tests -p tokeiflow` with `kani-verifier 0.69.0`):

| Harness | Production function(s) | Property proved | Outcome & time |
|---|---|---|---|
| `prove_publication_authority_soundness` | `evaluate_publication_authority` | `PublishCurrent` iff epoch, generation, key, and attempt all match, valid output, no conflict, neither cancelled nor provisional; cancelled, provisional, and stale-generation attempts never publish as current | **VERIFIED** (0.146 s) |
| `prove_preview_eligibility_soundness` | `evaluate_preview_eligibility` | Strict reads always return `IneligibleStrictMode`; missing, conflicted, cross-workspace, scope-mismatched, or schema-mismatched prior evidence never yields `EligibleProvisional` | **VERIFIED** (0.127 s) |
| `prove_retry_eligibility_soundness` | `evaluate_retry_eligibility` | Conflicted keys always block (`BlockedByConflict`); non-retryable failures never auto-retry; existing active attempts always coalesce (`CoalesceWithActive`) | **VERIFIED** (0.171 s) |
| `prove_retention_authority_soundness` | `evaluate_retention_authority` | Cancelled, invalid, or non-retained outputs always `Discard`; provisional outputs never `RetainInCatalog` | **VERIFIED** (0.317 s) |
| 5 M1 harnesses (`prove_port_readiness_soundness`, `prove_aggregate_readiness_blocking_dominates`, `prove_cache_reuse_rejects_incompatible_or_conflicted`, `prove_conflict_detection_soundness`, `prove_change_pruning_preserves_independent_changes`) | M1 core predicates | All M1 soundness invariants preserved | **VERIFIED** (5/5, 0.065–1.340 s) |

**Limitations.** Kani verifies the pure finite-domain decision predicates; concurrent interleavings, host worker pools, Python GIL handoffs, and bounded LRU/queue mechanics are verified via controlled `ManualExecutor` tests, multithreaded stress tests, and Python `asyncio` tests rather than symbolic concurrency model checking.

---

## 4. Code coverage (Q72-C) and targeted M3 mutation audit

### Per-module LLVM source-based coverage (`cargo test --locked -p tokeiflow --all-features`)

| Module | Criticality | Functions | Line coverage | Notes |
|---|---|---:|---:|---|
| `decision.rs` | Critical | 23 / 23 (100.0%) | **100.00%** (362/362) | Complete line, truth-table, and Kani coverage |
| `catalog.rs` | Critical | 19 / 19 (100.0%) | **94.51%** (155/164) | Defensive conflict-on-conflict branches |
| `graph.rs` | Critical | 57 / 64 (89.1%) | **94.17%** (549/583) | Post-validation guards and convenience accessors |
| `engine.rs` | Critical | 73 / 78 (93.6%) | **93.53%** (1,273/1,361) | Defensive fallbacks |
| `value.rs` | Critical | 81 / 86 (94.2%) | **93.36%** (422/452) | `Debug` impls and minor accessors |
| `coordinator/types.rs` | Core M3 | 7 / 8 (87.5%) | **92.31%** (48/52) | Builder/accessor convenience methods |
| `input.rs` | Core API | 11 / 13 (84.6%) | **85.48%** (53/62) | `Display` formatting branches |
| `coordinator/state.rs` | Critical M3 | 164 / 197 (83.2%) | **84.71%** (2,626/3,100) | Uncovered lines are mainly defensive `UnknownNode`/shutdown-race guards and `Debug` impls |
| `preview.rs` | Core M3 | 11 / 14 (78.6%) | **82.65%** (81/98) | Helper accessors (`is_empty`, `len`) |
| `computation.rs` | Core API | 42 / 53 (79.2%) | 79.10% (265/335) | `Debug` impls and error formatting |
| `policy.rs` | Core M3 | 17 / 21 (81.0%) | 76.11% (86/113) | Config validation error branches |
| `coordinator/mod.rs` | Core M3 | 60 / 84 (71.4%) | 75.83% (803/1,059) | Convenience wrappers (`set_typed_input`, `shutdown_nonblocking` exercised by Python wheel tests) |
| `explain.rs`, `id.rs`, `executor.rs`, `clock.rs`, `error.rs` | Support/Adapters | — | 52.17%–74.60% | `Debug`/`Display` formatting, manual/pool edge helpers |
| **Total (`tokeiflow`)** | — | **656 / 801 (81.9%)** | **85.28%** (7,225/8,472) | Production core crate only (tests/examples/benches excluded) |

### Targeted M3 mutation audit (8 correctness mutants)

Executed in an isolated `/tmp` copy against both `cargo test --lib` (unit truth tables) and `cargo test --test interactive_coordinator` (end-to-end coordinator tests):

| Mutant | Description | Unit suite | Integration suite | Notes |
|---|---|---|---|---|
| M3-1 | Disable `generation_matches` in `evaluate_publication_authority` | **KILLED** | Defense-in-depth (`attempt_matches` also rejects) | Both unit + Kani kill directly; `M3-8` tests removing the full authority layer |
| M3-2 | Disable `is_cancelled` in `evaluate_publication_authority` | **KILLED** | Defense-in-depth (`attempt_matches` + retention reject) | Both unit + Kani kill directly |
| M3-3 | Disable `is_provisional` in `evaluate_publication_authority` | **KILLED** | **KILLED** (timeout) | Causes provisional attempt to corrupt strict waiter state |
| M3-4 | Allow `ReadMode::Strict` in `evaluate_preview_eligibility` | **KILLED** | Defense-in-depth (outer `mode == ReadMode::Preview` gate) | Both unit + Kani kill directly |
| M3-5 | Allow provisional outputs into `Catalog` in `evaluate_retention_authority` | **KILLED** | **KILLED** (timeout) | Contaminates authoritative catalog with provisional output |
| M3-6 | Ignore `active_attempt_exists` in `evaluate_retry_eligibility` | **KILLED** | Defense-in-depth (`in_flight_by_key` coalesces) | Both unit + Kani kill directly |
| M3-7 | Allow non-retryable failures to auto-retry in `evaluate_retry_eligibility` | **KILLED** | **KILLED** (timeout) | Breaks failure preservation invariant |
| M3-8 | Key-only publication (bypass generation/attempt/cancelled authority on `A -> B -> A`) | **KILLED** | **KILLED** (`a08_aba_out_of_order_cancel_cooperative_never_publishes_stale`) | **Mutation-driven test improvement:** initially survived integration because `sub.snapshot()` consulted the clean catalog while ignoring spurious `ResultPublished` events; adding explicit `ResultPublished` event assertions closed the gap end-to-end. |

---

## 5. Interactive latency benchmarks (vs 50 ms budget)

Executed via `cargo bench --locked --bench coordinator_benchmarks` (optimized release build, 10 warm-up + 200 measured iterations on Linux x86-64):

| Workload | Execs / iter | p50 (µs) | p95 (µs) | Max (µs) | Margin vs 50 ms p95 budget |
|---|---:|---:|---:|---:|---:|
| `status_strict_during_blocked_1seg` | 0 | 6.37 | **6.70** | 43.42 | **~7,460× under budget** |
| `preview_warm_during_blocked_1seg` | 0 | 44.22 | **80.47** | 151.97 | **~620× under budget** |
| `bounce_edit_and_preview_1seg` | 0 | 48.23 | **86.61** | 226.50 | **~577× under budget** |
| `coalesce_50_compatible_requests` | 1 | 983.34 | **1,123.24** | 3,277.31 | **~44× under budget** |
| `preview_warm_sweep_24seg_both_stages` (48 targets) | 0 | 2,225.70 | **3,065.93** | 5,569.57 | **~16× under budget** |

Every interactive status, preview, edit-response, coalesced burst, and 24-segment sweep benchmark completes orders of magnitude below the 50 ms p95 target while slow upstream player-tracking work is held pending.

---

## 6. Two-stage trial comparison against M0

Comparing the M3 two-stage trial (`crates/tokeiflow/tests/two_stage_trial.rs` and `python/examples/two_stage_trial.py`) against the M0 baseline findings (`docs/milestones/M0-findings.md`):

| Metric / property | M0 legacy host behavior | M3 shared Coordinator trial |
|---|---|---|
| Repeated pending reads (5× during held `P8` player solve) | Ball flights and automatic events each re-ran provisional detection on every poll (5× flight + 5× events = 10 runs) | Shared bounded `PreviewCache` runs each stage **once** (1× flight + 1× events = 2 runs; 4 subsequent reads served from preview cache at ~44 µs p50) |
| Bounce edit (`S12`) while `P8` is pending | Recomputed flight; risk of cross-stage coupling | Updates only `flight` provisional preview; `events` generation and preview remain untouched (0 extra `events` runs) |
| Strict export while `P8` is pending | Required bespoke per-stage guard glue | `ReadMode::Strict` enforces `Unavailable` / `PendingUpstream` structurally; provisional previews never leak to strict exports or durable storage |
| Stage lifecycle glue | Duplicated across ball flights and automatic events | Both stages share one `Coordinator` adapter (`managed_stage`), identical freshness/work-status state machine, and unified undo recovery |
| Undo back to `(P7, S11)` | Recomputed or relied on ad-hoc cache keys | Reuses validated historical catalog entries with **0 executions** and advances target `Generation` |
| Rollback safety | N/A | Disabling the flag (`RolloutMode::LegacyOnly`) resumes legacy execution with zero lost edits and zero provisional contamination in `durable_final_cache` |

---

## 7. Continuation and release-readiness assessment

**M3 continuation criteria met:**
- Both stages (`ball_flight` and `automatic_events`) share one authoritative coordinator, freshness/work-status state machine, and preview cache with zero duplicated lifecycle glue.
- Final strict outputs match clean-run evaluation (`verify_clean` + independent clean oracle), stale `A -> B -> A` publication tests pass (and kill `M3-8`), and interactive status/preview latency stays well under 50 ms p95.
- Both Rust and Python (sync + `asyncio`) pass the shared conformance fixtures (`incremental-v1.json` and `interactive-v1.json`) with clean rollback verified.

**Pre-release checklist (per Roadmap M3 release decision — no automatic publication implied):**
- **Remaining open items before publishing an external experimental package:** settle package license metadata and third-party notices, confirm repository ownership and maintenance policy, verify CI green across `ubuntu-latest` + `macos-latest` (arm64) × CPython `3.10` & `3.15`, and conduct a real-host opt-in trial in `pb-tokei` when ready.
- **Known M3 scope boundaries:** In-memory catalog retention remains unbounded until explicit invalidation or M4 persistence; graph topology remains immutable per coordinator instance (rebuild with `Catalog` carryover for topology edits); M4–M8 remain conditional on demonstrated real-host evidence.
