# M1 findings · Verification, benchmarks, and M2 readiness

29 December 2026 · [Historical records](../README.md) · [Core engine architecture](../../architecture/core-engine.md) · [Roadmap](../../roadmap.md) · [Verification strategy](../../verification/strategy.md) · [ADR 0001](../decisions/0001-m0-engine.md)

> [!NOTE]
> **Historical record.** Point-in-time verification packet recorded at M1 completion (before M2 began). All milestones M0–M8 are now implemented in `v0.1.0`.

**Summary.** M1 delivers the standalone, safe-Rust (`unsafe_code = "forbid"`) incremental computation core in [`crates/tokeiflow`](../../../crates/tokeiflow/Cargo.toml). All 7 acceptance scenarios (A–G), the M0 13-step trace replay, 1,024 randomized differential DAG/edit traces against an independent clean-run oracle, 5 Kani formal verification proof harnesses, and 10 targeted correctness mutations pass on Linux x86-64.

M2 has not begun. No production Python bindings, persistence layer, async runtime, or `pb-tokei` modifications were introduced.

---

## 1. Environment and reproducibility metadata

| Field | Measured local environment |
|---|---|
| Host OS / kernel | Linux x86-64 (`Linux 6.18.65`, Ubuntu 24.04) |
| CPU | Intel Xeon Platinum 8581C @ 2.10 GHz (4 vCPU) |
| Memory | 15 GiB RAM |
| Rust toolchain | `rustc 1.100.0 (0ef1bc386 2026-11-09)` · `cargo 1.100.0` (Rust 2024 edition, workspace MSRV `1.88`) |
| Production dependencies | `petgraph 0.8.3`, `blake3 1.8.9`, `thiserror 2.0.27`, optional `serde 1.0.230` |
| Dev dependencies | `proptest 1.12.0`, `serde_json 1.0.157` |
| Formal verifier | `kani-verifier 0.69.0` (Kani bundle `kani-0.69.0-x86_64-unknown-linux-gnu`) |
| Coverage toolchain | Rust `llvm-tools` (`llvm-profdata` + `llvm-cov`, `-C instrument-coverage`) |

### Local vs CI verification scope

| Check | Linux x86-64 (local) | macOS arm64 |
|---|---|---|
| `cargo fmt --all -- --check` | Executed — Pass | Configured in `.github/workflows/ci.yml` (`macos-latest`) — CI-verified |
| `cargo clippy --locked --all-targets` (default & `--all-features`, `-D warnings`) | Executed — Pass (0 warnings) | Configured in CI — not run locally |
| `cargo test --locked` (default & `--all-features`, unit + integration + proptest + doctest) | Executed — Pass (27/27 tests) | Configured in CI — not run locally |
| `cargo run --locked --example basic_incremental` & `video_pipeline` | Executed — Pass | Configured in CI — not run locally |
| `cargo bench --locked --workspace --no-run` (compile check) | Executed — Pass | Configured in CI — not run locally |
| `RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --all-features` | Executed — Pass (0 warnings) | Configured in CI — not run locally |
| Extended `PROPTEST_CASES=1024` differential sweep | Executed — Pass | Configured in CI extended job (Linux) |
| `cargo kani --tests -p tokeiflow` (5 harnesses) | Executed — Pass (5/5 verified) | Configured in CI extended job (Linux) |
| LLVM source-based coverage (`llvm-cov`) | Executed — Reported below | Configured in CI extended job (Linux) |
| Release benchmarks (`cargo bench --bench engine_benchmarks`) | Executed — Reported below | Not run on Apple Silicon (Linux baseline only) |

---

## 2. Automated testing and differential verification

### Suite inventory

| Suite | File | Scope | Result |
|---|---|---|---|
| Exhaustive predicate unit tests | `crates/tokeiflow/src/decision.rs` | Complete finite-domain checks over all 10 port-readiness pairs, all 2,048 `ReuseCheckInput` bit combinations, conflict checks, and edge-pruning combinations | 3/3 Pass |
| Acceptance scenarios A–G & M0 trace | `crates/tokeiflow/tests/acceptance_scenarios.rs` | Scenarios A (basic incremental + undo), B (change pruning + independent propagation), C (diamond + cross-target sharing), D (8-stage multi-segment video workflow + global tracking + M0 13-step trace), E (float32 conflict, threshold-crossing counterexample, versioned canonicalizer), F (invalid graphs/cycles/ports/schemas/workspaces/`NaN`), G (side-effect-free planning + deferred decisions + 4-state optional inputs) | 11/11 Pass |
| Identity, contracts, and API boundaries | `crates/tokeiflow/tests/identity_and_contracts.rs` | A05 semantic-field mutation sensitivity & port/param permutation invariance, prefix-free canonical encoding, `CachePolicy::Disabled`, `ForceMode`, conflict recovery via `invalidate_key`, mismatched-dependency refusal, `Engine::with_catalog` topology-rebuild carryover & conflict/version safety, `DynamicValue`/custom schemas, `serde` JSON round-trip | 9/9 Pass |
| Property-based & differential oracle | `crates/tokeiflow/tests/proptest_differential.rs` | Randomized DAG topologies (2–4 inputs, 3–6 computations with quantizers, fallible ops, uncached ops, optional ports) and 15–35 step traces (edits, undos, unavailable/absent/failed toggles, invalidations, forced recomputations) verified step-by-step against independent `tests/common/reference_oracle.rs` | 3/3 Pass (128 default cases & 1,024 extended cases, 0 mismatches) |
| Rustdoc example | `crates/tokeiflow/src/lib.rs` | Public Scenario A crate-level example | 1/1 Pass |
| Runnable standalone examples | `examples/basic_incremental.rs`, `examples/video_pipeline.rs` | End-to-end native Rust usage with zero Python or `pb-tokei` dependencies | 2/2 Pass |

### Independent reference oracle design

`crates/tokeiflow/tests/common/reference_oracle.rs` evaluates any target directly from the graph topology and authoritative `InputSnapshot` without touching `Engine`, `Catalog`, `ComputationKey`, invalidation, or change pruning. At every step of every generated trace, the differential suite asserts:

1. `Engine::plan_with` invokes **zero** registered computation closures.
2. When `plan.outcome == PlanOutcome::ReadyToReuse`, `Engine::evaluate_with` performs **zero** executions.
3. When `plan.outcome == PlanOutcome::Blocked`, `Engine::evaluate_with` returns `Err(EvalError::Blocked { .. })`.
4. Every `Available`, `Blocked`, and `Failed` outcome matches `evaluate_clean` identically.

---

## 3. Selective formal verification (Kani)

Five Kani proof harnesses in `crates/tokeiflow/src/decision.rs` verify the **actual production predicates** called by `Engine::plan_with`, `Engine::evaluate_with`, and `Catalog::record`. Executed locally with `kani-verifier 0.69.0` (`cargo kani --tests -p tokeiflow`):

| Harness | Production function(s) verified | Property proved | Bounds & assumptions | Outcome & time |
|---|---|---|---|---|
| `prove_port_readiness_soundness` | `evaluate_port_readiness` | Required ports never succeed on absent/unavailable/failed; optional unavailable/failed never coerce to `ReadyIntentionallyAbsent`; `ReadyIntentionallyAbsent` requires `Optional` + `IntentionallyAbsent` | Complete symbolic domain over `PortKind` (2) × `PortUpstreamOutcome` (5) | **VERIFIED** (0/46 failed, 0.066 s) |
| `prove_aggregate_readiness_blocking_dominates` | `evaluate_port_readiness`, `aggregate_node_readiness` | Any blocked port strictly dominates deferral and readiness | Bounded slice of 4 arbitrary ports | **VERIFIED** (0.687 s) |
| `prove_cache_reuse_rejects_incompatible_or_conflicted` | `evaluate_cache_reuse` | Conflicted/disputed keys always return `BlockedByConflict`; `Reuse` is returned iff caching enabled, not forced, present, unconflicted, and all 7 compatibility checks hold | Complete symbolic domain over all 11 boolean fields ($2^{11} = 2{,}048$ states) | **VERIFIED** (0.069 s) |
| `prove_conflict_detection_soundness` | `check_evidence_conflict` | Matching `ComputationKey` with differing exact content always yields `Conflict`; `Consistent` implies both key and exact content match | Complete symbolic domain (4 states) | **VERIFIED** (0.035 s) |
| `prove_change_pruning_preserves_independent_changes` | `evaluate_edge_propagation`, `aggregate_node_propagation` | Pruning requires prior binding, reconsidered completed upstream, matching contract, and matching digest; pruning on one edge never hides a `Propagated` edge on another port | Complete symbolic domain for `e0` + bounded 3-edge aggregation | **VERIFIED** (0.331 s) |

**Limitations.** These proofs establish soundness of the pure decision predicates over their declared inputs; they do not prove cryptographic collision resistance of BLAKE3, completeness of user-declared computation dependencies, or graph wiring beyond the `GraphBuilder` validation tests.

---

## 4. Code coverage (Q72-C policy) and targeted mutation audit

### Per-module LLVM source-based coverage (`cargo test --all-features`)

Per corrected Q72-C (`docs/verification/strategy.md#coverage-policy`), coverage informs review rather than enforcing a universal merge gate. Review targets from Q79 are ~95% for critical correctness modules and ~90% overall for context:

| Module | Criticality | Functions | Line coverage | Notes on remaining uncovered lines |
|---|---|---:|---:|---|
| `decision.rs` | Critical | 13 / 13 (100.0%) | **100.00%** (181/181) | Full line, function, exhaustive truth-table, and Kani coverage |
| `graph.rs` | Critical | 53 / 60 (88.3%) | **93.87%** (521/555) | Uncovered lines are mostly defensive unreachable/post-validation fallbacks and `TypedNodeRef::clone`/`into_id` convenience methods |
| `engine.rs` | Critical | 62 / 67 (92.5%) | **93.56%** (1,163/1,243) | Uncovered lines are defensive post-validation `UnknownNode` guards and `CatalogSlot` defensive fallback arms |
| `value.rs` | Critical | 81 / 86 (94.2%) | **93.36%** (422/452) | Uncovered lines are `Debug` formatting impls and minor helper accessors |
| `catalog.rs` | Critical | 16 / 18 (88.9%) | **89.06%** (114/128) | Uncovered lines are utility accessors (`is_empty`, `get_artifact`) and conflict-on-already-conflicted guard |
| `computation.rs` | Core API | 36 / 48 (75.0%) | 75.00% (207/276) | Uncovered lines are `Debug` impls and parameter-error formatting branches |
| `input.rs` | Core API | 8 / 12 (66.7%) | 68.52% (37/54) | Uncovered lines are convenience constructors (`pending`, `failed`) and `Display` branches |
| `id.rs` | Core API | 25 / 39 (64.1%) | 67.28% (109/162) | Uncovered lines are `Display`/`AsRef`/`to_hex` formatting helpers and malformed-hex `serde` error branches |
| `explain.rs` | Core API | 10 / 18 (55.6%) | 61.90% (39/63) | Uncovered lines are helper query filters (`blocked_nodes`, `executed_nodes`, `reused_nodes`, `node_plan`) |
| `error.rs` | Diagnostics | 1 / 3 (33.3%) | 35.29% (6/17) | Uncovered lines are `Display` helpers (`format_cycle_path`, `FloatIssue::fmt`) |
| **Total** | — | **305 / 364 (83.8%)** | **89.40%** (2,799/3,131) | Production crate only (tests, examples, benches, dependencies excluded) |

### Targeted mutation audit (10 high-risk correctness mutants)

Executed in an isolated scratch copy against `cargo test --offline`:

| Mutant | Target module | Description | Result |
|---|---|---|---|
| M1 | `decision.rs` | Remove `entry_present && entry_conflicted` guard in `evaluate_cache_reuse` | **KILLED** |
| M2 | `decision.rs` | Coerce optional `Unavailable` port to `ReadyIntentionallyAbsent` | **KILLED** |
| M3 | `decision.rs` | Early-return `AllChangesPruned` when a `Pruned` edge precedes `Propagated` | **KILLED** |
| M4 | `catalog.rs` | Treat conflicting exact content for same key as `AlreadyConsistent` | **KILLED** |
| M5 | `value.rs` | Truncate `f64` to `f32` inside `CanonicalEncoder::write_f64` | **KILLED** |
| M6 | `graph.rs` | Disable cross-workspace dependency check | **KILLED** |
| M7 | `engine.rs` | Omit `SemanticVersion` from `compute_computation_key` | **KILLED** |
| M8 | `graph.rs` | Bypass cycle check in deterministic topological sort | **KILLED** |
| M9 | `decision.rs` | Skip `all_dependencies_match` check in `evaluate_cache_reuse` | **KILLED** (unit + added integration test) |
| M10 | `value.rs` | Allow `f64::NAN` inside `CanonicalEncoder::write_f64` | **KILLED** |

**Notable mutation discovery (M9):** During the initial mutation pass, M9 was killed by the unit truth-table test and Kani, but survived the integration tests alone because no integration test had injected externally restored evidence whose `ComputationKey` matched while its recorded `DependencyEvidence` disagreed. Adding an explicit behavioral test in `tests/identity_and_contracts.rs` closed that end-to-end gap (M9 is now killed by `identity_and_contracts` independently).

---

## 5. Benchmark methodology and measured results

Executed via `cargo bench --bench engine_benchmarks` (optimized release profile, 10 warm-up iterations, 200 measured iterations per workload, `std::hint::black_box`, single-threaded on Intel Xeon Platinum 8581C, Linux x86-64):

| Workload | Nodes | Edges | Execs / iter | p50 (µs) | p95 (µs) | Min (µs) | Max (µs) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `graph_build_1seg` | 15 | 17 | 0 | 29.89 | 52.89 | 28.28 | 133.95 |
| `graph_build_32seg` | 201 | 358 | 0 | 439.20 | 476.49 | 390.35 | 640.65 |
| `graph_build_300seg` | 1,809 | 3,306 | 0 | 4,806.46 | 5,668.78 | 4,606.11 | 6,518.42 |
| `cold_eval_1seg_pair` | 15 | 17 | 6 | 82.47 | 113.02 | 78.69 | 181.43 |
| `warm_eval_1seg_pair` | 15 | 17 | 0 | 62.66 | 85.13 | 60.61 | 105.51 |
| `plan_warm_1seg_pair` | 15 | 17 | 0 | 46.42 | 68.10 | 45.37 | 73.88 |
| `plan_dirty_deferred_1seg` | 15 | 17 | 0 | 32.84 | 40.71 | 32.15 | 62.15 |
| `single_input_invalidation_1seg` | 15 | 17 | 1 | 65.81 | 90.45 | 62.78 | 245.97 |
| `historical_reuse_undo_1seg` | 15 | 17 | 0 | 30.71 | 39.16 | 29.90 | 59.34 |
| `change_pruning_equiv_geometry_1seg` | 15 | 17 | 1 | 39.13 | 55.67 | 37.10 | 76.43 |
| `shared_diamond_16way_invalidate` | 19 | 33 | 18 | 154.53 | 194.80 | 128.07 | 527.46 |
| `large_300seg_single_target_warm` | 1,809 | 3,306 | 0 | 33.14 | 41.60 | 31.91 | 75.18 |
| `large_300seg_single_edit` | 1,809 | 3,306 | 1 | 36.71 | 55.18 | 33.90 | 70.79 |
| `large_300seg_full_sweep_warm` (600 targets) | 1,809 | 3,306 | 0 | 23,556.83 | 25,237.92 | 22,119.46 | 27,726.38 |
| `large_300seg_full_sweep_plan` (600 targets) | 1,809 | 3,306 | 0 | 18,052.33 | 20,066.90 | 16,965.36 | 25,308.10 |

- **Process peak RSS (`VmHWM`)** across the entire benchmark suite (including the 1,809-node graph and 600-entry populated catalog): **27,592 KiB (~26.9 MiB)**.

### Interpretation and contextual comparison with M0

1. **Reachable-subgraph scaling works as designed:** Querying or editing a single segment inside a **1,809-node, 3,306-edge** 300-segment graph takes **33.1 µs / 36.7 µs p50**—virtually identical to a 15-node single-segment graph (**30.7 µs**)—because precomputed `topo_rank` + reverse-BFS extracts only the reachable closure (`O(V_reach log V_reach + E_reach)`).
2. **Do not compare raw sweep microseconds directly against M0's prototype:** M0's explicit probe took 7.63 µs for a 300-segment sweep because it ran a fixed 8-node `[u32; 4]` tuple scan with no cryptographic hashing, no general graph validation, no catalog lookups, no provenance tracking, and no structured explanation objects. M1's full 600-target sweep (23.6 ms warm / 18.1 ms plan) computes BLAKE3 `ComputationKey`s, checks all 7 catalog compatibility predicates, and constructs complete structured `EvaluationExplanation` / `Plan` trees for every target.
3. **Observed optimization headroom (deferred until needed):** Each `evaluate`/`plan` call currently re-derives `EquivalenceContract::Exact.equivalence_digest` for reachable input nodes and re-hashes `ComputationKey`s from scratch on unchanged nodes. Memoizing the exact `EquivalenceDigest` directly on `ValueEnvelope` and skipping key re-hashing when a node's upstream `Revision`/bindings are unchanged could reduce full-sweep overhead dramatically if M3+ interactive sweeps ever show it as a bottleneck. Per M1 engineering discipline, no premature optimization was added because single-target latency is already ~33–66 µs (3 orders of magnitude below M3's 50 ms interactive budget hypothesis).

---

## 6. Unexpected discoveries, risks, and unresolved questions

### Discoveries during M1
1. **Oracle counter isolation:** Because an independent clean-run reference oracle reuses the same registered pure closures, tests measuring engine execution counts must isolate call-count deltas around `engine.evaluate(...)` separately from oracle verification passes.
2. **Mutation-driven gap discovery (M9):** Unit truth tables and Kani proved the `all_dependencies_match` guard, while mutation testing revealed that integration tests did not yet exercise restored external evidence carrying mismatched dependency provenance. Closing this improved real-world resilience for M4 persistence adapters.
3. **Workspace MSRV bumped from 1.85 to 1.88:** `proptest 1.12.0` requires Rust 1.88 (also matching `slice::as_chunks` stabilization). Both `Cargo.toml` (`rust-version = "1.88"`) and `clippy.toml` reflect this explicitly.

### Remaining risks and technical debt
1. **Unbounded in-memory catalog retention:** M1 retains all historical validated entries in memory until explicitly invalidated (`invalidate_node`, `invalidate_key`, `clear_catalog`). Bounded memory budgets and LRU/pin-aware eviction are intentionally deferred to M4.
2. **Immutable graph topology after `GraphBuilder::build`:** Dynamic graph edits (such as splitting/merging play segments during an editing session in `pb-tokei`) build a new validated `DependencyGraph` and carry over cached results safely via `Engine::with_catalog(new_graph, old_engine.into_catalog())` (or `old_engine.catalog().clone()`), preserving compatible historical entries and quarantined conflicts while continuing `AttemptId` monotonically.
3. **macOS arm64 not executed locally:** All local verification ran on Linux x86-64. GitHub Actions CI is configured for `macos-latest` (arm64) and `ubuntu-latest` (x86-64) to exercise both platforms on every push and PR.
4. **Input `Exact` equivalence re-hashing on large sweeps:** Noted in §5 above; straightforward optimization if multi-hundred-segment full-sweep latency becomes hot in M3.

---

## 7. Readiness assessment for M2

**Evidence supports proceeding to M2 upon product owner review:**
- All 15 M1 Definition-of-Done items are verified locally on Linux x86-64.
- The core API (`ValueSchema`, `DynamicValue`, `ValueEnvelope`, `ComputationDefinition::builder_with_schema`, `Engine::with_catalog`, `InputState`, `Plan`, `EvaluationExplanation`, optional `serde`) was designed without Rust-only `TypeId` leakage, giving M2's PyO3 binding layer a clean, safe descriptor boundary.
- Before beginning M2, the product owner should review M1 and explicitly authorize merging and moving to M2.
