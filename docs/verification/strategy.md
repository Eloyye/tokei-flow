# Verification strategy

[Documentation index](../README.md) · [RFC 0001](../history/rfcs/0001-tokeiflow.md) · [M0 investigation](../history/milestones/M0-validation.md)

**Every current result must agree with independent clean evaluation** under the stage's declared equivalence contract. No false hit, missing required input, provisional export, unauthorized dispatch or superseded publication is acceptable in the test corpus. A safe miss can be a performance problem and should be explained.

## Coverage policy

**Q72 C supersedes the earlier D selection.** Focus coverage targets on critical behavior. Pair coverage reports with behavioral and mutation tests. Q79 supplied 90% overall and 95% for critical modules. In light of the correction, retain 90% as a contextual reporting benchmark and 95% as a review target for critical modules after establishing the baseline. Neither percentage automatically blocks a merge. There is no universal repository coverage floor.

Prioritize identity and invalidation, freshness and publication, temporal set arithmetic and execution authorization. Report Rust and Python separately as each becomes available. Explain meaningful gaps and document any exclusions. Generated binding code, third-party code and test fixtures should not inflate production coverage.

### How to keep tests independent of implementation

| Assert this observable behavior | Avoid coupling to |
|---|---|
| Two subscribers receive the correct answer while only one expensive operation starts | Internal lock acquisition order or the name of a cache class |
| Undo returns the matching validated result when it remains resident | A particular map layout, traversal order or helper invocation count |
| A strict export remains pending while a preview is available | A private state enum or a sequence of internal callbacks |
| A changed input appears in a structured explanation | Punctuation, formatting or ordering of unrelated human-readable text |
| A cancelled attempt cannot become current | Sleeps that guess when a worker has finished |

Count calls at the external computation boundary when avoiding repeated work is itself the requirement. Use controlled barriers, fake clocks and public observations to reproduce races. A change from an in-memory map to another valid implementation should leave the same tests useful.

**Mutation example.** Remove the generation check and replay A → B → A with an out-of-order completion. The suite must catch the visible stale binding. If a meaningful mutation survives, add a behavior test or explain why the changed behavior is unreachable or equivalent. Treat an exposed correctness defect as blocking even at 100% line coverage.

## Independent oracles

For each deterministic workload, evaluate authoritative inputs through a simple clean path that bypasses production caching, key construction, pruning and optimized sampling. Compare final values, relevant classifications, actual input provenance and required observation coverage. A clean evaluator may reuse the underlying domain algorithm. It must decide *what to compute* independently.

Use exact equality by default. A custom comparison requires a stage-specific version, justification and tests around thresholds and downstream decisions. Keep an optimization disabled when its oracle is missing. Preserve disagreements between nominally deterministic attempts for investigation.

Generate graph shapes, edit sequences, reorderings, optional inputs and worker capabilities. Shrink failing examples and retain the minimal workload, seed and observed result. Reuse a versioned set of language-independent scenarios across Rust, Python and applicable CLI operations. Compare semantic fields. Assert byte equality only for a deliberately canonical, versioned representation.

## Acceptance matrix

The A01–A15 identifiers preserve traceability to revision 0.1. Milestones now follow the revised roadmap. Multi-stage entries grow with the capability.

| Case | Stage | Observable acceptance condition |
|---|---|---|
| A01 | M5 | Single-frame, endpoint, unaligned tail and maximum-bound samples agree with an independent enumerator. Reject zero stride, reversed bounds, overflow and over-limit counts before allocation. |
| A02 | M5 | Split, resize and merge give a complete disjoint partition. Processed-empty differs from missing. Equivalent sources resolve deterministically. |
| A03 | M5 | Logical coverage stays fixed across compatible worker modes. Actual work, assembly or blocking changes as declared. |
| A04 | M5 | A contextual model refuses reuse across changed bounds even for an identical image. Complete compatible originals still hit. |
| A05 | M1, M5 | Mutate each semantic field. Reordering unordered inputs leaves the plan unchanged. Incompatible or conflicting evidence yields no false hit. |
| A06 | M1, M3 | Calibration or anchor changes preserve eligible detections. Undo recovers retained matching results. An unchanged effective output stops propagation where valid. |
| A07 | M1, M3 | Recorded bounce edits affect flights. Repeated-frame changes affect automatic events. Neither introduces an accidental cross-dependency. |
| A08 | M1, M3 | Report cycles, reconsider global inputs in earlier segments and handle A → B → A with late results without publishing stale state. |
| A09 | M3 | Two compatible preview requests during a held solve share work. Strict consumers see pending or failure. Final results use current bindings. |
| A10 | M4 | Interrupt storage transitions, fill the disk, corrupt payloads and evict under a lease. Reopen to a verified result or an explained miss. Preserve edits and job obligations. |
| A11 | M1, M7 | Planning launches nothing. Expired, missing, changed or disallowed proposals cannot authorize uploads or dispatch. Exclude active jobs and verified hits. |
| A12 | M7 | Recover known remote IDs, retain uncertain submissions and cancellations, and isolate model and workspace switches. No blind resubmission. |
| A13 | M1–M3 | Inspection shows the relevant input, producer and reason without sensitive data. An export cannot promote a preview. |
| A14 | M1 onward | Reject invalid graphs and malformed external data at each new boundary. Bound resource consumption and diagnostics. Preserve caller-owned files. |
| A15 | M3, M7 | Fifty concurrent compatible requests start one attempt. One cancellation leaves other consumers active. Final cancellation prevents publication. An explicit retry starts at most one new attempt. |
| A16 | M2–M3 | Rust and Python agree on behavior. Exceptions, detached subscribers, dropped handles and async cancellation leave no orphaned work or invalid references. |
| A17 | M3, M6 | Rapid edits, manual policies, temporary overrides and prefetch respect priority, demand and authorization. Discarding a transient edit leaves committed inputs intact. |
| A18 | M8 | A snapshot calls a result current only if a clean run agrees. A comparison names a cause for every new computation key. Profile counts match the calls that happened. Exports hold no values and the viewer makes no requests. |

## Verification by risk

- **Every relevant change.** Format, lint, build, document and run unit, integration, property and differential tests. Include language conformance and installation checks when binding behavior changes. Inspect coverage reports in context.
- **Targeted checks.** Model state transitions with controlled interleavings. Exercise publication, retries and subscribers with concurrency model checking where synchronization requires it. Fuzz each external parser or artifact reader as it appears. Inject failures around every durable transition.
- **Extended and release checks.** Run larger generated workloads, focused mutation tests, applicable memory-safety checks, dependency and license audits, reproducible benchmarks and package installation on macOS arm64 and Linux x86-64. Track outstanding checks and release limitations by platform.

Keep the pure core in safe Rust. Isolate native interface code and review ownership and lifetime assumptions. Pin tools after proving compatibility. Kani, Loom, Proptest, cargo-fuzz and mutation tooling are candidates. A particular tool choice is separate from the required evidence.

### Selective formal verification

| Priority | Proposed property | Scope and limitation |
|---|---|---|
| M1 | A conflicting dependency cannot justify a current hit | Small pure predicates over declared inputs. Completeness of the declarations needs independent review. |
| M3 | Only the desired, eligible attempt can publish as current | Symbolic generation, epoch, key, attempt, cancellation and preview states. Include a reachable successful path. |
| M5 | Sample counts do not wrap, iteration terminates and coverage partitions correctly | Full arithmetic domains where feasible, bounded iterators and masks with explicit limits |
| M7 | Changed, expired or missing authority blocks dispatch | Pure authorization, submission and delivery transitions (`prove_m7_*`). Provider behavior remains an integration concern. |

Record the production function checked, assumptions, bounds, tool version, expected harnesses and outcome. A timeout or absent harness is unresolved. A proof of one predicate does not prove durability, model parity or whole-system correctness.

## Measurement protocol

Use a fixed seed, input distribution, declared release build and identical backend capabilities. For repeatable microbenchmarks, start with 10 warm-ups and at least 100 measured iterations per scenario. Record revision, platform, CPU, memory, versions, sample size, p50, p95, peak resident memory, actual worker starts and bytes read. Measure initialization, binding overhead, rendering and graph construction separately.

Measure operator feedback from edit to first usable response and from edit to current result. Report whether the application remained interactive while a worker was held. Compare the work and maintenance burden of the original host, a narrow local fix and the shared manager.

### Budgets inherited from revision 0.1

These are **hypotheses**, pending M0 and representative workload data. Set regression limits only after establishing a baseline on a declared reference machine.

| Scenario | Starting hypothesis |
|---|---|
| M3 in-memory status or preview during blocked work | p95 ≤ 50 ms. Record UI blocking separately. |
| M5 coverage over 300 consecutive 1,440-frame segments, 10,000 indexed entries, stride 4 | p95 ≤ 20 ms for one query and ≤ 2 s for the full sweep |
| M5 planning memory | ≤ 256 MiB excluding media and model arrays |
| M5 candidate partial execution | At least 100 representative edits, ≥ 20% fewer newly requested samples on eligible edits and no increase in estimated batch cost |

For the temporal benchmark, use 300 complete entries and 9,700 distractors from other sources. Repeat with overlapping distractors sharing one identity and at most eight observations each. Separate hit, gap and conflict costs. Report eligible edit fraction as well as savings within that subset. Actual GPU seconds, charges and model parity need a separately authorized trial.
