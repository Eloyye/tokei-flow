# ADR 0001 · M0 engine and binding recommendation

**Status** · Proposed for review, 29 December 2026. M1 has not started.

[Investigation findings](../milestones/M0-findings.md) · [Specifications](../rfcs/0001-tokeiflow.md) · [Reproduction](../../experiments/m0/README.md)

## Recommendation

If the project continues, use an explicit graph of typed inputs in Rust. Use a small graph primitive for validation and ordering. Start with the tested petgraph candidate. Keep prior result identities, desired bindings and the reasons for a decision in one inspectable representation. Use PyO3 with maturin for the first Python boundary. Preserve the algorithms and worker ownership in the host.

First agree how to treat values changed by persistence. Keep separate evidence for fresh and decoded payloads until the host declares a canonical representation and demonstrates downstream equivalence. Do not silently introduce a floating-point tolerance.

## Comparison

Both fixed-shape probes evaluated a calibration descriptor, two stage-specific inputs, a model and actual player identity for flights and events. A separate desired player identity determined whether strict reads were possible. The common driver owned historical and preview lookups, first-change reasons and simulated completion. Both produced the expected [13 decisions](../../experiments/m0/results/trace.csv) on both platforms. Planning had no worker interface.

[Release build measurements](../../experiments/m0/results/planning.csv) on the Apple M1, in microseconds for a sweep of 300 segments. Each cell gives p50 / p95.

| Operation | Explicit graph | Salsa |
|---|---:|---:|
| Construct, read both targets and drop | 8.46 / 8.54 | 119.00 / 133.13 |
| Read unchanged descriptors | 7.63 / 7.75 | 6.50 / 8.67 |
| Edit one shot, then read all | 7.58 / 7.71 | 39.88 / 41.96 |
| Change one landmark with equal effective geometry, then read all | 7.63 / 7.75 | 39.96 / 42.08 |

Across the complete 1–3,000 segment runs, [peak process RSS](../../experiments/m0/results/memory.csv) was 2.42 MiB for explicit and 4.91 MiB for Salsa. This includes the process itself and transient allocations. It does not isolate retained graph memory.

The [explicit probe](../../experiments/m0/src/explicit.rs) uses one reusable eight-node topology and a vector of input rows. It scans every row, using the graph to order and populate the two output descriptors. The [Salsa probe](../../experiments/m0/src/tracked.rs) creates tracked inputs for each segment and memoizes the resolved geometry and the two descriptor queries. That representation difference is part of the experiment. Neither probe runs numerical algorithms, hashes large data or implements a general runtime. The timing loops exclude the common history and explanation logic.

## Why prefer explicit inputs

- The application must inspect declared dependencies before allowing a worker to run. The explicit graph can furnish that representation directly. The Salsa prototype still needed application-level information for the desired versus actual player, provenance, historical lookup and explanations.
- Neither approach eliminated the shared bookkeeping. The candidate modules are similar in size, 64 and 67 formatted lines respectively, plus a shared 142-line driver. These are experimental source counts. A production adapter's maintenance cost remains unmeasured.
- The unchanged case favors Salsa at the median. The explicit scan is inexpensive enough here that faster repeat reads alone do not justify the additional query machinery. Both are small relative to observed host calculations. Neither proves an improvement to operator latency.

**Strongest alternative.** An application-local preview cache can remove repeated detector invocations without a new engine. Choose that narrower solution if the only adoption goal is fixing repeated event previews. TokeiFlow's case rests on shared validity and publication rules across stages. The two-stage adoption test still has to prove that.

**When to revisit.** Repeat the comparison if larger, deeper or dynamically selected graphs make repeated scans expensive, or if tracked queries can replace substantial lifecycle code while providing the same pre-execution explanations. The M0 result is specific to this workload.

## Boundary and limits

Both platform checks passed a numeric artifact handle to an unchanged Python callback, preserved typed errors and released the callback after the registration was dropped. A relocated macOS backend imported the pinned ball service and called the actual frame sampler. This supports a descriptor-sized interface. It leaves async cancellation, thread handoff, array retention, callback cycles, free-threaded Python and the complete desktop distribution unverified.

Use a standalone native consumer as a continuing constraint. The experiments install no package into pb-tokei. This recommendation does not authorize a migration, dependency change in the host, release or M1 implementation.
