# Temporal computation and reuse

[Documentation index](../README.md) · [RFC 0001](../history/rfcs/0001-tokeiflow.md) · [Acceptance cases A01–A05](../verification/strategy.md#acceptance-matrix)

**[Temporal planning guide](../guides/temporal.md).** The examples below are synthetic contracts shared by the Rust and Python suites. Real adapters start with exact compatible segments.

## Sampling policy

Use absolute presentation frame numbers and inclusive bounds. Count both endpoints exactly once, even if neither is on the regular sampling grid. A one-frame interval yields one sample. Repeated pictures keep their presentation indices.

- **Segment-relative.** Begin at the requested start, advance by the stride and add the end when needed. For distance d = end − start and stride s, the count is floor(d / s) + 1 plus one when d has a remainder.
- **Globally aligned.** Select in-range points from a fixed grid for that timeline and add both endpoints. Record the alignment origin and stride. The examples use origin 0. A grid point inside a short range still counts.

**Arithmetic.** Use checked unsigned 32-bit frame indices and wider arithmetic for counts and offsets. Reject reversed ranges, zero stride, unverified clip alignment and oversized requests before materializing samples. A clip offset locates data within a verified source. It does not establish source identity.

## Worked examples

Assume an independent synthetic detector previously processed 100, 104, 108, 112, 116 and 120. All other semantic inputs agree. Stride is four.

| Requested interval | Policy | Required samples | Logically missing |
|---|---|---|---|
| 100–111 | Relative | 100, 104, 108, 111 | 111 |
| 112–120 | Relative | 112, 116, 120 | None |
| 100–109 | Relative | 100, 104, 108, 109 | 109 |
| 110–120 | Relative | 110, 114, 118, 120 | 110, 114, 118 |
| 101–120 | Relative | 101, 105, 109, 113, 117, 120 | 101, 105, 109, 113, 117 |
| 101–120 | Global | 101, 104, 108, 112, 116, 120 | 101 |

The last two rows ask for different observations. Their reuse counts do not establish equivalent tracking quality. Preserve the existing policy until downstream comparisons justify a change.

## Evidence and assembly

A trusted, versioned profile defines whether a result depends on an independent frame, ordered window, segment, larger range, incoming state or global inputs. An untrusted request cannot declare an existing model independent. Reject unknown profiles. Incomplete context prevents reuse.

Compare video identity, absolute alignment, view, resolved model and preprocessing, method, payload schema and all relevant context. A temporal window can require ordered neighbors, padding, output position and background identity. Exact segment profiles require matching bounds, sampling policy and complete evidence from a single validated result. A stateful algorithm also needs the correct incoming state and global inputs.

For each required sample, distinguish a processed empty result from a missing one. Reject incompatible sources. Conflicting eligible evidence leaves the sample unresolved and defeats any exact shortcut. For a segment-dependent result reject the entire disputed result. Prefer the exact source among equivalent candidates, then a stable artifact ID. Record one source per reused sample.

Return disjoint reusable and missing sets whose union is the entire request. Include a stable reason for each miss. Actual work is a separate decision.

| Worker capability | 100–111 | 112–120 |
|---|---|---|
| Sparse inference plus verified assembly | Compute 111 | Assemble covered samples |
| Whole-segment inference plus verified assembly | Compute all four | Assemble covered samples |
| Whole-segment output only | Compute all four | Compute all three |
| No worker or assembler available | Blocked | Blocked |

The table assumes no complete exact artifact for either new interval. A validated exact result can be read without a worker. A blocked plan requests no work. A full rerun produces a fresh whole result even when some old observations were compatible.

For a model whose background depends on the original segment, neither half inherits coverage simply because frames overlap. Verify model behavior across clip offsets, batch sizes, boundaries, preprocessing and downstream classification before relaxing this rule. Recheck source availability and worker capability before dispatch. If either changed, replan and renew any affected approval.

## Trial decision

Compare whole-segment caching and the candidate optimizer on the same edits. Count eligible observations, actual submitted samples, decode and transfer costs, downstream differences and the frequency of eligible edits. Preserve exact execution when evidence is insufficient. The [measurement protocol](../verification/strategy.md#measurement-protocol) describes the provisional budgets.
