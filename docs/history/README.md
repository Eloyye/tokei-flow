# Historical Design & Milestone Records

[Documentation Index](../README.md) · [Roadmap](../roadmap.md)

This directory archives the original design proposal, product interview decisions, architecture decision record, and point-in-time verification reports produced while building TokeiFlow across milestones M0–M8.

For up-to-date usage and architecture documentation for `v0.1.0`, see the [Documentation Index](../README.md).

## Design & Architecture Records

| Document | Description |
|---|---|
| [RFC 0001 · Incremental computation for interactive video analysis](rfcs/0001-tokeiflow.md) | Original pre-implementation design specification (revision 0.2) |
| [Decision Register (Q1–Q84)](decisions.md) | Complete record of the 84 product and engineering design decisions |
| [ADR 0001 · M0 engine and binding recommendation](decisions/0001-m0-engine.md) | Accepted decision selecting an explicit `petgraph` DAG, exact numerical identity, and PyO3/maturin bindings |

## Milestone Verification Reports

| Document | Description |
|---|---|
| [M0 Investigation Brief](milestones/M0-validation.md) | Scope and measurement protocol for the baseline feasibility study |
| [M0 Findings](milestones/M0-findings.md) | Baseline workload analysis, explicit vs. Salsa probe results, and Python boundary findings |
| [M1 Findings](milestones/M1-findings.md) | Core engine verification, Kani proofs, mutation testing, coverage, and benchmarks |
| [M3 Findings](milestones/M3-findings.md) | Interactive coordinator MVP verification, concurrency/Kani proofs, benchmarks, and two-stage trial results |

Raw M0 probe code, traces, and recorded measurements are preserved in [`experiments/m0/`](../../experiments/m0/README.md). Verification evidence for M4–M8 lives in the verification sections of their respective [User Guides](../README.md#user-guides).
