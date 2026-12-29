# TokeiFlow

TokeiFlow is a proposed Rust library with a first-class Python interface for interactive video analysis. When an operator edits a match, the library determines what still holds, coordinates the work needed for the current view and explains why each result can be used.

**M0 review · RFC 0001 revision 0.2 · 29 December 2026**

[Read the M0 findings](docs/milestones/M0-findings.md) or [start with the revised RFC](docs/rfcs/0001-tokeiflow.md). The experiments are isolated from the proposed library. M1 has not begun.

| To understand… | Read |
|---|---|
| The problem, intended users and evidence for building a library | [Product vision](docs/vision.md) |
| The computation model and its guarantees | [RFC 0001](docs/rfcs/0001-tokeiflow.md) |
| The choices behind the design, including the Q72 correction | [Decision register](docs/decisions.md) |
| What ships in the first usable MVP and what waits | [Roadmap](docs/roadmap.md) |
| How to measure the existing application and compare engines | [M0 investigation brief](docs/milestones/M0-validation.md) |
| What the M0 comparison showed and how to reproduce it | [Findings](docs/milestones/M0-findings.md) · [ADR 0001](docs/decisions/0001-m0-engine.md) · [Probes](experiments/m0/README.md) |
| Which failures block a release and how coverage informs review | [Verification strategy](docs/verification/strategy.md) |
| How frame sampling and worker capabilities interact | [Temporal reuse examples](docs/architecture/temporal-computation.md) |
| The difference between a target, key, attempt and artifact | [Glossary](docs/terminology.md) |

The first reference consumer is [pb-tokei](https://github.com/Eloyye/pb-tokei/tree/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00). TokeiFlow must build and run its own tests without that application, private footage, credentials or a GPU.
