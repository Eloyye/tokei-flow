# Product vision

[Documentation index](../README.md) · [RFC 0001](rfcs/0001-tokeiflow.md)

## One edit, two different consequences

An annotator corrects a recorded bounce. The fitted flight should follow the new bounce. Automatic event detection uses the observed ball path and other evidence independent of that manual correction. Running both stages again wastes work. Keeping both old answers risks showing the wrong flight.

Now a player correction starts a slow tracking calculation. The annotator wants to keep editing. An analyst exporting results needs to know that every input is current. Both users may be looking at the same rally.

TokeiFlow gives the application a common way to make those decisions. The algorithm author declares what affects a result. The application decides which results it needs and when previews are acceptable. The library tracks validity, coordinates work and explains what happened.

## Who benefits

| Person | What should get easier | Evidence to look for |
|---|---|---|
| Algorithm developer | Add a calculation without reimplementing locks, invalidation, retry logic and preview caching | A second stage needs only its inputs, algorithm, validation and policies |
| Operator | Keep editing while expensive work runs | Time to usable feedback, smooth interaction and no late result replacing a newer edit |
| Analyst | Distinguish verified outputs from previews | A strict read identifies the actual inputs or explains what is missing |
| Maintainer | Explain an unexpected rerun or stale display | Trace the decision to a changed input, incompatible result or execution limitation |

## Why a separate library

The initial consumer already solves pieces of the problem well. Its flight and event stages make different choices about repeated preview requests. The [baseline evidence](milestones/M0-validation.md#starting-evidence) gives us a small, reproducible case for testing a shared solution. The larger maintenance benefit remains a hypothesis.

The product should support arbitrary computations in video workflows, including geometry, statistics and match-wide solvers. Frame reuse is a specialization. Pickleball rules, annotation history and the meaning of individual model outputs stay with the application.

## How to judge the investment

1. Can a developer add a second stage with substantially less custom lifecycle logic?
2. Can an independent clean evaluation verify every current answer in the acceptance corpus?
3. Does the operator see useful feedback while work is pending, and can the application explain the result?
4. Can the Rust core run independently and give Python consumers the same behavior?
5. Where reuse is safe, does it reduce actual work, latency or cost?

The project can succeed with zero GPU savings. A faster planner alone would be weak evidence of success if the application became harder to maintain. Rust was chosen for performance potential, strong correctness guarantees and long-term engineering quality. Those goals still require measurement.

The first adoption decision comes after the [two-stage MVP](roadmap.md#m3-interactive-mvp). Broader storage, video optimization and remote execution work depend on what that trial shows.
