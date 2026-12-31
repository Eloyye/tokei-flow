# M0 investigation brief

[Historical records](../README.md) · [Roadmap](../../roadmap.md) · [RFC 0001](../rfcs/0001-tokeiflow.md) · [Verification strategy](../../verification/strategy.md)

**Historical record.** Read the [findings](M0-findings.md), [accepted architecture decision](../decisions/0001-m0-engine.md) and [reproduction notes](../../../experiments/m0/README.md). This brief preserves the original M0 scope.

**Decision to make.** Is a reusable manager justified by the behavior and maintenance cost of two real stages? If so, which Rust engine and Python boundary should M1 use?

M0 produces evidence, a comparison and a recommendation. These are planned investigations. The interview supplied some initial observations, not a workload baseline.

## Starting evidence

Pin comparisons to [pb-tokei 9bffe4e](https://github.com/Eloyye/pb-tokei/tree/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00). Record any later revision as a separate run. References below describe that baseline.

| Interview observation | What remains unknown |
|---|---|
| [Two concurrent flight reads](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/tests/test_ball_flight.py#L646) shared one fit. A shot edit caused a second fit. Undo and reopen recovered the original result. | How often typical use benefits from these paths |
| [Repeated flight previews](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/tests/test_ball_flight.py#L713) shared a calculation while player tracking was pending. The provisional result stayed out of the final disk cache. | Latency and memory pressure during long edits |
| An in-memory extension of the [pending events test](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/tests/test_ball_events.py#L1529) returned two identical pending responses and counted **two local event detector calls** with the same ball and player objects and equal repeated-frame sets. | Time saved by reuse, frequency in real sessions and whether a small host change suffices |
| A [scripted detector](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/tests/test_player_tracking.py#L783) retained raw observations after anchor and calibration edits. A method change triggered detection again. | Equivalence across real model configurations |
| [Splitting a segment](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/tests/test_player_tracking.py#L1081) left both halves pending. Undo restored original tracking without more detector calls. | The test did not process the two halves. It cannot quantify redundant inference. |

The [events UI](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/web/src/workspace/useBallTracking.ts#L306) schedules another request after a pending response. The [service](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/src/pb_tokei/annotate/ball.py#L394) handles provisional events and flights differently. The extra event probe was temporary. Recreate it as a repeatable scenario before using it as a benchmark. No paid inference or real-world cost measurement was part of these observations.

## Work package 1 · Inventory and capture

Map the path from a user edit through request selection, computation keys, worker admission, caches and publication for flights and events. Identify where the same decision appears in both paths. Distinguish necessary algorithm code from locks, retry coordination, lookup, invalidation, status translation and result publication.

Create small deterministic fixtures using synthetic descriptors and scripted workers. Keep the standalone corpus independent of host imports. Where authorized traces exist, sanitize them before replay. Omit paths, player identities, raw coordinates, footage, secrets and payloads. Use stable opaque IDs within a trace.

**Proposed trace fields**

| Group | Values |
|---|---|
| Run | Fixture ID, seed, host revision, platform, versions, backend mode and warm or cold cache |
| Event | Sequence, relative elapsed time, action, target, generation, consumer and attempt |
| Inputs | Stage and version, requested and actual dependency IDs, scope, requested policy and available capabilities |
| Decision | Hit, miss, deferred or blocked, reasons, work actually started, current or provisional result ID |
| Outcome | Status, time to feedback, wait and execution duration, bytes read, peak memory and cancelled or superseded work |

Record application requests and worker starts separately. One request can use several results. Many requests can legitimately share a single attempt.

## Work package 2 · Replay the edits

| Fixture | Procedure | Observe |
|---|---|---|
| Pending previews | Hold player completion behind a controllable barrier. Request each stage twice with stable inputs. Release the barrier and ask for the final result. | Detector and fit calls, response identity, time to preview and final publication |
| Shot correction | Change one recorded bounce, then restore it. Separately alter repeated-frame evidence. | Flight and event paths diverge for the right reasons. Record reuse after undo. |
| Rapid calibration | Send a known series of edits. Include two revisions producing identical resolved geometry. | Starts, superseded work, pruning, time to useful feedback and time to current |
| Out-of-order completion | Request A, B and A again. Finish B after the last edit. Repeat with explicit cancellation. | Generation and actual input of every visible result |
| Split, resize and merge | Compare exact segments with both sampling policies on synthetic data. Simulate whole-segment and sparse-capable workers. | Required, reusable, missing and actually requested samples separately |
| Model switch and reopen | Change the resolved model, restore it, then reopen with and without retained artifacts. | Wrong-model reuse, restart behavior and cold versus warm latency |
| Multiple subscribers | Attach concurrent consumers, drop one, then all. Include a failing attempt and an explicit retry. | Attempts per compatible request group, late publication and accidental retry loops |

Use an independent clean evaluation for deterministic final outputs. Compare previews against the inputs they actually used. Classify differences as missing dependency, conservative miss, host defect, inconsistent fixture or changed semantics. Keep unresolved cases visible.

## Work package 3 · Measure the alternatives

Measure the original host and a narrow alternative that shares only the provisional lookup rule before attributing benefits to a new runtime. Estimate or prototype the local fix with fixtures. Label estimates. Record new dependencies, adapter lines, retained stage-specific state and the steps needed to register the second stage.

Separate planner time from storage, execution, binding overhead and end-to-end feedback. Compare identical traces on the same machine. Record machine, build, seed, sampling method, warm-up count and repetitions. Report medians and tail latency alongside raw counts. Use the [measurement protocol](../../verification/strategy.md#measurement-protocol) for stable microbenchmarks. Never infer GPU charges from logical sample counts.

### Engine comparison

Use two small Rust prototypes on exactly the same fixtures. Keep actual algorithms outside the planning call.

- **Explicit graph.** Use an existing graph primitive for ordering. Supply named dependency comparisons, result identities, pruning and reasons.
- **Salsa candidate.** Test whether tracked queries represent the same invalidation and pruning decisions using small descriptors. Count any parallel bookkeeping needed for inspection and pre-execution explanations.

| Test | Evidence to record for each candidate |
|---|---|
| Plan before running a worker | Required inputs, known hits, deferred outputs and proof of zero execution side effects |
| Edit and undo | Final answers, first changed inputs, stopped branches and ability to reuse historical results |
| Unknown or provisional input | Correct strict status and binding of the actual preview evidence |
| Integration work | Extra state, duplicated graph representation, adapter size, debugging steps and new dependencies |
| Resource use | Cold and warm planning time, retained memory and behavior as the graph grows |

Reject a candidate that cannot meet required semantics. Among qualifying designs, prefer the one that eliminates more lifecycle code while keeping explanations and packaging tractable. Use the explicit graph as the fallback if the incremental engine requires a duplicate graph with no compensating simplification. Record the evidence and dissent in an architecture decision record. Keep the selection open until the comparison is complete.

## Work package 4 · Python feasibility

The pinned [host package](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/pyproject.toml#L8) requires Python 3.15 or newer. Check its [desktop packaging path](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/desktop/scripts/package-dmg.mjs#L322). Candidate binding and build tools remain open.

Demonstrate a Rust-only consumer and an isolated Python installation on macOS arm64 and Linux x86-64. Register an unchanged function, pass a lightweight reference, return a typed failure and release the owning handle safely. Verify a packaged macOS launch separately. Document interpreter variants and native dependencies actually tested. An untested platform remains outstanding.

## Review packet

- Baseline report with fixture provenance, native and host timing, counts and limitations.
- Replayable synthetic corpus with expected decisions and minimal failure cases.
- Comparison of the status quo, targeted host fix and two engine prototypes.
- Binding feasibility matrix and a recorded M1 architecture recommendation.
- Explicit decision to proceed, narrow the scope or stop, with reasons.

No host migration, public release, live cloud work, local model inference or training is part of M0. A missing host measurement stays open. A synthetic result cannot establish operator impact.
