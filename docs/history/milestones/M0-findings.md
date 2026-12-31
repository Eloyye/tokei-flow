# M0 review · Is the manager worth building?

29 December 2026 · [Historical records](../README.md) · [Brief](M0-validation.md) · [Reproduce the investigation](../../../experiments/m0/README.md) · [Architecture decision](../decisions/0001-m0-engine.md)

> [!NOTE]
> **Historical record.** Written at the close of M0 before M1 began. The recommendation below was accepted in [ADR 0001](../decisions/0001-m0-engine.md), and all milestones M0–M8 are now implemented in `v0.1.0`.

**I recommend narrowing the next step to validity and explanation.** A small change inside pb-tokei can remove much of the repeated event work in this experiment. That is the alternative any shared manager needs to beat. The stronger reason to pursue a library is the difficulty of consistently deciding *which version of a result the user is seeing*, especially across edits, unfinished work and disk reloads.

M1 has not begun. The measurements below describe the pinned application and disposable M0 probes. No host application code was changed.

## 1. Follow a player edit

Suppose an annotator corrects a player position and keeps looking at the same rally. The application can continue returning a preview while it resolves the new tracking.

| Step | What pb-tokei does at the reference revision |
|---|---|
| Request | [Flight UI](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/web/src/workspace/useBallFlights.ts#L124) asks for the current segment. [Event UI](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/web/src/workspace/useBallTracking.ts#L306) asks for tracked main-view segments and schedules another read 1.5 seconds after a pending response. |
| Player inputs | [The solver](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/src/pb_tokei/annotate/layer2.py#L151) can return the last tracking or no tracking while it computes. [The routes](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/src/pb_tokei/annotate/app.py#L2741) pass the player lookup, key and status to the ball service. |
| Evidence | Both use the solved ball path. [Event identity](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/src/pb_tokei/ball_tracking.py#L1881) includes repeated frames. [Flight identity](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/src/pb_tokei/ball_tracking.py#L1975) includes recorded shots. These domain differences should remain explicit. |
| Preview | [Flights](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/src/pb_tokei/annotate/ball.py#L506) serialize fits and keep a bounded provisional result tied to the player object actually used. [Events](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/src/pb_tokei/annotate/ball.py#L424) call the local detector again for each solved segment while final caching is unsafe. |
| Final result | Both paths check whether final caching is allowed. A stable answer can be retained in memory and on disk. |

**Observed in the [gated HTTP replay](../../../experiments/m0/results/gate.json).** Two pending reads of each endpoint returned equal responses within each pair. They caused one flight fit and two local event detections. Neither wrote a final flight or event file. After releasing the player solve, the host produced one new fit and one final event detection, wrote one file per stage and reused both on another read. One release-to-verified-pair observation was 556 ms. This includes the test's reads and checks and is not a latency distribution.

[All 14 selected host tests passed](../../../experiments/m0/results/host-tests.txt). Existing safeguards include concurrent flight sharing, undo, model switching, preserving raw detections after calibration edits, rejecting older solves and explicit retry. Preserve those behaviors during any integration.

## 2. Test the smallest fix first

The local alternative adds a bounded, in-memory event lookup keyed by the host event evidence and the actual player object's identity. It runs after the solved ball is obtained. Replacing the player object caused a fresh detection for every segment. Changing one segment's repeat evidence caused one new detection when the cache held the working set. The changed answer matched fresh detection. Nothing was added to the host checkout.

The [service probe](../../../experiments/m0/host.py) runs real local event logic on seeded, synthetic 200-frame segments. It primes the disk representation before each timed comparison so that both paths see identical ball data. Each row uses one fresh-service call, 10 warm-ups and 100 measured identical pending requests. Time covers one whole service request. Requests run serially without the UI polling delay.

| Segments | Preview slots | Detector calls across 100 reads | Median | p95 |
|---:|---:|---:|---:|---:|
| 1 | Existing path | 100 | 8.46 ms | 8.65 ms |
| 1 | 16 | 0 | 0.073 ms | 0.087 ms |
| 8 | Existing path | 800 | 70.80 ms | 94.66 ms |
| 8 | 16 | 0 | 0.61 ms | 0.76 ms |
| 24 | Existing path | 2,400 | 230.23 ms | 241.99 ms |
| 24 | 16 | 2,400 | 239.41 ms | 304.25 ms |
| 24 | 32 | 0 | 17.92 ms | 19.08 ms |

[Raw observations](../../../experiments/m0/results/service.jsonl) · [Reproduction protocol](../../../experiments/m0/README.md#reference-host)

**Why the 16-slot result matters.** The host scans segments in order. After reading 24, a 16-entry cache holds segments 9–24. The next scan evicts 9–16 while reading 1–8 and continues evicting each entry before use. Simply copying the flight cache policy would miss every time on this fixture. A 32-entry cache demonstrates the effect of fitting the working set. It is not a sizing recommendation for production.

**Why 18 ms remains.** The lookup occurs after ball retrieval. All three 24-segment runs passed 10,301,000 compressed bytes through the ball decoder over 100 reads. This counts payloads decoded, independent of the operating system's file cache. An earlier lookup could avoid loading payloads if trusted input identities are available. Validate that condition before moving it.

For comparison, the existing one-segment flight path took 273 ms on its first fit and a median 0.186 ms on warm reads. Moving a recorded bounce from frame 86 to 89 and back needed two additional fits for the two distinct recorded inputs. Undo reused the earlier answer. The host already has useful behavior to preserve.

## 3. Resolve the surprising equality failure

The initial benchmark failed an equality assertion with 24 segments. Reducing the case isolated a boundary at the [16-entry solved-ball cache](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/src/pb_tokei/annotate/ball.py#L286).

| Segments | First and immediate repeat identical? | Event records with changed coordinates after a new service read from disk |
|---:|---|---:|
| 1 | Yes | 3 of 5 |
| 16 | Yes | 48 of 80 |
| 17 | No | 51 of 85 |

The [ball serializer](https://github.com/Eloyye/pb-tokei/blob/9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00/src/pb_tokei/ball_tracking.py#L1497) writes single-precision coordinates. Every observed changed field was court X or Y and exactly matched the fresh value rounded to float32. Maximum absolute difference was about 0.000000584 court units. Event count, frames, classifications and other fields stayed the same in this fixture. Repeated copies of one rally amplify the same example. This is evidence of a representation difference, with no demonstrated error in player statistics.

**Design consequence.** A matching computation key alone does not establish byte-identical downstream inputs. Keep exact evidence identities separate until the adapter defines which representation is canonical. An alternative experiment would normalize both the fresh and restored path to the stored representation, then re-evaluate threshold-sensitive examples. That experiment would change numerical inputs and needs its own parity evidence. No blanket numerical tolerance is justified.

## 4. Compare Rust designs

Both implementations reproduced all 13 scripted steps in [the shared trace](../../../experiments/m0/results/trace.csv). The trace exercises shot changes, undo, repeated-frame changes, equivalent geometry, pending tracking and model restoration. The macOS and emulated Linux outputs matched exactly.

At 300 segments, an unchanged sweep took a median 7.63 µs with the explicit graph and 6.50 µs with Salsa. After one shot edit, the medians were 7.58 and 39.88 µs. Both candidates still used the same external code for preview history, explanations and publication choices. The numbers measure synthetic dependency descriptors, excluding execution and storage. They cannot predict a full runtime's latency.

**Prefer the explicit graph for the first trial.** Declared inputs have to be available for inspection before dispatch. Salsa did not eliminate enough shared decision logic in this probe to justify choosing it yet. [ADR 0001](../decisions/0001-m0-engine.md) includes the strongest alternative, memory measurements and conditions for reconsideration.

## 5. Check whether the native boundary is feasible

| Environment | Result | Limit |
|---|---|---|
| [macOS arm64](../../../experiments/m0/results/macos-binding.json), CPython 3.15.2 | Isolated wheel installation passed. Python callback, typed failures and owner release verified. | Numeric handles and synchronous calls only |
| [Linux x86-64](../../../experiments/m0/results/linux-binding.json), CPython 3.15.3 | Wheel installed in a clean environment. Same callback checks and Rust trace passed. | Docker AMD64 emulation on Apple silicon. No native Linux performance claim. |
| [Relocated macOS backend](../../../experiments/m0/results/macos-bundle.json) | Standalone Python loaded the pinned ball service and called the host sampler through the binding. Frames 100–111 and 100–120 returned four and six samples. | Disposable app bundle using the backend executable. Full Electron UI, signed DMG and notarization untested. |

Both interpreters used the conventional GIL-enabled build. The binding prototype used PyO3 0.30.1 and maturin 1.17.3. The Rust-only probe used rustc 1.95.0, petgraph 0.8.3 and Salsa 0.29.0. Host measurements used the 9bffe4e source and its locked dependencies, CPython 3.15.2, macOS 27.2.1, Apple M1 and 8 GB memory. One machine and one fixture family provide directional evidence only.

## 6. What is still a hypothesis?

- **Real workload frequency.** The fixture holds tracking pending for repeated requests. A session in which tracking finishes before the next poll may save nothing. No real editing-session trace, private footage or live inference was used. Capture the number of repeated pending requests per edit, their segment counts and time to first useful feedback before claiming a user-visible benefit.
- **Maintenance savings.** A local event fix is small. It adds one provisional catalog and a player check while leaving separate locks, publication and retry logic. A reusable manager must let the second stage declare its actual inputs, algorithm and validation without implementing a second lifecycle. Measure adapter code and ownership when those adapters exist. No production migration was performed.
- **Scheduling and partial reuse.** [Standalone examples](../../../experiments/m0/results/scenarios.json) cover out-of-order A → B → A, cancellation, subscriber sharing, failure and retry. These are scripted expectations. They do not establish runtime race safety. In the resize example, global sampling needed one new sample versus five for segment-relative sampling. An exact-only worker would still process six. No production quality, GPU or financial claim follows.

## Review decision

**Proceed narrowly if the goal remains shared correctness and maintainability.** The first engineering exercise would establish exact input identity, change pruning, independent clean evaluation and decision explanations in memory. Keep the float32 counterexample as a regression fixture. Defer storage, temporal reuse and cloud work. If the immediate goal is simply faster event polling, the local alternative deserves priority.

Before M1, settle whether the adapter should preserve distinct numerical representations or investigate canonicalizing both. The recommendation is to preserve distinct validated evidence by default. Treat the architecture decision as proposed until reviewed.
