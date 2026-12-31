# Temporal Planning & Assembly

[Documentation index](../README.md) · [Contract and worked examples](../architecture/temporal-computation.md) · [Rust API](../../crates/tokeiflow/src/temporal/mod.rs) · [Shared fixture](../../fixtures/temporal-v1.json) · [Acceptance matrix](../verification/strategy.md#acceptance-matrix)

Use a `TemporalIndex` inside a host adapter when a single graph computation manages many observations. It indexes validated manifests in memory. The host owns the media, model, payloads, worker calls and publication. Existing graph evaluation, durable storage and sampling defaults are unchanged.

## Replay an edit

Run this from the repository root after installing the wheel. The synthetic detector has already processed six frames. The new endpoint requires one inference.

```python
import json
from pathlib import Path
from tokeiflow import TemporalIndex

fixture = json.loads(Path("fixtures/temporal-v1.json").read_text())
original = fixture["original"]
index = TemporalIndex(original["profile"], "Independent")
prior = [{"frame": f, "observation": "Empty"} for f in fixture["prior"]]
index.insert("ab" * 32, original, prior)

edit = dict(original, sampling=dict(original["sampling"], end=111))
plan = index.plan(edit, "Sparse")
assert plan.inspect()["work"] == [111]
index.recheck(plan, "Sparse")
fresh = [{"frame": 111, "observation": "Empty"}]
result = index.assemble(plan, "Sparse", fresh)
assert [s["frame"] for s in result] == [100, 104, 108, 111]
```

In Rust use `tokeiflow::temporal::{TemporalIndex, Dependency, Worker}` and typed `Request` and `Sample` values. Read `plan.decision()` for the same fields as Python's `plan.inspect()`. See the [executable trial](../../crates/tokeiflow/examples/temporal_trial.rs). No optional Rust features are needed. Enable `serde` for metadata interchange.

## Establish a reuse contract

Register one trusted profile per index in application code. Bind the positive contract version, model weights, preprocessing, method and schema to resolved, immutable identities. A changed or unknown profile is rejected. Never take the dependency choice from the incoming request. Verify the timeline, clip mapping, model metadata, context, observations and artifact integrity before indexing. The planner cannot authenticate a host assertion.

| Dependency | Required context in Python | Reuse boundary |
|---|---|---|
| `Segment` (default) | `{"Segment": {"background": "bg-v1"}}` | Complete original with the same context, inclusive bounds, stride and origin |
| `Stateful` | `{"Stateful": {"incoming": "s1", "globals": "g1"}}` | Exact segment including incoming state and all global inputs |
| `Independent` | `"Independent"` | Absolute frame |
| `Window` | `{"Window": [{"frames": [99, 100, 101], "position": 1, "padding": "none", "background": "bg-v1"}]}` | One ordered window per required output in grid order, including repeats, padding and zero-based output position |
| `Range` | `{"Range": {"start": 0, "end": 500, "inputs": "r1"}}` | Frames within the same enclosing range with the same inputs |
| `Global` | `{"Global": {"inputs": "g1"}}` | Frames with identical global inputs |

Include all additional semantic inputs in the corresponding context identity. Use exact segments if the adapter cannot establish frame equivalence. Every lookup checks workspace, immutable video, absolute alignment and view. A verified clip offset gives the absolute presentation frame at clip-local index zero. Another offset can locate the same observation. Preserve presentation indices even when pictures repeat.

Sampling uses inclusive unsigned 32-bit bounds. Omit `origin` or use `None` for a grid starting at the segment start. Use an absolute origin for a fixed grid extending in both directions. `Sampling::count` checks the 65,536-sample cap before materialization. Windows contain at most 256 frames. Identifiers are nonblank, control-free and at most 256 UTF-8 bytes. The Python binding limits each encoded metadata input to 16 MiB. Use trusted, bounded adapter inputs and remove unavailable artifacts to bound index growth.

## Execute a plan

1. Insert only validated, available manifests. Use an immutable `ArtifactId` for the manifest. Each observation is `Empty` or `{"Value": "<content digest>"}`. Both artifact and payload digests use 64 hexadecimal digits in Python. A missing frame has no entry. An indivisible result must be complete. Reject duplicate IDs, duplicate samples and off-grid samples.
2. Inspect `required`, `reused` and `missing`. Each reused sample names one source. Equivalent candidates prefer a complete exact original and then the smallest artifact ID. Conflicting eligible observations defeat the exact shortcut and leave a gap. Segment and stateful profiles discard the entire disputed result.
3. Follow `action` and submit only `work`. A complete exact original can be read without a worker. `Sparse` supports subset inference, whole execution and assembly. `WholeWithAssembly` can assemble fully covered requests and reruns the entire interval for a gap. `Whole` reruns any request without a complete exact original. `AssemblyOnly` can combine fully covered requests. `Unavailable` blocks everything except an exact read.
4. Hold source leases or refresh availability with `remove`, then call `recheck` with current capabilities immediately before dispatch. On change, replan and renew any affected approval. A blocked plan submits nothing. No call here grants spending or publication authority.
5. Validate fresh outputs against the actual request and worker attempt. `assemble` rechecks the proposal and requires exactly the submitted set. It returns ordered observation references. A whole rerun uses only fresh results. Verify the referenced bytes and apply normal generation and publication checks before making the result current.

## Verification and adoption

The [Rust tests](../../crates/tokeiflow/tests/temporal.rs) and [installed Python tests](../../python/tests/test_temporal.py) replay the six worked edits. Rust also compares generated requests to an independent frame scan, varies evidence and conflicts, and checks ordered windows, edited contexts, worker modes, malformed inputs and source removal.

```sh
cargo test --locked --all-features --test temporal
python python/check_wheel.py
cargo kani --lib -p tokeiflow --harness temporal_
cargo run --locked --release --example temporal_trial
cargo bench --locked --bench temporal_benchmarks
```

Kani 0.69.0 with CBMC 6.11.0 verified three harnesses. `temporal_count_is_bounded` checks the production grid over arbitrary 32-bit inputs and optional origins. Successful counts are positive, bounded and singleton exactly for equal endpoints. `temporal_iteration_terminates` checks the production iterator for spans of zero through five, strides one through four and arbitrary legal starts and origins, with unwind eight. `temporal_coverage_partition` checks all 256 availability masks for eight frames, with unwind nine. The proofs cover arithmetic, ordered enumeration and partitioning given resolved observations. The index, source compatibility, conflict handling and actual assembly are exercised by behavioral tests.

### Synthetic trial

The release example replays eight edits on each of 20 consecutive segment pairs. Each starts with both complete originals at stride four. The edits cover an exact repeat, two halves, relative and global start shifts, a shorter tail, a merge and a source change. Both policies use the same synthetic detector. An independent scan determines the clean samples. The downstream classifier tests whether at least 80% of observations contain a detection.

| Measure | Exact cache | Sparse worker |
|---|---:|---:|
| Submitted samples on 120 eligible edits | 43,300 | 7,260 |
| Submitted samples on all 160 edits | 50,520 | 14,480 |
| Simulated worker starts | 140 | 100 |
| Estimated batches of up to 32 per edit | 1,660 | 540 |
| Estimated bytes decoded and transferred to workers | 620,789,760 | 177,930,240 |

An edit is eligible when it lacks an exact original and has at least one compatible observation. In this workload 75% qualified. Eligible submissions fell 83.2%. Both paths matched all clean outputs and classifications under their respective sampling policies. The byte estimate assumes independent decoding of 64 × 64 RGB images and one transfer per submission. Real codecs, seek costs, device time and fees were outside this trial.

### Planning benchmark

The release benchmark uses 300 consecutive 1,440-frame originals at stride four and 9,700 other entries. Each distractor has eight observations. The two distributions use unrelated videos and overlapping intervals on the same timeline. Gap queries shorten the tail by one frame. Conflict runs replace 300 distractors with one disputing witness per original. Each row uses ten warm-up sweeps followed by 100 timed sweeps of 300 queries. Planning reads only in-memory metadata, starts zero workers and reads zero media bytes.

| Distractors | Query | Query p50 / p95 (ms) | Sweep p50 / p95 (ms) |
|---|---|---:|---:|
| Other videos | Hit | 0.092 / 1.034 | 94 / 165 |
| Other videos | Gap | 0.094 / 1.005 | 92 / 191 |
| Other videos | Conflict | 0.079 / 0.848 | 82 / 169 |
| Overlapping | Hit | 0.138 / 1.668 | 151 / 255 |
| Overlapping | Gap | 0.133 / 1.508 | 117 / 292 |
| Overlapping | Conflict | 0.151 / 1.717 | 172 / 358 |

The M5 implementation based on `cfb38a1` ran on Linux x86-64, Intel Xeon Platinum 8573C, two CPUs of quota, 8 GiB RAM, Rust 1.101.0, release defaults. Initialization took 186–462 ms across the four builds of the index. Peak process RSS was 84,916 KiB (83 MiB), measured with Linux `getrusage` on the standalone executable. Other build tasks shared this machine. These observations meet the provisional 20 ms query, 2 s sweep and 256 MiB budgets in this synthetic workload.

**Decision.** Keep partial inference opt-in and retain exact reuse for real algorithms. Before enabling any real profile, verify the source contract, compare outputs across offsets, batches, boundaries, padding and preprocessing, and check downstream decisions and actual decode, transfer and worker costs on representative edits. No production algorithm or paid worker was exercised.
