# Developer Tooling: Snapshots, Profiling & Graph Viewer

[Documentation index](../README.md) · [Roadmap](../roadmap.md) · [Snapshots](../../crates/tokeiflow/src/snapshot.rs) · [Profiling](../../crates/tokeiflow/src/profile.rs) · [Command line](../../crates/tokeiflow-inspect/src/lib.rs) · [Shared fixture](../../fixtures/tooling-v1.json) · [Acceptance matrix](../verification/strategy.md#acceptance-matrix)

TokeiFlow includes offline developer tools for answering three everyday diagnostic questions:

| Question | Tool |
|---|---|
| Why did this result change between two runs, releases or machines? | Named snapshots and `tokeiflow compare` |
| What feeds this node, and what depends on it? | `tokeiflow inspect --html` |
| Which computation is slow, and is reuse working? | Profiling and `tokeiflow profile` |

All of it is opt-in and local. Nothing is sent anywhere, and no tool changes what the engine runs or reuses. See [Deferred items](#deferred) for capabilities intentionally held for post-0.1 releases.

## Example

The [example](../../python/examples/diagnose_change.py) runs one pipeline with two versions of a smoothing algorithm.

```sh
python python/examples/diagnose_change.py --out report
tokeiflow compare report/before.json report/after.json
tokeiflow profile report/profile.json
tokeiflow inspect report/after.json --html --profile report/profile.json > graph.html
```

```text
"release 1" -> "release 2"
Changed: 2  Unchanged: 3
"path"  result changed
    definition smooth@1.0.0 -> smooth@2.0.0
"reach"  same result
    input "path" changed, from "path"
```

The new smoothing version changed the path. `reach` ran again on the new path and gave the same answer, so everything after it is unchanged.

The same calls exist on `Engine` and `Coordinator`:

```python
engine.start_profiling()
engine.evaluate("valid")
before = engine.export_snapshot("before edit")
engine.set_input("court_width", 3)
engine.evaluate("valid")
after = engine.export_snapshot("after edit")

tf.compare_snapshots(before, after)["nodes"]  # one entry per node
engine.profile()                              # a dict, or None when profiling is off
```

In Rust, use `capture_snapshot`, `ProvenanceSnapshot::compare`, `start_profiling`, `profile` and `stop_profiling`. `tokeiflow_inspect` has `export_snapshot`, `export_profile`, `compare` and `view`.

## Snapshots

### What a snapshot preserves

| Kept | Left out |
|---|---|
| Graph structure, algorithm kinds and versions, scopes, parameter names | Input, parameter and result values |
| An identity (a hash) for each available input and each parameter | Error messages and the reason an input is unavailable |
| For each current result: its computation key, artifact identity and equivalence digest | Results that no longer answer the inputs. They are marked `Stale` without identities |
| Whether each computation was `Current`, `Stale` or `Missing` | Previews, transient edits, running attempts, cached history and settings such as pools |

**A snapshot preserves provenance only.** It can show that two results differ and why. It cannot restore a result, and it is not enough to replay one. A replay would also need the input values, the algorithm code and the environment it ran in. TokeiFlow never records the last two.

A result is `Current` exactly when `inspect_provenance` would return it for the recorded inputs. Capturing starts no work.

### Reading a comparison

| Outcome | Meaning |
|---|---|
| `Unchanged` | Same input, or the same work with the same result |
| `InputChanged` | The application supplied another value or state |
| `SameResult` | The work differed and the results are equivalent, so the change stops here |
| `ResultChanged` | The work differed and so does the result |
| `Disputed` | The same work gave different results. The algorithm is not deterministic, reads something it does not declare, or returns a detail that an upstream equivalence contract ignores |
| `Unresolved` | At least one snapshot has no current result to compare |
| `Added`, `Removed`, `Replaced` | The graphs differ. `Replaced` means an input became a computation or the reverse |

Each node lists its **direct** causes: workspace, definition, scope, a parameter, or an input port. Follow input causes upstream to reach the original edit. A definition cause with two equal versions means an algorithm changed without a version bump. TokeiFlow sees this only when the ports, schemas, equality contract or external profile changed. It cannot see a changed function body, so developers still own the version.

The snapshots can come from different processes, machines or languages. Names are labels and do not have to be unique. The host stores the files.

## Profiling

Profiling counts the work of each computation from `start_profiling` onward. Starting again clears the counts.

| Field | Meaning |
|---|---|
| `completed`, `failed`, `cancelled` | How the function ended. A completed run can still be discarded, for example when an edit had replaced the request or its output had the wrong type |
| `previews`, `speculative` | How many of those runs were previews or unused prefetch when they ended |
| `reused` | Times a first request or an edit needed this result and saved evidence supplied it. Reading a result that nothing has touched is not counted |
| `run_total_ns`, `run_max_ns` | Time from handing the job to a worker until it reported back |
| `queued_total_ns`, `queued_max_ns` | Time spent waiting for a slot in the execution pool |

- Computations that run in parallel each count their full time, so totals can exceed the elapsed time.
- In Python, run time includes converting values and waiting for the interpreter lock.
- Left out: jobs dropped from a queue before they started, attempts that were already admitted when profiling began, and work done by external backends.
- The `Engine` never queues. A `Coordinator` measures with its own clock, so tests can use a manual one.

A profile shows which node is slow. Use a language profiler to find out why.

## Command line

```text
tokeiflow inspect FILE [--target NODE] [--json | --html [--profile PROFILE]]
tokeiflow compare BEFORE AFTER [--json]
tokeiflow profile FILE
```

`-` reads one file from standard input. The wheel and the Rust binary share the code. Files are version 1 JSON documents that hold one graph, snapshot or profile. Every document is checked before use, and errors never repeat its contents. Graph exports keep their 1 MiB limit. Snapshots and profiles can be 16 MiB.

The version covers the identity encoding as well. A build cannot change that encoding and keep the version, because identities from two encodings must not be compared.

### Graph viewer

`--html` writes one page that works offline. It contains the data, loads nothing, and its content security policy blocks every request.

- Click a node, or use the keyboard, to see its details and highlight everything upstream and downstream.
- Search by node or computation name. Press `/` to start and Enter to open the first match.
- Drag to move, scroll to zoom, and use Fit to see everything.
- Snapshots add a status to every node. A profile adds run counts, and bars that compare total run time.

A page with 2,120 nodes and 3,989 edges opened in about 0.5 s and responded to a search and selection in under 1 s. Restrict a larger graph with `--target`.

## Privacy

Exports contain node, port, workspace, selection, scope and parameter **names**. Do not put secrets in names.

Values appear only as hashes. A hash hides a value that is hard to guess. For a small set of possible values, such as a yes/no parameter or a short number, someone with the file can hash each candidate and find the match. Treat a snapshot of sensitive inputs as sensitive.

## Deferred

| Item | Decision | What would change it |
|---|---|---|
| Stable `1.0` & registry publication (Q82) | Deferred past `v0.1.0`. The project is MIT-licensed and tagged at `v0.1.0`, while crates keep `publish = false` and pre-1.0 APIs may evolve | A real application running on the current API and reviewed third-party notices for crates.io / PyPI distribution |
| Windows and other platforms | Deferred. CI covers Linux and macOS | A user on that platform, CI for it, and a result store that does not depend on Unix file handling |
| Bindings for other languages | Deferred. The [shared fixtures](../../fixtures/) already define the behavior a binding must match | An application that needs one and someone to maintain it |
| Snapshots with values, restore or replay | Deferred. The [result store](persistence.md) already recovers results after a restart | A host workflow, plus an answer for privacy, size and algorithm versions |
| Experiment tracking, dashboards, live monitoring | Outside the scope (Q31) | None planned. Exported JSON can feed a host's own tools |

## Verification

```sh
cargo test --locked --workspace --all-features
cargo bench --locked --bench tooling_benchmarks
python python/check_wheel.py
```

- **Snapshots.** A property test builds random graphs, edits, failures and invalidations. Every result a snapshot calls current must match a clean run by the independent evaluator, every comparison must agree with the clean values, and every new computation key must have a cause. It also compares graphs with different wiring and algorithms.
- **Profiling.** Tests with a manual clock check each count and duration. A concurrent test compares the counts with the calls that happened. Another checks that profiling leaves plans, results and explanations unchanged.
- **Documents.** Tests cover inconsistent records, damaged bytes, size limits, leaked values and node names that contain HTML.
- **Both languages** replay [`fixtures/tooling-v1.json`](../../fixtures/tooling-v1.json), which fixes the snapshot format and identities. The wheel check compares the output of the installed and the native command.
- **Deliberate bugs.** 19 hand-made faults were introduced one at a time. The first pass caught 13. One of the other six showed a redundant check, which was removed. The rest led to new tests, and all 19 are now caught.
- **Viewer.** Checked by hand-run browser automation in Chromium, light and dark, wide and narrow: selection against an independent dependency search, keyboard use, search, panning, zooming, and no network requests. CI checks the generated page, not its behavior in a browser. Other browsers were not tested.

There is no new Kani proof, because no reuse or publication decision depends on these tools.

### Cost

Measured on Linux x86-64, Intel Xeon @ 2.60 GHz (4 vCPUs), `rustc 1.100.1`, on a graph of 100 inputs and 1,000 trivial computations:

| Operation | p50 | p95 |
|---|---:|---:|
| Engine, 1,000 runs, profiling off | 186.2 ms | 310.5 ms |
| Engine, 1,000 runs, profiling on | 190.4 ms | 311.2 ms |
| Coordinator, one request, profiling off | 280.4 ms | 447.9 ms |
| Coordinator, one request, profiling on | 280.2 ms | 363.8 ms |
| Capture a snapshot | 8.5 ms | 9.0 ms |
| Compare two snapshots | 3.6 ms | 3.9 ms |

The difference between profiling on and off is smaller than the variation between runs. A coordinator holds its lock while it captures, so avoid taking snapshots of large graphs inside an interaction.

**Adoption decision.** Keep all three. Each answers a question that the engine alone can answer, and together they add no dependency and no background work. The repository owner maintains them. The workflow was shown with the bundled example only. Revisit the viewer and the formats after use in a real host.
