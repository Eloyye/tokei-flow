# Python Integration Guide

[Documentation index](../README.md) · [Interactive coordinator](interactive-coordinator.md) · [Developer tooling](tooling.md) · [Verification](../verification/strategy.md)

The `tokeiflow` Python package wraps the Rust core with both a synchronous `Engine` and an `asyncio`-compatible interactive `Coordinator`, along with durable storage, temporal planning, scheduling, external execution, and the offline `tokeiflow` CLI. This guide covers installation, graph registration, value types, error handling, and synchronous evaluation. For interactive coordination, see [Interactive Coordinator & Previews](interactive-coordinator.md).

## Installation and verification

Each [release](https://github.com/Eloyye/tokei-flow/releases) has wheels for conventional GIL-enabled CPython 3.10 to 3.15 on Linux (x86-64 and arm64) and macOS (arm64). They need no Rust, and `SHA256SUMS` lists their hashes. To depend on one, pin its URL:

```toml
# pyproject.toml, with uv
[tool.uv.sources]
tokeiflow = { url = "https://github.com/Eloyye/tokei-flow/releases/download/v0.1.1/tokeiflow-0.1.1-cp315-cp315-macosx_11_0_arm64.whl" }
```

The Python package has zero third-party runtime dependencies. To build it, use Rust 1.88+ and CPython 3.10+ with `venv` support. From the repository root:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install .
```

To build a locked release wheel and run the isolated end-to-end verification suite:

```sh
python -m pip install maturin==1.17.3
python python/check_wheel.py
```

[`check_wheel.py`](../../python/check_wheel.py) builds a locked release wheel, or takes the path of one, installs it into a new venv with `--no-index --no-deps`, runs the installed-package tests and standalone examples in isolated mode, and compares the installed and native inspector outputs. The temporary environment is removed on exit.

```sh
cargo fmt --all -- --check
cargo test --locked -p tokeiflow --no-default-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps --all-features
python -m pip install ruff==0.17.8 mypy==2.5.0
ruff format --check python
ruff check python
mypy --strict python/tokeiflow
```

The default Cargo member remains the standalone Rust core. The full workspace includes PyO3 and requires a linkable Python installation. The inspector and Python adapter enable the core's `serde` and `storage` features. The dedicated core command above exercises the independent configuration.

## Register an existing algorithm

```python
import tokeiflow as tf

graph = tf.GraphBuilder(workspace="example")
graph.add_input("source", int, -5)
graph.register(
    "magnitude", abs, version=(1, 0, 0),
    inputs={"number": int}, positional=("number",), output=int,
)
graph.add_node("size", "magnitude", {"number": "source"})
engine = graph.build()
assert engine.plan("size")["outcome"] == "NeedsExecution"
result = engine.evaluate("size")
assert result.value == 5
assert engine.evaluate("size").explanation["executed_count"] == 0
```

- A definition declares a stable kind, a three-integer semantic version, required and optional port types, an output type and a cache policy. Use `cache=False` for always-run stages. Bump the version when the algorithm, argument mapping or implicit defaults change. Capture every semantic dependency as a port, parameter or declared scope.
- By default callbacks receive keyword arguments. `positional` lists ports to pass first in the specified order. This handles positional-only functions such as `abs` whose internal parameter names differ across CPython versions. The [standalone example](../../python/examples/basic_incremental.py) also uses `@graph.computation(...)`, which returns the original function.
- Each node binds port names to upstream node names. `params={"scale": 2}` supplies additional keyword arguments that participate in the key. Parameter names cannot shadow ports. `selection` labels a target. Specify `scope=("segment", "145")` to restrict reuse to matching semantic scopes. By default compatible nodes can share work in one workspace.
- `build()` validates and consumes the builder. Cycles, duplicate declarations and incompatible ports produce `GraphError` with structured `.details`. Graph topology is fixed for the life of an engine.

## Values and ownership

| Python declaration | Native representation |
|---|---|
| `bool`, `int`, `float`, `str`, `bytes` | Exact Rust bool, signed i64, f64, UTF-8 String and ByteBlob schemas |
| `list`, `dict` | DynamicValue under distinct v1 list and dict schemas, string keys in canonical order |
| `ExternalRef` | ByteBlob under `tokeiflow.external_ref` v1, containing exactly 32 digest bytes |

Small inline values are snapshotted. Nested containers may also contain `None`. Each inline value allows at most 16,384 values including the root, depth 32 and 1 MiB of string and byte data including map keys. NaN, integer overflow, unsupported types and cyclic containers fail conversion. Booleans cannot stand in for integers. Use exact built-in types.

For a large object, the host computes a stable digest covering the content and its interpretation, stores the object and passes only a reference. For example, given immutable encoded bytes with a fixed format

```python
import hashlib
from tokeiflow import ExternalRef

payload = b"example payload"
ref = ExternalRef(hashlib.sha256(b"demo-format-v1\0" + payload).digest())
objects = {ref: payload}
assert objects[ExternalRef(ref.digest)] is payload
```

The host owns the mapping, verifies integrity and keeps objects available for all live handles and reusable entries. The engine validates digest length and compares identities. It cannot verify external content, keep the host storage alive or resolve paths. A callback can look up an object by reference and return a new reference. Large objects never need to cross the Rust boundary.

The Python engine holds strong references to callables. The [adapter](../../crates/tokeiflow-python/src/lib.rs) installs them in the native callback bridge only during synchronous evaluation. It releases the bridge lock before invoking Python. Callback cycles remain visible to Python's garbage collector. A result handle owns an immutable snapshot, independent of subsequent edits, invalidation and engine lifetime. Reading `.value` or `.explanation` returns fresh Python data. Handles expose full hex `.artifact_id`, `.equivalence_digest` and `.computation_key` (absent for input targets).

## Requests and diagnostics

`set_input(name, value)` returns the revision without invoking an algorithm. Use `tf.ABSENT` for intentional absence, `tf.UNAVAILABLE` or `tf.pending("request-id")` for missing evidence and `tf.failed("code", "safe message")` for failure. Only intentional absence on an optional port reaches a callback as `None`. An omitted optional binding has the same effect.

`plan(target)` describes reuse, execution, deferred decisions and blocking without running callbacks. `evaluate(target)` resolves reachable work synchronously. Both accept `force="target"` or `force="subgraph"`. Use one request at a time per engine. Reentrant access is rejected. `provenance(node)` describes the last validated binding, which may predate an edit. Check the plan for current readiness. `invalidate(node)`, `clear_catalog()` and `inspect_catalog()` manage in-memory evidence. Retention is unbounded until explicitly invalidated.

Catch `BlockedError` for unavailable evidence, `ConflictError` for a detected deterministic conflict and `CallbackError` for a failing callback or conversion of its output. The latter preserves the failing `.node` and original exception as `__cause__`. A failed callback produces no cached output. Independent upstream successes may remain reusable. Base exceptions such as KeyboardInterrupt propagate. Callback messages and host failure details can be sensitive. Keep identifiers and diagnostic fields safe for their audience.

## Offline inspection

```sh
python -I python/examples/basic_incremental.py --export | tokeiflow inspect - --target C
python -I python/examples/basic_incremental.py --export | cargo run --locked -q -p tokeiflow-inspect -- inspect - --json
```

Both commands use the same [Rust inspector](../../crates/tokeiflow-inspect/src/lib.rs). Pass a file name in place of `-` for an existing export. Python's `engine.export_graph()` and Rust's `tokeiflow_inspect::export(engine.inspect_graph())` produce a version 1 JSON document containing structural metadata only. Names, selections, scopes and parameter keys are visible. Input, parameter and result values are omitted.

The reader caps a graph export at 1 MiB and checks version, identifiers, counts, definitions, required bindings, schemas, workspace and topological order before filtering. `--target` selects a dependency closure and `--json` emits another inspectable document. Invalid input or usage exits with code 2. The CLI never runs a callback, imports an application or writes to the input file. Plans and explanations require the live engine because exports omit values and cache state. The [developer tooling guide](tooling.md) covers snapshots, profiles, comparison and the HTML viewer.

## Verification evidence

The [shared fixture](../../fixtures/incremental-v1.json) drives [Rust](../../crates/tokeiflow/tests/conformance.rs) and [Python](../../python/tests/test_conformance.py). Both check clean results, exact v1 keys and artifacts, actual execution or reuse reasons, pruning, historical recovery and pending or failed optional inputs. [Boundary tests](../../python/tests/test_binding.py) cover ownership, errors, external references, invalid graphs, random edits and conflict quarantine. [Inspector tests](../../crates/tokeiflow-inspect/tests/inspection.rs) exercise malformed documents and arbitrary byte sequences.

| Local check | Result on Linux x86-64 |
|---|---|
| Isolated release wheels on CPython 3.10.22, 3.12.14 and 3.15.2 | 21 tests passed per interpreter, example returned 25 → 29 → 25 with 3 → 2 → 0 executions, native and installed CLI output matched |
| Source distribution rebuilt and installed in another CPython 3.12 venv | 21 tests and both Python snippets in this guide passed |
| Rust 1.101.0, PyO3 0.30.1, maturin 1.17.3 | Core-only and default/all-feature workspace tests passed, including doc tests. Both examples ran and benchmarks compiled |
| Extended differential and inspection tests | Passed with `PROPTEST_CASES=1024` |
| Formatting, strict Clippy and rustdoc, Ruff and strict mypy | Passed |
| Python coverage.py 7.18.1 on CPython 3.12 | Installed Python files reached 93 of 93 statements and 13 of 14 branches in the suite plus CLI help and malformed-input runs. The unvisited branch skips execution when importing `__main__`. These figures exclude Rust and generated bindings |

No new Rust coverage percentage, Kani result or macOS result is claimed. The wheel matrix is configured in CI. A platform failure blocks adoption on that platform. Local checks found and corrected a CPython difference in positional-only argument names and a rustdoc output path collision between the CLI binary and core library. Cycle diagnostics now use iterative traversal, with a 4,096-node invalid graph covered by the installed-package tests.
