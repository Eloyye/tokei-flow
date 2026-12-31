# `tokeiflow-python`

PyO3 + maturin native extension crate (`tokeiflow._native`) providing synchronous and `asyncio`-compatible Python bindings for [TokeiFlow](../../README.md).

This crate is a thin boundary adapter: all graph validation, BLAKE3 identity hashing, caching, publication guards, scheduling, temporal planning, external authorization, and CLI inspection logic stay in [`tokeiflow`](../tokeiflow/README.md) and [`tokeiflow-inspect`](../tokeiflow-inspect/README.md).

## Requirements

- **Rust:** `1.88+` stable
- **Python:** `3.10+` GIL-enabled CPython with `venv` support
- **Build backend:** `maturin` (`>=1.10,<2`)
- **Supported platforms:** Linux x86-64 and macOS arm64

## Build & Install

From the repository root:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install .
```

To build a locked release wheel and run the isolated end-to-end verification suite (including conformance fixtures, examples, and CLI parity checks against `tokeiflow-inspect`):

```sh
python -m pip install maturin==1.17.3
python python/check_wheel.py
```

## Python Quick Start

```python
import asyncio
import tokeiflow as tf

graph = tf.GraphBuilder(workspace="demo")
graph.add_input("x", int, 4)

@graph.computation("square", version=(1, 0, 0), inputs={"x": int}, output=int)
def square(x: int) -> int:
    return x * x

graph.add_node("y", "square", {"x": "x"})

async def main() -> None:
    async with graph.build_coordinator() as coord:
        snap = await coord.request_async("y", mode="strict")
        assert snap.is_current and snap.value == 16

asyncio.run(main())
```

## Design Highlights

- **Zero Python runtime dependencies** and PEP 561 typed (`py.typed` + `_native.pyi`).
- **Deadlock-free GIL management:** Blocking waits release the Python GIL via `py.detach`, and non-blocking drop semantics prevent GC deadlocks.
- **Large payload references:** `ExternalRef` passes 32-byte digests across the FFI boundary without copying host media buffers or tensors.
- **Shared conformance:** Python and Rust suites both replay the versioned fixtures in [`fixtures/`](../../fixtures/).

## Documentation

- [Python Integration Guide](../../docs/guides/python.md)
- [Interactive Coordinator & Previews](../../docs/guides/interactive-coordinator.md)
- [Durable Result Storage](../../docs/guides/persistence.md)
- [Advanced Interactive Scheduling](../../docs/guides/scheduling.md)
- [Authorized External Execution](../../docs/guides/external-execution.md)
- [Developer Tooling](../../docs/guides/tooling.md)

## License

Licensed under the [MIT License](../../LICENSE).
