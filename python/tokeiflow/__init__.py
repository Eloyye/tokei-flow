"""Synchronous, typed graphs backed by the TokeiFlow Rust evaluator."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping
from typing import Any, Literal, TypeVar

from . import _native
from ._native import (
    BlockedError,
    CallbackError,
    ConflictError,
    EvaluationError,
    ExternalRef,
    GraphError,
    IdentityError,
    ResultHandle,
    TokeiFlowError,
)

__all__ = [
    "ABSENT",
    "UNAVAILABLE",
    "BlockedError",
    "CallbackError",
    "ConflictError",
    "Engine",
    "EvaluationError",
    "ExternalRef",
    "GraphBuilder",
    "GraphError",
    "IdentityError",
    "ResultHandle",
    "TokeiFlowError",
    "failed",
    "pending",
]

ABSENT = _native.State.absent()
UNAVAILABLE = _native.State.unavailable()
pending = _native.State.pending
failed = _native.State.failed

_Function = TypeVar("_Function", bound=Callable[..., Any])
_Version = tuple[int, int, int]
_Force = Literal["none", "target", "subgraph"]
_TYPES = {
    bool: "bool",
    int: "int",
    float: "float",
    str: "str",
    bytes: "bytes",
    list: "list",
    dict: "dict",
    ExternalRef: "external_ref",
}


def _schema(ty: type) -> str:
    if ty not in _TYPES:
        raise TypeError(f"unsupported schema {ty!r}")
    return _TYPES[ty]


def _state(value: Any) -> _native.State:
    if isinstance(value, _native.State):
        return value
    return _native.State.available(value)


def _adapt(function: Callable[..., Any], positional: tuple[str, ...]) -> Callable[..., Any]:
    """Pass selected ports positionally even when a builtin's signature changes."""
    if not positional:
        return function

    def invoke(**kwargs: Any) -> Any:
        args = [kwargs.pop(port) for port in positional]
        return function(*args, **kwargs)

    return invoke


class GraphBuilder:
    """Declare inputs, functions and nodes, then consume the builder with build()."""

    def __init__(self, *, workspace: str = "default") -> None:
        self._builder = _native.Builder(workspace)
        self._functions: dict[str, Callable[..., Any]] = {}

    def add_input(self, name: str, schema: type, value: Any = UNAVAILABLE) -> str:
        """Snapshot an input. Omit value for an initially unavailable input."""
        self._builder.add_input(name, _schema(schema), _state(value))
        return name

    def register(
        self,
        kind: str,
        function: _Function,
        *,
        version: _Version,
        inputs: Mapping[str, type],
        output: type,
        optional: Mapping[str, type] | None = None,
        positional: tuple[str, ...] = (),
        cache: bool = True,
    ) -> _Function:
        """Pass ports and parameters by keyword, except for ports listed in positional."""
        if (
            not callable(function)
            or inspect.iscoroutinefunction(function)
            or inspect.iscoroutinefunction(type(function).__call__)
        ):
            raise TypeError("expected a synchronous callable")
        if len(version) != 3 or any(type(n) is not int for n in version):
            raise TypeError("expected a (major, minor, patch) tuple of integers")
        if len(set(positional)) != len(positional) or not set(positional) <= (
            set(inputs) | set(optional or {})
        ):
            raise ValueError("positional must list distinct declared ports")
        callback = _adapt(function, tuple(positional))
        self._builder.register(
            kind,
            version,
            {k: _schema(v) for k, v in inputs.items()},
            {k: _schema(v) for k, v in (optional or {}).items()},
            _schema(output),
            cache,
        )
        self._functions[kind] = callback
        return function

    def computation(
        self,
        kind: str,
        *,
        version: _Version,
        inputs: Mapping[str, type],
        output: type,
        optional: Mapping[str, type] | None = None,
        positional: tuple[str, ...] = (),
        cache: bool = True,
    ) -> Callable[[_Function], _Function]:
        """Decorator equivalent of register. The original function stays callable."""

        def decorate(function: _Function) -> _Function:
            return self.register(
                kind,
                function,
                version=version,
                inputs=inputs,
                output=output,
                optional=optional,
                positional=positional,
                cache=cache,
            )

        return decorate

    def add_node(
        self,
        name: str,
        kind: str,
        bindings: Mapping[str, str | None],
        *,
        params: Mapping[str, Any] | None = None,
        selection: str = "default",
        scope: tuple[str, str] | None = None,
    ) -> str:
        """Bind ports to node names. Omitted optional ports pass None."""
        self._builder.add_node(name, kind, dict(bindings), dict(params or {}), selection, scope)
        return name

    def build(self) -> Engine:
        """Validate the complete graph. The builder is consumed even on a graph error."""
        try:
            native = self._builder.build()
            return Engine(native, self._functions)
        finally:
            self._functions = {}


class Engine:
    """A synchronous engine with its own input snapshot and in-memory catalog."""

    def __init__(
        self, native: _native.NativeEngine, functions: dict[str, Callable[..., Any]]
    ) -> None:
        self._native = native
        self._functions = functions

    def set_input(self, node: str, value: Any) -> int:
        """Update an input without executing work and return the revision."""
        return self._native.set_input(node, _state(value))

    def plan(self, target: str, *, force: _Force = "none") -> dict[str, Any]:
        """Explain what would run, without invoking callbacks."""
        return self._native.plan(target, force)

    def evaluate(self, target: str, *, force: _Force = "none") -> ResultHandle:
        """Synchronously resolve a target and return a snapshot of its value and reasons."""
        return self._native.evaluate(target, force, self._functions)

    def inspect_graph(self) -> dict[str, Any]:
        """Return structural metadata without input, parameter or result values."""
        return self._native.inspect_graph()

    def export_graph(self) -> str:
        """Encode the structural graph for offline inspection with tokeiflow inspect."""
        return self._native.export_graph()

    def inspect_catalog(self) -> dict[str, Any]:
        """Return cached evidence metadata without payloads."""
        return self._native.inspect_catalog()

    def provenance(self, node: str) -> dict[str, Any] | None:
        """Return the last validated computation binding, if any. Use plan for freshness."""
        return self._native.provenance(node)

    def invalidate(self, node: str) -> int:
        """Invalidate results for a node and return the number of removed entries."""
        return self._native.invalidate(node)

    def clear_catalog(self) -> None:
        """Drop cached results. Existing result handles remain valid."""
        self._native.clear_catalog()
