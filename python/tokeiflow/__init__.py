"""Synchronous and interactive typed graphs backed by the TokeiFlow Rust engine."""

from __future__ import annotations

import asyncio
import inspect
import json
import math
import sys
import weakref
from collections.abc import Callable, Generator, Iterable, Mapping
from typing import TYPE_CHECKING, Any, Literal, TypeVar

if TYPE_CHECKING:
    if sys.version_info >= (3, 11):
        from typing import Self
    else:
        from typing_extensions import Self

from . import _native
from ._external import (
    BackendCapabilities,
    CostEstimate,
    ExternalBackend,
    ExternalCoordinator,
    ExternalWork,
    JobStatus,
    JournalAdapter,
    ResourceEstimate,
    SubmissionRejected,
)
from ._native import (
    Approval,
    BlockedError,
    CallbackError,
    ConflictError,
    CoordinatorError,
    DispatchDeniedError,
    EvaluationError,
    ExternalError,
    ExternalProposal,
    ExternalRef,
    GraphError,
    IdentityError,
    NodePolicy,
    PoolConfig,
    PrefetchReceipt,
    QueueSaturatedError,
    RequestCancelledError,
    RequestTimeoutError,
    ResultHandle,
    Storage,
    TargetSnapshot,
    TemporalIndex,
    TemporalPlan,
    TemporaryFailure,
    TokeiFlowError,
    TransientScopeClosedError,
    is_cancelled,
    report_progress,
)

__all__ = [
    "ABSENT",
    "UNAVAILABLE",
    "Approval",
    "BackendCapabilities",
    "BlockedError",
    "CallbackError",
    "ConflictError",
    "Coordinator",
    "CoordinatorError",
    "CostEstimate",
    "DispatchDeniedError",
    "Engine",
    "EvaluationError",
    "ExternalBackend",
    "ExternalCoordinator",
    "ExternalError",
    "ExternalProposal",
    "ExternalRef",
    "ExternalWork",
    "GraphBuilder",
    "GraphError",
    "IdentityError",
    "JobStatus",
    "JournalAdapter",
    "NodePolicy",
    "PoolConfig",
    "PrefetchReceipt",
    "QueueSaturatedError",
    "RequestCancelledError",
    "RequestHandle",
    "RequestTimeoutError",
    "ResourceEstimate",
    "ResultHandle",
    "Storage",
    "SubmissionRejected",
    "Subscription",
    "TargetSnapshot",
    "TemporalIndex",
    "TemporalPlan",
    "TemporaryFailure",
    "TokeiFlowError",
    "TransientScope",
    "TransientScopeClosedError",
    "compare_snapshots",
    "failed",
    "is_cancelled",
    "pending",
    "report_progress",
]

ABSENT = _native.State.absent()
UNAVAILABLE = _native.State.unavailable()
pending = _native.State.pending
failed = _native.State.failed

_Function = TypeVar("_Function", bound=Callable[..., Any])
_Version = tuple[int, int, int]
_Cache = bool | Literal["disabled", "memory", "persistent", "combined"]
_Force = Literal["none", "target", "subgraph"]
_ReadMode = Literal["strict", "preview"]
_Priority = Literal["background", "normal", "high", "critical"]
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


def _cache(cache: _Cache) -> str:
    return ("memory" if cache else "disabled") if isinstance(cache, bool) else cache


def _check_version(version: _Version) -> None:
    if len(version) != 3 or any(type(n) is not int for n in version):
        raise TypeError("expected a (major, minor, patch) tuple of integers")


def _state(value: Any) -> _native.State:
    if isinstance(value, _native.State):
        return value
    return _native.State.available(value)


def _timeout_ms(timeout: float | None) -> int | None:
    if timeout is None:
        return None
    if isinstance(timeout, bool) or not math.isfinite(timeout) or timeout < 0:
        raise ValueError("timeout must be a non-negative finite number of seconds")
    return round(timeout * 1000)


def _adapt(function: Callable[..., Any], positional: tuple[str, ...]) -> Callable[..., Any]:
    """Pass selected ports positionally even when a builtin's signature changes."""
    if not positional:
        return function

    def invoke(**kwargs: Any) -> Any:
        args = [kwargs.pop(port) for port in positional]
        return function(*args, **kwargs)

    return invoke


class _FunctionsHolder:
    """Weakref target holding callback references so Python cyclic GC stays lossless."""

    __slots__ = ("__weakref__", "functions")

    def __init__(self, functions: dict[str, Callable[..., Any]]) -> None:
        self.functions = functions


class GraphBuilder:
    """Declare inputs, functions and nodes, then consume with build() or build_coordinator()."""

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
        cache: _Cache = True,
    ) -> _Function:
        """Pass ports and parameters by keyword, except for ports listed in positional."""
        if (
            not callable(function)
            or inspect.iscoroutinefunction(function)
            or inspect.iscoroutinefunction(type(function).__call__)
        ):
            raise TypeError("expected a synchronous callable")
        _check_version(version)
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
            _cache(cache),
        )
        self._functions[kind] = callback
        return function

    def external(
        self,
        kind: str,
        *,
        version: _Version,
        profile: str,
        inputs: Mapping[str, type],
        output: type,
        optional: Mapping[str, type] | None = None,
        cache: _Cache = True,
    ) -> None:
        """Declare a computation that only an authorized external backend can run.

        profile names the rules a backend must satisfy. Only an ExternalCoordinator can start
        it: requests, retries, forced requests and prefetch report that it needs authorization.
        """
        _check_version(version)
        self._builder.register_external(
            kind,
            version,
            profile,
            {k: _schema(v) for k, v in inputs.items()},
            {k: _schema(v) for k, v in (optional or {}).items()},
            _schema(output),
            _cache(cache),
        )

    def computation(
        self,
        kind: str,
        *,
        version: _Version,
        inputs: Mapping[str, type],
        output: type,
        optional: Mapping[str, type] | None = None,
        positional: tuple[str, ...] = (),
        cache: _Cache = True,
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

    def build(self, *, storage: Storage | None = None, memory_budget: int | None = None) -> Engine:
        """Validate the complete graph for synchronous evaluation (M2)."""
        try:
            native = self._builder.build(storage, memory_budget)
            return Engine(native, self._functions)
        finally:
            self._functions = {}

    def build_coordinator(
        self,
        *,
        policies: Mapping[str, NodePolicy] | None = None,
        default_policy: NodePolicy | None = None,
        max_concurrency: int = 4,
        max_queued_jobs: int = 1024,
        max_event_buffer: int = 256,
        preview_capacity: int = 256,
        session_epoch: int = 1,
        manual_clock: bool = False,
        storage: Storage | None = None,
        memory_budget: int | None = None,
        pools: Mapping[str, PoolConfig] | None = None,
        fairness_aging_steps: int = 4,
        max_speculative_in_flight: int = 2,
        max_speculative_queued: int = 64,
    ) -> Coordinator:
        """Validate the graph and build an authoritative interactive Coordinator (M3–M6)."""
        try:
            holder = _FunctionsHolder(self._functions)
            native = self._builder.build_coordinator(
                weakref.ref(holder),
                dict(policies or {}),
                default_policy,
                max_concurrency,
                max_queued_jobs,
                max_event_buffer,
                preview_capacity,
                session_epoch,
                manual_clock,
                storage,
                memory_budget,
                dict(pools) if pools is not None else None,
                fairness_aging_steps,
                max_speculative_in_flight,
                max_speculative_queued,
            )
            return Coordinator(native, holder)
        finally:
            self._functions = {}


def compare_snapshots(before: str, after: str) -> dict[str, Any]:
    """Explain what changed between two exported snapshots.

    Lists every node with its outcome and the direct causes of any new work.
    """
    document: dict[str, Any] = json.loads(_native.compare_snapshots(before, after))
    comparison: dict[str, Any] = document["comparison"]
    return comparison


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

    def export_snapshot(self, name: str) -> str:
        """Encode the identity of every input, parameter and current result.

        Compare two with compare_snapshots or tokeiflow compare. A snapshot holds no values, so
        it cannot restore a result.
        """
        return self._native.export_snapshot(name)

    def start_profiling(self) -> None:
        """Start counting and timing computations, discarding earlier counts."""
        self._native.start_profiling()

    def profile(self) -> dict[str, Any] | None:
        """Return activity since profiling started, or None when profiling is off."""
        return self._native.profile()

    def export_profile(self) -> str:
        """Encode the current profile for tokeiflow profile. Raises ValueError when it is off."""
        return self._native.export_profile()

    def stop_profiling(self) -> dict[str, Any] | None:
        """Stop profiling and return the final report, or None when profiling was off."""
        return self._native.stop_profiling()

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
        """Drop resident results. Durable entries and existing result handles remain valid."""
        self._native.clear_catalog()


class RequestHandle:
    """Handle for an in-flight coordinator request supporting sync wait and asyncio await."""

    def __init__(self, native: _native.NativeRequestHandle, coordinator: Coordinator) -> None:
        self._native = native
        self._coordinator = coordinator

    @property
    def target(self) -> str:
        return self._native.target

    @property
    def attempt_id(self) -> int | None:
        return self._native.attempt_id

    def done(self) -> bool:
        return self._native.done()

    def result(self, timeout: float | None = None) -> TargetSnapshot:
        """Block until the request finishes (releasing the GIL) and return its snapshot."""
        return self._native.result(_timeout_ms(timeout))

    def set_priority(self, priority: _Priority) -> bool:
        """Dynamically update this request's scheduling priority while active (M6)."""
        return self._native.set_priority(priority)

    def cancel(self) -> bool:
        """Cancel this request without affecting other consumers sharing compatible work."""
        return self._native.cancel()

    def __await__(self) -> Generator[Any, None, TargetSnapshot]:
        loop = asyncio.get_running_loop()
        future: asyncio.Future[TargetSnapshot] = loop.create_future()

        def _resolve() -> None:
            if future.done():
                return
            try:
                future.set_result(self._native.result(0))
            except BaseException as exc:  # noqa: BLE001
                future.set_exception(exc)

        if self._native.done():
            _resolve()
            return future.__await__()

        def _on_rust_done() -> None:
            try:
                loop.call_soon_threadsafe(_resolve)
            except RuntimeError:
                pass

        def _on_future_done(fut: asyncio.Future[TargetSnapshot]) -> None:
            if fut.cancelled():
                self._native.cancel()

        future.add_done_callback(_on_future_done)
        self._native.add_done_callback(_on_rust_done)
        return future.__await__()


class Subscription:
    """Reactive target subscription supporting sync polling, blocking wait, and async iteration."""

    def __init__(self, native: _native.NativeSubscription, coordinator: Coordinator) -> None:
        self._native = native
        self._coordinator = coordinator

    @property
    def target(self) -> str:
        return self._native.target

    @property
    def mode(self) -> str:
        return self._native.mode

    def set_priority(self, priority: _Priority) -> None:
        """Dynamically update this subscription's scheduling priority (M6)."""
        self._native.set_priority(priority)

    def snapshot(self) -> TargetSnapshot:
        """Return an instant, side-effect-free snapshot (also used to recover after event lag)."""
        return self._native.snapshot()

    def poll(self) -> dict[str, Any] | None:
        """Non-blocking poll for the next bounded coordinator event."""
        return self._native.poll()

    def next_event(self, timeout: float | None = None) -> dict[str, Any] | None:
        """Block for the next event (releasing the GIL), or return None on detach or timeout."""
        return self._native.next_event(_timeout_ms(timeout))

    async def next_event_async(self) -> dict[str, Any] | None:
        """Await the next event without blocking the event loop, or None once detached."""
        loop = asyncio.get_running_loop()
        while True:
            event = self._native.poll()
            if event is not None:
                return event
            if self._native.is_closed():
                return None
            ready: asyncio.Future[None] = loop.create_future()

            def _wake(fut: asyncio.Future[None] = ready) -> None:
                if not fut.done():
                    fut.set_result(None)

            def _on_event() -> None:
                try:
                    loop.call_soon_threadsafe(_wake)
                except RuntimeError:
                    pass

            self._native.add_event_callback(_on_event)
            await ready

    def detach(self) -> None:
        """Detach this subscription without cancelling work shared with other consumers."""
        self._native.detach()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.detach()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        self.detach()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> dict[str, Any]:
        event = await self.next_event_async()
        if event is None:
            raise StopAsyncIteration
        return event


class TransientScope:
    """Isolated transient preview scope for temporary input overrides / scrubbing (M6).

    Overrides and outputs stay isolated from committed inputs, authoritative catalog entries,
    and persistent storage until ``commit()`` is called. Exiting a ``with`` / ``async with``
    block automatically calls ``discard()`` if the scope is still open.
    """

    def __init__(self, native: _native.NativeTransientScope, coordinator: Coordinator) -> None:
        self._native = native
        self._coordinator = coordinator

    @property
    def id(self) -> int:
        return self._native.id

    @property
    def revision(self) -> int:
        return self._native.revision

    def is_closed(self) -> bool:
        return self._native.is_closed()

    def overrides(self) -> dict[str, str]:
        """Return a mapping of currently overridden input nodes to their state kinds."""
        return self._native.overrides()

    def set_input(self, node: str, value: Any) -> int:
        """Layer a temporary input override onto this scope without mutating committed inputs."""
        return self._native.set_input(node, _state(value))

    def clear_override(self, node: str) -> int:
        """Remove a temporary input override so node falls back to its committed state."""
        return self._native.clear_override(node)

    def status(self, target: str, *, mode: _ReadMode = "strict") -> TargetSnapshot:
        """Side-effect-free instant status snapshot within this transient scope."""
        return self._native.status(target, mode)

    def request(
        self,
        target: str,
        *,
        mode: _ReadMode = "strict",
        force: _Force = "none",
        trigger_manual: bool = False,
        priority: _Priority | None = None,
        timeout: float | None = None,
    ) -> TargetSnapshot:
        """Issue a synchronous blocking request within this transient scope."""
        return self._native.request(
            target, mode, force, trigger_manual, priority, _timeout_ms(timeout)
        )

    def request_async(
        self,
        target: str,
        *,
        mode: _ReadMode = "strict",
        force: _Force = "none",
        trigger_manual: bool = False,
        priority: _Priority | None = None,
    ) -> RequestHandle:
        """Issue a non-blocking awaitable request within this transient scope."""
        return RequestHandle(
            self._native.request_async(target, mode, force, trigger_manual, priority),
            self._coordinator,
        )

    def commit(self) -> int:
        """Atomically promote all overrides to committed inputs, closing this scope."""
        return self._native.commit()

    def discard(self) -> None:
        """Discard all overrides and cancel active transient attempts in this scope."""
        self._native.discard()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.discard()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        self.discard()


class Coordinator:
    """Authoritative interactive coordinator with concurrent workers, pools, priorities,
    transient preview scopes, bounded speculative prefetch, and subscriptions (M3–M6).
    """

    def __init__(self, native: _native.NativeCoordinator, holder: _FunctionsHolder) -> None:
        self._native = native
        self._holder = holder

    @property
    def session_epoch(self) -> int:
        return self._native.session_epoch

    @property
    def revision(self) -> int:
        return self._native.revision

    def generation(self, node: str) -> int:
        return self._native.generation(node)

    def set_input(self, node: str, value: Any) -> int:
        """Update an authoritative input and return the new monotonic revision."""
        return self._native.set_input(node, _state(value))

    def status(self, target: str, *, mode: _ReadMode = "strict") -> TargetSnapshot:
        """Side-effect-free instant status snapshot (launches zero work)."""
        return self._native.status(target, mode)

    def plan(self, target: str, *, force: _Force = "none") -> dict[str, Any]:
        """Side-effect-free evaluation plan without invoking callbacks."""
        return self._native.plan(target, force)

    def request(
        self,
        target: str,
        *,
        mode: _ReadMode = "strict",
        force: _Force = "none",
        trigger_manual: bool = False,
        priority: _Priority | None = None,
        timeout: float | None = None,
    ) -> TargetSnapshot:
        """Issue a synchronous blocking request (releasing the GIL while workers run)."""
        return self._native.request(
            target, mode, force, trigger_manual, priority, _timeout_ms(timeout)
        )

    def request_async(
        self,
        target: str,
        *,
        mode: _ReadMode = "strict",
        force: _Force = "none",
        trigger_manual: bool = False,
        priority: _Priority | None = None,
    ) -> RequestHandle:
        """Issue a non-blocking request returning an awaitable RequestHandle."""
        return RequestHandle(
            self._native.request_async(target, mode, force, trigger_manual, priority),
            self,
        )

    def subscribe(
        self,
        target: str,
        *,
        mode: _ReadMode = "strict",
        priority: _Priority | None = None,
    ) -> Subscription:
        """Register a reactive Subscription for target under mode ('strict' or 'preview')."""
        return Subscription(self._native.subscribe(target, mode, priority), self)

    def set_target_priority(self, target: str, priority: _Priority) -> None:
        """Dynamically raise or lower the demand priority of target (M6)."""
        self._native.set_target_priority(target, priority)

    def clear_target_priority(self, target: str) -> str | None:
        """Clear any dynamic priority override on target, returning the previous override."""
        return self._native.clear_target_priority(target)

    def target_priority(self, target: str) -> str:
        """Return the effective demand priority of target."""
        return self._native.target_priority(target)

    def begin_transient_scope(self) -> TransientScope:
        """Open an isolated TransientScope for temporary scrubbing overrides (M6)."""
        return TransientScope(self._native.begin_transient_scope(), self)

    def prefetch(self, target: str) -> PrefetchReceipt:
        """Request bounded speculative background prefetch for an opt-in target (M6)."""
        return self._native.prefetch(target)

    def set_prefetch_window(self, targets: Iterable[str]) -> list[PrefetchReceipt]:
        """Declaratively replace the active speculative prefetch window (M6)."""
        return self._native.set_prefetch_window(list(targets))

    def cancel_speculative_for(self, target: str) -> int:
        """Cancel active purely-speculative prefetches for target (leaves real demand intact)."""
        return self._native.cancel_speculative_for(target)

    def cancel_all_speculative(self) -> int:
        """Cancel all active purely-speculative prefetches (leaves real demand intact)."""
        return self._native.cancel_all_speculative()

    def inspect_scheduler(self) -> dict[str, Any]:
        """Return structured inspection metadata for M6 pools, budgets, and priorities."""
        return self._native.inspect_scheduler()

    def active_transient_scope_count(self) -> int:
        """Return the number of currently open transient preview scopes."""
        return self._native.active_transient_scope_count()

    def trigger(self, target: str) -> RequestHandle:
        """Explicitly trigger execution for a Manual or OnDemand target."""
        return RequestHandle(self._native.trigger(target), self)

    def force_recompute(self, target: str, *, force: _Force = "target") -> RequestHandle:
        """Force recomputation of target (or its reachable subgraph)."""
        return RequestHandle(self._native.force_recompute(target, force), self)

    def retry(self, target: str) -> RequestHandle:
        """Explicitly retry a failed target, coalescing concurrent retries onto one attempt."""
        return RequestHandle(self._native.retry(target), self)

    def verify_clean(self, target: str) -> dict[str, Any]:
        """Verify target against an isolated clean run without mutating catalog evidence."""
        return self._native.verify_clean(target)

    def inspect_graph(self) -> dict[str, Any]:
        """Return structural metadata without input, parameter or result values."""
        return self._native.inspect_graph()

    def export_graph(self) -> str:
        """Encode the structural graph for offline inspection with tokeiflow inspect."""
        return self._native.export_graph()

    def export_snapshot(self, name: str) -> str:
        """Encode the identity of every input, parameter and current result, previews excluded.

        Compare two with compare_snapshots or tokeiflow compare. A snapshot holds no values, so
        it cannot restore a result.
        """
        return self._native.export_snapshot(name)

    def start_profiling(self) -> None:
        """Start counting and timing computations, discarding earlier counts."""
        self._native.start_profiling()

    def profile(self) -> dict[str, Any] | None:
        """Return activity since profiling started, or None when profiling is off."""
        return self._native.profile()

    def export_profile(self) -> str:
        """Encode the current profile for tokeiflow profile. Raises ValueError when it is off."""
        return self._native.export_profile()

    def stop_profiling(self) -> dict[str, Any] | None:
        """Stop profiling and return the final report, or None when profiling was off."""
        return self._native.stop_profiling()

    def inspect_catalog(self) -> dict[str, Any]:
        """Return validated catalog metadata (never includes provisional previews)."""
        return self._native.inspect_catalog()

    def inspect_previews(self) -> dict[str, Any]:
        """Return bounded provisional preview cache inspection metadata."""
        return self._native.inspect_previews()

    def provenance(self, node: str) -> dict[str, Any] | None:
        """Return the current validated provenance of node, if any."""
        return self._native.provenance(node)

    def invalidate(self, node: str) -> int:
        """Invalidate cached results, previews and active binding for node."""
        return self._native.invalidate(node)

    def clear_catalog(self) -> None:
        """Clear validated catalog, preview cache and latched failures."""
        self._native.clear_catalog()

    def clear_previews(self) -> None:
        """Clear only the bounded provisional preview cache."""
        self._native.clear_previews()

    def active_attempt_count(self) -> int:
        return self._native.active_attempt_count()

    def subscription_count(self) -> int:
        return self._native.subscription_count()

    def poll_timers(self) -> int:
        """Dispatch due debounce/backoff timers (used with manual_clock=True)."""
        return self._native.poll_timers()

    def advance_clock(self, seconds: float) -> None:
        """Advance the virtual clock when built with manual_clock=True."""
        ms = _timeout_ms(seconds)
        if ms is None:
            raise ValueError("seconds must be a non-negative finite number")
        self._native.advance_clock_ms(ms)

    def shutdown(self) -> None:
        """Gracefully shut down workers, timers, subscriptions and pending requests."""
        self._native.shutdown()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.shutdown()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        self.shutdown()
