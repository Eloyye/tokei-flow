"""Authorized external execution: proposals, approvals, durable submissions and reconciliation."""

from __future__ import annotations

import dataclasses
import os
import threading
import weakref
from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any, Literal, Protocol

from . import _native
from ._native import Approval, ExternalProposal

if TYPE_CHECKING:
    from . import Coordinator

_Supersession = Literal["cancel", "complete_for_reuse"]


class SubmissionRejected(Exception):
    """Raise from ExternalBackend.submit when the provider definitively refused the job.

    Any other exception leaves the submission uncertain, because the job may have started.
    """

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(code, message)
        self.code = code
        self.message = message


@dataclasses.dataclass(frozen=True)
class CostEstimate:
    """Expected charge, in millionths of the currency's main unit."""

    currency: str
    micros: int


@dataclasses.dataclass(frozen=True)
class ResourceEstimate:
    """Expected use of external resources. None means unknown, never zero."""

    wall_time_ms: int | None = None
    transfer_bytes: int | None = None
    resources: Mapping[str, int] = dataclasses.field(default_factory=dict)
    cost: CostEstimate | None = None


@dataclasses.dataclass(frozen=True)
class BackendCapabilities:
    """Current terms of a backend. Change revision whenever price, limits or behavior change."""

    revision: str
    profiles: Iterable[str]


@dataclasses.dataclass(frozen=True)
class ExternalWork:
    """Exact computation handed to a backend."""

    target: str
    workspace: str
    selection: str
    computation: str
    version: tuple[int, int, int]
    profile: str
    computation_key: str
    inputs: Mapping[str, Any]
    parameters: Mapping[str, Any]


@dataclasses.dataclass(frozen=True)
class JobStatus:
    """A provider's answer about one submission. Use the constructors below."""

    state: Literal["running", "succeeded", "failed", "cancelled", "absent", "unknown"]
    remote_id: str | None = None
    value: Any = None
    code: str = ""
    message: str = ""

    @classmethod
    def running(cls, remote_id: str) -> JobStatus:
        """The job is queued or running."""
        return cls("running", remote_id)

    @classmethod
    def succeeded(cls, remote_id: str, value: Any) -> JobStatus:
        """The job finished. Later lookups must return the same value."""
        return cls("succeeded", remote_id, value)

    @classmethod
    def failed(cls, remote_id: str, code: str, message: str = "") -> JobStatus:
        """The job finished with a failure."""
        return cls("failed", remote_id, code=code, message=message)

    @classmethod
    def cancelled(cls, remote_id: str) -> JobStatus:
        """The provider confirmed cancellation."""
        return cls("cancelled", remote_id)

    @classmethod
    def absent(cls) -> JobStatus:
        """No such job exists, and none will appear later. Use unknown() when in doubt."""
        return cls("absent")

    @classmethod
    def unknown(cls) -> JobStatus:
        """The state could not be determined."""
        return cls("unknown")


class ExternalBackend(Protocol):
    """Connection to one external executor. The host owns credentials, pricing and limits."""

    def capabilities(self) -> BackendCapabilities:
        """Report current terms and supported execution profiles."""

    def estimate(self, work: ExternalWork) -> ResourceEstimate:
        """Estimate one item without starting, uploading or reserving anything."""

    def submit(self, submission: str, work: ExternalWork) -> str | None:
        """Start one item and return the provider's job identifier, or None when unclear.

        Pass submission to the provider as its idempotency token.
        """

    def lookup(self, submission: str, remote_id: str | None) -> JobStatus:
        """Find a job. remote_id is None when no reply to the submission was recorded."""

    def cancel(self, submission: str, remote_id: str) -> bool:
        """Ask the provider to stop a job. Return False when it cannot cancel jobs."""


class JournalAdapter(Protocol):
    """Durable store for submission records, owned by the host.

    Exactly one open coordinator may use it. Calls are serialized and must not call back into
    TokeiFlow. Records are JSON-compatible dictionaries identified by their "submission" key.
    """

    def load(self) -> list[dict[str, Any]]:
        """Return every committed record."""

    def commit(self, changed: list[dict[str, Any]], removed: list[str]) -> None:
        """Atomically and durably upsert changed records and delete removed ones."""


class _Backend:
    """Translate between the typed protocol and the native binding."""

    def __init__(self, backend: ExternalBackend) -> None:
        self._backend = backend

    def capabilities(self) -> tuple[str, list[str]]:
        reply = self._backend.capabilities()
        return reply.revision, list(reply.profiles)

    def estimate(self, work: dict[str, Any]) -> dict[str, Any]:
        reply = self._backend.estimate(ExternalWork(**work))
        return {
            "wall_time_ms": reply.wall_time_ms,
            "transfer_bytes": reply.transfer_bytes,
            "resources": dict(reply.resources),
            "cost": reply.cost and dataclasses.asdict(reply.cost),
        }

    def submit(self, submission: str, work: dict[str, Any]) -> str | tuple[str, str] | None:
        try:
            return self._backend.submit(submission, ExternalWork(**work))
        except SubmissionRejected as rejection:
            return rejection.code, rejection.message

    def lookup(self, submission: str, remote_id: str | None) -> JobStatus:
        return self._backend.lookup(submission, remote_id)

    def cancel(self, submission: str, remote_id: str) -> bool:
        return self._backend.cancel(submission, remote_id)


class _Host:
    """Weakref target that keeps host callbacks visible to Python's cyclic GC."""

    __slots__ = ("__weakref__", "authority", "backends", "journal")

    def __init__(self, journal: Any, authority: Callable[..., Any]) -> None:
        self.journal = journal
        self.authority = authority
        self.backends: dict[str, _Backend] = {}


class ExternalCoordinator:
    """Owns every external submission of a host session.

    Nothing else in TokeiFlow can start external work. Create one per journal and keep it
    across workspace switches; the Coordinator is passed to each call.

    journal is a directory for a private, locked file journal, or a JournalAdapter.
    authority is called for every dispatch with the proposal and the approval. Only returning
    True permits it. A returned string is reported as the reason for refusal.
    """

    def __init__(
        self,
        *,
        journal: str | os.PathLike[str] | JournalAdapter,
        authority: Callable[[ExternalProposal, Approval], bool | str],
        manual_clock: bool = False,
    ) -> None:
        if not callable(authority):
            raise TypeError("authority must be callable")
        path = os.fspath(journal) if isinstance(journal, (str, os.PathLike)) else None
        self._lock = threading.Lock()
        self._host = _Host(None if path is not None else journal, authority)
        self._native = _native.NativeExternalCoordinator(
            weakref.ref(self._host), path, manual_clock
        )

    def register_backend(self, name: str, backend: ExternalBackend) -> None:
        """Register a backend. Use the same name after a restart to reconcile its jobs."""
        wrapped = _Backend(backend)
        with self._lock:
            if name in self._host.backends:
                self._native.register_backend(name)
                return
            self._host.backends[name] = wrapped
            try:
                self._native.register_backend(name)
            except BaseException:
                self._host.backends.pop(name, None)
                raise

    def propose(
        self,
        coordinator: Coordinator,
        target: str,
        backend: str,
        *,
        valid_for: float = 900.0,
        force: bool = False,
        supersession: _Supersession = "complete_for_reuse",
    ) -> ExternalProposal:
        """Describe the external work target needs now. This starts and uploads nothing."""
        return self._native.propose(
            coordinator._native, target, backend, valid_for, force, supersession
        )

    def dispatch(self, coordinator: Coordinator, approval: Approval) -> dict[str, Any]:
        """Submit exactly the approved proposal, once, and report each submission."""
        return self._native.dispatch(coordinator._native, approval)

    def reconcile(
        self, coordinator: Coordinator, *, submission: str | None = None
    ) -> dict[str, Any]:
        """Ask providers about unfinished submissions and publish verified results."""
        return self._native.reconcile(coordinator._native, submission)

    def cancel(self, submission: str) -> str | None:
        """Give up a result and ask the provider to stop.

        Returns "accepted", "unsupported" or "unknown", or None when the provider was not
        contacted yet. Reconcile to learn the outcome.
        """
        return self._native.cancel(submission)

    def confirm_submitted(self, submission: str, remote_id: str) -> None:
        """Settle an uncertain submission: the host found its job at the provider."""
        self._native.resolve_uncertain(submission, remote_id)

    def confirm_never_submitted(self, submission: str) -> None:
        """Settle an uncertain submission: the host verified that no job exists or will appear."""
        self._native.resolve_uncertain(submission, None)

    def forget(self, submission: str) -> None:
        """Delete the record of a finished submission."""
        self._native.forget(submission)

    def leave_workspace(self, workspace: str, *, jobs: Literal["detach", "cancel"]) -> int:
        """Withdraw the workspace's proposals, and detach or cancel its unfinished jobs."""
        return self._native.leave_workspace(workspace, jobs)

    def inspect(self) -> dict[str, Any]:
        """Return proposals and submissions without contacting a provider."""
        return self._native.inspect()

    def now(self) -> float:
        """Return the time in seconds on the clock that governs expiry."""
        return self._native.now()

    def advance_clock(self, seconds: float) -> None:
        """Advance the virtual clock when created with manual_clock=True."""
        self._native.advance_clock(seconds)
