//! Python access to authorized external execution (M7).
//!
//! The host's journal, authority and backends stay in a Python object that is reached through a
//! weak reference, so reference cycles remain visible to Python's garbage collector. Every
//! method releases the GIL before it takes a TokeiFlow lock, because the journal is called with
//! the submission lock held.

use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBoolMethods, PyDict};
use serde::de::DeserializeOwned;
use serde_json::json;
use tokeiflow::{
    Approval, BackendCapabilities, CancelReply, Clock, ExecutionProfile, ExpiryClock,
    ExternalBackend, ExternalCoordinator, ExternalError as CoreError, ExternalProposal,
    ExternalWork, FailureInfo, FileJournal, HostResolution, JobLookup, JobState, JournalAdapter,
    LeavePolicy, ManualClock, ObligationRecord, ProposalOptions, RemoteJobId, ResolvedPortValue,
    ResourceEstimate, SubmissionId, SubmitReply, WorkspaceId,
};

use crate::coordinator::{NativeCoordinator, coordinator_error, parse_supersession};
use crate::value::{envelope, to_python};
use crate::{DispatchDeniedError, ExternalError, details, identity_error, metadata};

fn external_error(error: CoreError) -> PyErr {
    let message = error.to_string();
    let failed = |kind: &str| {
        details(
            ExternalError::new_err(message.clone()),
            json!({"kind": kind}),
        )
    };
    match error {
        CoreError::Coordinator(error) => coordinator_error(error),
        CoreError::Identity(error) => identity_error(error),
        CoreError::Denied { decision, reason } => details(
            DispatchDeniedError::new_err(message),
            json!({"kind": "denied", "decision": decision, "reason": reason}),
        ),
        CoreError::UnknownBackend { .. } => failed("unknown_backend"),
        CoreError::DuplicateBackend { .. } => failed("duplicate_backend"),
        CoreError::Backend { .. } => failed("backend"),
        CoreError::UnknownSubmission { .. } => failed("unknown_submission"),
        CoreError::Busy { .. } => failed("busy"),
        CoreError::InvalidPhase { .. } => failed("invalid_phase"),
        CoreError::Journal { .. } => failed("journal"),
    }
}

fn parse_submission(id: &str) -> PyResult<SubmissionId> {
    serde_json::from_value(serde_json::Value::String(id.to_owned()))
        .map_err(|_| PyValueError::new_err("expected a 64-digit hexadecimal submission identifier"))
}

fn seconds(value: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value)
        .map_err(|_| PyValueError::new_err("expected a non-negative finite number of seconds"))
}

const MAX_JOURNAL_JSON_BYTES: usize = 32 << 20;
const MAX_ESTIMATE_JSON_BYTES: usize = 1 << 20;

/// Read metadata a host callback returned, bounded to `limit` bytes. Values never pass through JSON.
fn parse<T: DeserializeOwned>(value: &Bound<'_, PyAny>, limit: usize) -> PyResult<T> {
    // Stop encoding as soon as the budget is exhausted, before building a full JSON string.
    let encoder = value.py().import("json")?.getattr("JSONEncoder")?.call0()?;
    let mut data = String::new();
    for chunk in encoder.call_method1("iterencode", (value,))?.try_iter()? {
        let chunk = chunk?;
        let text = chunk.extract::<&str>()?;
        if text.len() > limit - data.len() {
            return Err(PyValueError::new_err(format!(
                "external metadata exceeds {limit} bytes"
            )));
        }
        data.push_str(text);
    }
    serde_json::from_str(&data).map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Weak access to the Python object that owns every host callback.
struct Host(Py<PyAny>);

impl fmt::Debug for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Host")
    }
}

impl Host {
    fn clone_ref(&self, py: Python<'_>) -> Self {
        Self(self.0.clone_ref(py))
    }

    fn get<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let host = self.0.bind(py).call0()?;
        if host.is_none() {
            return Err(PyRuntimeError::new_err("external coordinator was released"));
        }
        Ok(host)
    }
}

#[derive(Debug)]
struct HostJournal(Host);

impl JournalAdapter for HostJournal {
    fn load(&self) -> io::Result<Vec<ObligationRecord>> {
        Python::attach(|py| {
            let records = self.0.get(py)?.getattr("journal")?.call_method0("load")?;
            parse(&records, MAX_JOURNAL_JSON_BYTES)
        })
        .map_err(|err: PyErr| io::Error::other(err.to_string()))
    }

    fn commit(&self, changed: &[ObligationRecord], removed: &[SubmissionId]) -> io::Result<()> {
        Python::attach(|py| {
            let (changed, removed) = (metadata(py, &changed)?, metadata(py, &removed)?);
            self.0
                .get(py)?
                .getattr("journal")?
                .call_method1("commit", (changed, removed))?;
            Ok(())
        })
        .map_err(|err: PyErr| io::Error::other(err.to_string()))
    }
}

fn work_dict<'py>(py: Python<'py>, work: &ExternalWork) -> PyResult<Bound<'py, PyDict>> {
    let (inputs, parameters) = (PyDict::new(py), PyDict::new(py));
    for (port, value) in &work.inputs {
        let value = match value {
            ResolvedPortValue::Available(value) => to_python(py, value)?,
            ResolvedPortValue::IntentionallyAbsent => py.None(),
        };
        inputs.set_item(port.as_str(), value)?;
    }
    for (name, value) in work.parameters.iter() {
        parameters.set_item(name, to_python(py, value)?)?;
    }
    let dict = PyDict::new(py);
    dict.set_item("target", work.target.node.as_str())?;
    dict.set_item("workspace", work.target.workspace.as_str())?;
    dict.set_item("selection", work.target.selection.as_str())?;
    dict.set_item("computation", work.computation.as_str())?;
    let version = (work.version.major, work.version.minor, work.version.patch);
    dict.set_item("version", version)?;
    dict.set_item("profile", work.profile.as_str())?;
    dict.set_item("computation_key", work.computation_key.to_hex())?;
    dict.set_item("inputs", inputs)?;
    dict.set_item("parameters", parameters)?;
    Ok(dict)
}

/// One registered backend. The Python side normalizes replies to plain tuples.
#[derive(Debug)]
struct HostBackend {
    host: Host,
    id: String,
}

impl HostBackend {
    fn call<'py>(
        &self,
        py: Python<'py>,
        method: &str,
        args: impl pyo3::call::PyCallArgs<'py>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.host
            .get(py)?
            .getattr("backends")?
            .get_item(&self.id)?
            .call_method1(method, args)
    }
}

/// Run a callback whose failure must not lose track of a job. The exception is reported through
/// `sys.unraisablehook`, and the caller records an unknown outcome.
fn observe<T>(unknown: T, run: impl FnOnce(Python<'_>) -> PyResult<T>) -> T {
    Python::attach(|py| {
        run(py).unwrap_or_else(|err| {
            err.write_unraisable(py, None);
            unknown
        })
    })
}

fn remote_id(value: &Bound<'_, PyAny>) -> PyResult<RemoteJobId> {
    RemoteJobId::new(value.extract::<String>()?).map_err(identity_error)
}

impl ExternalBackend for HostBackend {
    fn capabilities(&self) -> Result<BackendCapabilities, String> {
        Python::attach(|py| {
            let reply = self.call(py, "capabilities", ())?;
            let (revision, profiles) = reply.extract::<(String, Vec<String>)>()?;
            Ok(BackendCapabilities {
                revision,
                profiles: profiles
                    .into_iter()
                    .map(ExecutionProfile::new)
                    .collect::<Result<_, _>>()
                    .map_err(identity_error)?,
            })
        })
        .map_err(|err: PyErr| err.to_string())
    }

    fn estimate(&self, work: &ExternalWork) -> Result<ResourceEstimate, String> {
        Python::attach(|py| {
            parse(
                &self.call(py, "estimate", (work_dict(py, work)?,))?,
                MAX_ESTIMATE_JSON_BYTES,
            )
        })
        .map_err(|err: PyErr| err.to_string())
    }

    fn submit(&self, submission: SubmissionId, work: &ExternalWork) -> SubmitReply {
        observe(SubmitReply::Uncertain, |py| {
            let args = (submission.to_hex(), work_dict(py, work)?);
            let reply = self.call(py, "submit", args)?;
            if reply.is_none() {
                return Ok(SubmitReply::Uncertain);
            }
            if let Ok((code, message)) = reply.extract::<(String, String)>() {
                return Ok(SubmitReply::Rejected(FailureInfo::new(code, message)));
            }
            Ok(SubmitReply::Accepted(remote_id(&reply)?))
        })
    }

    fn lookup(&self, submission: SubmissionId, remote: Option<&RemoteJobId>) -> JobLookup {
        observe(JobLookup::Unknown, |py| {
            let args = (submission.to_hex(), remote.map(RemoteJobId::as_str));
            let reply = self.call(py, "lookup", args)?;
            let state = reply.getattr("state")?.extract::<String>()?;
            let state = match state.as_str() {
                "unknown" => return Ok(JobLookup::Unknown),
                "absent" => return Ok(JobLookup::Absent),
                "running" => JobState::Running,
                "cancelled" => JobState::Cancelled,
                "succeeded" => JobState::Succeeded(envelope(&reply.getattr("value")?)?),
                "failed" => JobState::Failed(FailureInfo::new(
                    reply.getattr("code")?.extract::<String>()?,
                    reply.getattr("message")?.extract::<String>()?,
                )),
                _ => return Err(PyValueError::new_err("unknown job state")),
            };
            Ok(JobLookup::Found {
                remote_id: remote_id(&reply.getattr("remote_id")?)?,
                state,
            })
        })
    }

    fn cancel(&self, submission: SubmissionId, remote: &RemoteJobId) -> CancelReply {
        observe(CancelReply::Unknown, |py| {
            let args = (submission.to_hex(), remote.as_str());
            let reply = self.call(py, "cancel", args)?;
            Ok(if reply.extract::<bool>()? {
                CancelReply::Accepted
            } else {
                CancelReply::Unsupported
            })
        })
    }
}

/// Only an explicit `True` permits a dispatch. Everything else fails closed.
fn permit(host: &Host, proposal: &ExternalProposal, approval: &Approval) -> Result<(), String> {
    Python::attach(|py| {
        let reply = host
            .get(py)
            .and_then(|host| host.getattr("authority"))
            .and_then(|authority| {
                authority.call1((
                    Py::new(py, Proposal(proposal.clone()))?,
                    Py::new(py, NativeApproval(approval.clone()))?,
                ))
            });
        match reply {
            Ok(reply) if reply.cast::<PyBool>().is_ok_and(PyBoolMethods::is_true) => Ok(()),
            Ok(reply) => Err(reply
                .extract::<String>()
                .unwrap_or_else(|_| "the authority did not return True".to_owned())),
            Err(err) => {
                err.write_unraisable(py, None);
                Err("the authority raised an exception".to_owned())
            }
        }
    })
}

/// Immutable description of external work a host may approve.
#[pyclass(frozen, module = "tokeiflow", name = "ExternalProposal")]
pub(crate) struct Proposal(ExternalProposal);

#[pymethods]
impl Proposal {
    #[getter]
    fn proposal_id(&self) -> String {
        self.0.proposal_id.to_hex()
    }

    #[getter]
    fn backend(&self) -> &str {
        self.0.backend.as_str()
    }

    /// Expiry in seconds on the external coordinator's clock.
    #[getter]
    fn expires_at(&self) -> f64 {
        self.0.expires_at.as_secs_f64()
    }

    /// Return a copy of all reviewed facts. It cannot be used as a proposal.
    fn inspect(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.0)
    }

    /// Consent to exactly this proposal. The reference is journaled with each submission.
    #[pyo3(signature = (reference, *, expires_at = None))]
    fn approve(&self, reference: String, expires_at: Option<f64>) -> PyResult<NativeApproval> {
        let approval = self.0.approve(reference);
        Ok(NativeApproval(match expires_at {
            Some(at) => approval.expiring_at(seconds(at)?),
            None => approval,
        }))
    }
}

/// Host consent to one proposal, usable once.
#[pyclass(frozen, module = "tokeiflow", name = "Approval")]
pub(crate) struct NativeApproval(Approval);

#[pymethods]
impl NativeApproval {
    #[getter]
    fn proposal_id(&self) -> String {
        self.0.proposal_id.to_hex()
    }

    #[getter]
    fn reference(&self) -> &str {
        &self.0.reference
    }

    #[getter]
    fn expires_at(&self) -> f64 {
        self.0.expires_at.as_secs_f64()
    }
}

/// Native owner of external submissions.
#[pyclass(frozen, module = "tokeiflow")]
pub(crate) struct NativeExternalCoordinator {
    inner: ExternalCoordinator,
    host: Host,
    manual_clock: Option<Arc<ManualClock>>,
}

#[pymethods]
impl NativeExternalCoordinator {
    #[new]
    fn new(
        py: Python<'_>,
        host: Py<PyAny>,
        journal: Option<PathBuf>,
        manual_clock: bool,
    ) -> PyResult<Self> {
        let host = Host(host);
        let manual_clock = manual_clock.then(|| Arc::new(ManualClock::new()));
        let clock: Arc<dyn Clock> = match &manual_clock {
            Some(clock) => Arc::clone(clock) as _,
            None => Arc::new(ExpiryClock::new()),
        };
        let gate = host.clone_ref(py);
        let authority = move |proposal: &ExternalProposal, approval: &Approval| {
            permit(&gate, proposal, approval)
        };
        let owner = host.clone_ref(py);
        let inner = py
            .detach(move || match journal {
                Some(root) => {
                    let journal = FileJournal::open(root).map_err(|err| CoreError::Journal {
                        message: err.to_string(),
                    })?;
                    ExternalCoordinator::with_clock(journal, authority, clock)
                }
                None => ExternalCoordinator::with_clock(HostJournal(owner), authority, clock),
            })
            .map_err(external_error)?;
        Ok(Self {
            inner,
            host,
            manual_clock,
        })
    }

    fn now(&self) -> f64 {
        self.inner.now().as_secs_f64()
    }

    fn advance_clock(&self, by: f64) -> PyResult<()> {
        let clock = self
            .manual_clock
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("requires manual_clock=True"))?;
        clock.advance(seconds(by)?);
        Ok(())
    }

    fn register_backend(&self, py: Python<'_>, id: String) -> PyResult<()> {
        let backend = Arc::new(HostBackend {
            host: self.host.clone_ref(py),
            id: id.clone(),
        });
        py.detach(|| self.inner.register_backend(id, backend))
            .map_err(external_error)
    }

    fn propose(
        &self,
        py: Python<'_>,
        coordinator: &NativeCoordinator,
        target: String,
        backend: String,
        valid_for: f64,
        force: bool,
        supersession: &str,
    ) -> PyResult<Proposal> {
        let options = ProposalOptions::default()
            .valid_for(seconds(valid_for)?)
            .force(force)
            .supersession(parse_supersession(supersession)?);
        let coordinator = &coordinator.inner;
        py.detach(|| self.inner.propose(coordinator, target, backend, options))
            .map(Proposal)
            .map_err(external_error)
    }

    fn dispatch(
        &self,
        py: Python<'_>,
        coordinator: &NativeCoordinator,
        approval: &NativeApproval,
    ) -> PyResult<Py<PyAny>> {
        let (coordinator, approval) = (&coordinator.inner, &approval.0);
        let report = py
            .detach(|| self.inner.dispatch(coordinator, approval))
            .map_err(external_error)?;
        metadata(py, &report)
    }

    fn reconcile(
        &self,
        py: Python<'_>,
        coordinator: &NativeCoordinator,
        submission: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let submission = submission.map(parse_submission).transpose()?;
        let coordinator = &coordinator.inner;
        let report = py
            .detach(|| match submission {
                Some(submission) => self.inner.reconcile_one(coordinator, submission),
                None => Ok(self.inner.reconcile(coordinator)),
            })
            .map_err(external_error)?;
        metadata(py, &report)
    }

    fn cancel(&self, py: Python<'_>, submission: &str) -> PyResult<Option<&'static str>> {
        let submission = parse_submission(submission)?;
        let reply = py
            .detach(|| self.inner.cancel(submission))
            .map_err(external_error)?;
        Ok(reply.map(|reply| match reply {
            CancelReply::Accepted => "accepted",
            CancelReply::Unsupported => "unsupported",
            CancelReply::Unknown => "unknown",
        }))
    }

    fn resolve_uncertain(
        &self,
        py: Python<'_>,
        submission: &str,
        remote_id: Option<&str>,
    ) -> PyResult<()> {
        let submission = parse_submission(submission)?;
        let resolution = match remote_id {
            Some(id) => HostResolution::Submitted(RemoteJobId::new(id).map_err(identity_error)?),
            None => HostResolution::NeverSubmitted,
        };
        py.detach(|| self.inner.resolve_uncertain(submission, resolution))
            .map_err(external_error)
    }

    fn forget(&self, py: Python<'_>, submission: &str) -> PyResult<()> {
        let submission = parse_submission(submission)?;
        py.detach(|| self.inner.forget(submission))
            .map_err(external_error)
    }

    fn leave_workspace(&self, py: Python<'_>, workspace: &str, jobs: &str) -> PyResult<usize> {
        let workspace = WorkspaceId::new(workspace).map_err(identity_error)?;
        let policy = match jobs {
            "detach" => LeavePolicy::Detach,
            "cancel" => LeavePolicy::Cancel,
            _ => return Err(PyValueError::new_err("jobs must be 'detach' or 'cancel'")),
        };
        py.detach(|| self.inner.leave_workspace(&workspace, policy))
            .map_err(external_error)
    }

    fn inspect(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let inspection = py.detach(|| self.inner.inspect());
        metadata(py, &inspection)
    }
}
