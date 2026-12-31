//! Synchronous and interactive Python adapter. All decisions, identities and cache state belong to the core.
mod coordinator;
mod external;
mod storage;
mod temporal;
mod value;
use storage::{Storage, catalog};

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use coordinator::{
    NativeCoordinator, NativeNodePolicy, NativePoolConfig, NativePrefetchReceipt,
    NativeRequestHandle, NativeSubscription, NativeTargetSnapshot, NativeTransientScope,
};
use pyo3::exceptions::{PyException, PyRuntimeError, PyValueError};
use pyo3::types::{PyDict, PyTuple};
use pyo3::{create_exception, prelude::*};
use serde::Serialize;
use tokeiflow::{
    CachePolicy, ComputationBuilder, ComputationDefinition, ComputationError, DependencyGraph,
    Engine, EvalError, EvalOptions, EvaluationReport, ExecutionContext, GraphBuilder, GraphNode,
    Invocation, NodeBuilder, Parameters, PortKind, ProfileReport, Scope, SemanticVersion,
    ValueEnvelope,
};
use value::{ExternalRef, State, envelope, schema, to_python};

create_exception!(
    tokeiflow,
    TokeiFlowError,
    PyException,
    "Base error for the engine."
);
create_exception!(
    tokeiflow,
    GraphError,
    TokeiFlowError,
    "Invalid graph declaration."
);
create_exception!(
    tokeiflow,
    IdentityError,
    TokeiFlowError,
    "Invalid canonical value or identifier."
);
create_exception!(
    tokeiflow,
    EvaluationError,
    TokeiFlowError,
    "Request or input update failed."
);
create_exception!(
    tokeiflow,
    BlockedError,
    EvaluationError,
    "Required evidence is absent, unavailable, failed or quarantined."
);
create_exception!(
    tokeiflow,
    CallbackError,
    EvaluationError,
    "Callback or output conversion failed. See __cause__."
);
create_exception!(
    tokeiflow,
    ConflictError,
    EvaluationError,
    "Deterministic key produced incompatible evidence."
);
create_exception!(
    tokeiflow,
    CoordinatorError,
    TokeiFlowError,
    "Interactive coordinator operation failed."
);
create_exception!(
    tokeiflow,
    QueueSaturatedError,
    CoordinatorError,
    "Bounded coordinator admission queue reached capacity."
);
create_exception!(
    tokeiflow,
    RequestCancelledError,
    CoordinatorError,
    "Request was cancelled or superseded before publishing."
);
create_exception!(
    tokeiflow,
    RequestTimeoutError,
    CoordinatorError,
    "Synchronous request wait exceeded caller timeout."
);
create_exception!(
    tokeiflow,
    TransientScopeClosedError,
    CoordinatorError,
    "Transient preview scope has already been committed or discarded."
);
create_exception!(
    tokeiflow,
    ExternalError,
    TokeiFlowError,
    "External coordination failed. Nothing was submitted by the failing call."
);
create_exception!(
    tokeiflow,
    DispatchDeniedError,
    ExternalError,
    "Dispatch was refused. See details for the failed condition."
);
create_exception!(
    tokeiflow,
    TemporaryFailure,
    PyException,
    "Explicit retryable temporary failure raised from a Python computation callback."
);

thread_local! {
    static ACTIVE_CTX: RefCell<Option<ExecutionContext>> = const { RefCell::new(None) };
}

struct CtxGuard {
    previous: Option<ExecutionContext>,
}

impl CtxGuard {
    fn push(ctx: ExecutionContext) -> Self {
        let previous = ACTIVE_CTX.with(|cell| cell.borrow_mut().replace(ctx));
        Self { previous }
    }
}

impl Drop for CtxGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        ACTIVE_CTX.with(|cell| {
            *cell.borrow_mut() = previous;
        });
    }
}

/// Returns `True` if cooperative cancellation has been requested for the active callback attempt.
#[pyfunction]
fn is_cancelled() -> bool {
    ACTIVE_CTX.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(ExecutionContext::is_cancelled)
    })
}

/// Report bounded progress (`fraction` clamped to `0.0..=1.0`) from an active computation callback.
#[pyfunction]
#[pyo3(signature = (fraction, message = None))]
fn report_progress(py: Python<'_>, fraction: f32, message: Option<String>) {
    let ctx = ACTIVE_CTX.with(|cell| cell.borrow().clone());
    if let Some(ctx) = ctx {
        // Release the GIL before updating coordinator state to prevent lock-order inversion.
        py.detach(move || ctx.report_progress(fraction, message));
    }
}

// Use the core's serde format only for metadata. Values never pass through JSON.
pub(crate) fn metadata(py: Python<'_>, data: &impl Serialize) -> PyResult<Py<PyAny>> {
    let json = serde_json::to_string(data).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    Ok(py.import("json")?.call_method1("loads", (json,))?.unbind())
}

pub(crate) fn details(err: PyErr, data: impl Serialize) -> PyErr {
    Python::attach(|py| {
        let result = metadata(py, &data).and_then(|info| err.value(py).setattr("details", info));
        result.err().unwrap_or(err)
    })
}

pub(crate) fn identity_error(error: tokeiflow::IdentityError) -> PyErr {
    details(IdentityError::new_err(error.to_string()), error)
}

fn graph_error(error: tokeiflow::GraphError) -> PyErr {
    details(GraphError::new_err(error.to_string()), error)
}

pub(crate) fn eval_error(error: EvalError) -> PyErr {
    let message = error.to_string();
    let err = match error {
        EvalError::Blocked { .. } => BlockedError::new_err(message),
        EvalError::ConflictingEvidence { .. } => ConflictError::new_err(message),
        _ => EvaluationError::new_err(message),
    };
    details(err, error)
}

// The Python Engine / Coordinator owns its callables so cycles remain visible to Python's GC.
// - Synchronous M2 Engine installs a temporary strong dict for one evaluation.
// - Interactive M3 Coordinator stores a Python weakref to its functions holder so cyclic
//   references involving bound methods remain GC-collectable while background workers run.
// Never hold the mutex across a callback, conversion, exception formatting or Python finalizer.
#[derive(Default)]
struct Dispatch {
    functions: Option<Py<PyDict>>,
    failure: Option<(String, PyErr)>,
    coordinator_weak: Option<Py<PyAny>>,
}

#[derive(Clone, Default)]
struct Bridge(Arc<Mutex<Dispatch>>);

enum DispatchTarget {
    Sync(Py<PyDict>),
    Coordinator(Py<PyAny>),
    Aborted,
    Missing,
}

impl Bridge {
    fn state(&self) -> std::sync::MutexGuard<'_, Dispatch> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn acquire_target(&self, py: Python<'_>) -> DispatchTarget {
        let state = self.state();
        if let Some(functions) = &state.functions {
            if state.failure.is_some() {
                return DispatchTarget::Aborted;
            }
            return DispatchTarget::Sync(functions.clone_ref(py));
        }
        if let Some(weak) = &state.coordinator_weak {
            return DispatchTarget::Coordinator(weak.clone_ref(py));
        }
        DispatchTarget::Missing
    }

    fn invoke(
        &self,
        kind: &str,
        ports: &[String],
        inv: &Invocation<'_>,
        ctx: &ExecutionContext,
    ) -> Result<ValueEnvelope, ComputationError> {
        if ctx.is_cancelled() {
            return Err(ComputationError::Cancelled);
        }
        let _guard = CtxGuard::push(ctx.clone());
        Python::attach(|py| match self.acquire_target(py) {
            DispatchTarget::Aborted => Err(ComputationError::execution_failed(
                "aborted",
                "earlier callback failed",
            )),
            DispatchTarget::Missing => Err(ComputationError::execution_failed(
                "missing_registry",
                "no active request",
            )),
            DispatchTarget::Sync(functions) => call(py, functions.bind(py), kind, ports, inv)
                .map_err(|err| {
                    self.state().failure = Some((inv.target().node.to_string(), err));
                    ComputationError::execution_failed("python_callback", "Python callback failed")
                }),
            DispatchTarget::Coordinator(weak) => {
                let Ok(holder) = weak.call0(py) else {
                    return Err(ComputationError::Cancelled);
                };
                if holder.is_none(py) {
                    return Err(ComputationError::Cancelled);
                }
                let Ok(funcs_any) = holder.getattr(py, "functions") else {
                    return Err(ComputationError::execution_failed(
                        "missing_registry",
                        "coordinator function registry unavailable",
                    ));
                };
                let Ok(functions) = funcs_any.cast_bound::<PyDict>(py) else {
                    return Err(ComputationError::execution_failed(
                        "missing_registry",
                        "invalid coordinator function registry",
                    ));
                };
                call(py, functions, kind, ports, inv)
                    .map_err(|err| map_coordinator_callback_err(py, &err))
            }
        })
    }
}

fn extract_temporary_failure(py: Python<'_>, err: &PyErr) -> (String, String) {
    let val = err.value(py);
    let explicit_code = val
        .getattr("code")
        .ok()
        .and_then(|c| c.extract::<String>().ok())
        .filter(|s| !s.is_empty());
    let args = val
        .getattr("args")
        .ok()
        .and_then(|a| a.cast_into::<PyTuple>().ok());
    if let Some(tuple) = args {
        if tuple.len() >= 2 {
            let code = explicit_code.unwrap_or_else(|| {
                tuple
                    .get_item(0)
                    .ok()
                    .and_then(|i| i.extract::<String>().ok())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "temporary_failure".to_owned())
            });
            let msg = tuple
                .get_item(1)
                .ok()
                .and_then(|i| i.extract::<String>().ok())
                .unwrap_or_else(|| "temporary failure".to_owned());
            return (code, msg);
        }
        if tuple.len() == 1 {
            let msg = tuple
                .get_item(0)
                .ok()
                .and_then(|i| i.extract::<String>().ok())
                .unwrap_or_else(|| "temporary failure".to_owned());
            return (
                explicit_code.unwrap_or_else(|| "temporary_failure".to_owned()),
                msg,
            );
        }
    }
    (
        explicit_code.unwrap_or_else(|| "temporary_failure".to_owned()),
        "temporary failure".to_owned(),
    )
}

fn map_coordinator_callback_err(py: Python<'_>, err: &PyErr) -> ComputationError {
    if err.is_instance_of::<RequestCancelledError>(py) {
        return ComputationError::Cancelled;
    }
    if err.is_instance_of::<TemporaryFailure>(py) {
        let (code, msg) = extract_temporary_failure(py, err);
        return ComputationError::temporary_failure(code, msg);
    }
    // Redact arbitrary Python exception text so private payloads cannot leak into events/metadata.
    ComputationError::execution_failed("python_callback", "Python callback failed")
}

fn call(
    py: Python<'_>,
    functions: &Bound<'_, PyDict>,
    kind: &str,
    ports: &[String],
    inv: &Invocation<'_>,
) -> PyResult<ValueEnvelope> {
    let kwargs = PyDict::new(py);
    for port in ports {
        let input = inv
            .get_optional_envelope(port)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        let value = match input {
            Some(env) => to_python(py, env)?,
            None => py.None(),
        };
        kwargs.set_item(port, value)?;
    }
    for (name, value) in inv.parameters().iter() {
        kwargs.set_item(name, to_python(py, value)?)?;
    }
    let function = functions
        .get_item(kind)?
        .ok_or_else(|| PyRuntimeError::new_err("missing callback"))?;
    envelope(&function.call((), Some(&kwargs))?)
}

fn validate_python_graph(builder: Option<GraphBuilder>) -> PyResult<DependencyGraph> {
    let graph = builder.ok_or_else(consumed)?.build().map_err(graph_error)?;
    // Python supplies parameters and ports in the same keyword namespace.
    for node in graph.nodes() {
        if let GraphNode::Computation(comp) = node {
            for port in comp.bindings.keys() {
                if comp.parameters.get_envelope(port.as_str()).is_some() {
                    return Err(graph_error(tokeiflow::GraphError::InvalidParameter {
                        node: comp.id.clone(),
                        key: port.to_string(),
                        reason: "parameter shadows an input port".to_owned(),
                    }));
                }
            }
        }
    }
    Ok(graph)
}

#[pyclass]
struct Builder {
    inner: Option<GraphBuilder>,
    bridge: Bridge,
}

impl Builder {
    fn builder(&mut self) -> PyResult<&mut GraphBuilder> {
        self.inner.as_mut().ok_or_else(consumed)
    }
}

/// Declare everything about a computation except how it runs, and list its ports.
fn definition(
    kind: &str,
    version: (u32, u32, u32),
    inputs: BTreeMap<String, String>,
    optional: BTreeMap<String, String>,
    output: &str,
    cache: &str,
) -> PyResult<(ComputationBuilder, Vec<String>)> {
    let mut definition = ComputationDefinition::builder_with_schema(
        kind,
        SemanticVersion::new(version.0, version.1, version.2),
        schema(output)?,
    )
    .cache_policy(match cache {
        "disabled" => CachePolicy::Disabled,
        "memory" => CachePolicy::InMemory,
        "persistent" => CachePolicy::Persistent,
        "combined" => CachePolicy::Combined,
        _ => return Err(PyValueError::new_err("unknown cache policy")),
    });
    let mut ports = Vec::new();
    for (specs, requirement) in [(inputs, PortKind::Required), (optional, PortKind::Optional)] {
        for (port, ty) in specs {
            definition = definition.input_schema(port.clone(), schema(&ty)?, requirement);
            ports.push(port);
        }
    }
    Ok((definition, ports))
}

fn consumed() -> PyErr {
    PyRuntimeError::new_err("builder already consumed")
}

#[pymethods]
impl Builder {
    #[new]
    fn new(workspace: String) -> Self {
        Self {
            inner: Some(GraphBuilder::with_workspace(workspace)),
            bridge: Bridge::default(),
        }
    }

    fn add_input(&mut self, name: String, ty: &str, state: &State) -> PyResult<()> {
        self.builder()?
            .add_input_schema(name, schema(ty)?, state.0.clone());
        Ok(())
    }

    fn register(
        &mut self,
        kind: String,
        version: (u32, u32, u32),
        inputs: BTreeMap<String, String>,
        optional: BTreeMap<String, String>,
        output: &str,
        cache: &str,
    ) -> PyResult<()> {
        let (definition, ports) = definition(&kind, version, inputs, optional, output, cache)?;
        let bridge = self.bridge.clone();
        let def = definition
            .build_raw_interactive(move |inv, ctx| bridge.invoke(&kind, &ports, inv, ctx))
            .map_err(graph_error)?;
        self.builder()?.register_computation(def);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn register_external(
        &mut self,
        kind: &str,
        version: (u32, u32, u32),
        profile: &str,
        inputs: BTreeMap<String, String>,
        optional: BTreeMap<String, String>,
        output: &str,
        cache: &str,
    ) -> PyResult<()> {
        let (definition, _) = definition(kind, version, inputs, optional, output, cache)?;
        let def = definition.build_external(profile).map_err(graph_error)?;
        self.builder()?.register_computation(def);
        Ok(())
    }

    fn add_node(
        &mut self,
        name: String,
        kind: String,
        bindings: BTreeMap<String, Option<String>>,
        params: &Bound<'_, PyDict>,
        selection: String,
        scope: Option<(String, String)>,
    ) -> PyResult<()> {
        let mut node = NodeBuilder::new(name, kind).selection(selection);
        if let Some((domain, key)) = scope {
            node = node.scope(Scope::keyed(domain, key).map_err(identity_error)?);
        }
        for (port, source) in bindings {
            node = match source {
                Some(upstream) => node.bind(port, upstream),
                None => node.bind_absent(port),
            };
        }
        let mut parameters = Parameters::new();
        for (key, value) in params {
            parameters = parameters
                .with_envelope(key.extract::<String>()?, envelope(&value)?)
                .map_err(identity_error)?;
        }
        self.builder()?.add_node(node.parameters(parameters));
        Ok(())
    }

    #[pyo3(signature = (storage=None, memory_budget=None))]
    fn build(
        &mut self,
        storage: Option<&Storage>,
        memory_budget: Option<u64>,
    ) -> PyResult<NativeEngine> {
        let graph = validate_python_graph(self.inner.take())?;
        Ok(NativeEngine {
            inner: Engine::with_catalog(graph, catalog(storage, memory_budget)),
            bridge: self.bridge.clone(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        functions_weak,
        policies,
        default_policy = None,
        max_concurrency = 4,
        max_queued_jobs = 1024,
        max_event_buffer = 256,
        preview_capacity = 256,
        session_epoch = 1,
        manual_clock = false,
        storage = None,
        memory_budget = None,
        pools = None,
        fairness_aging_steps = 4,
        max_speculative_in_flight = 2,
        max_speculative_queued = 64
    ))]
    fn build_coordinator(
        &mut self,
        functions_weak: Py<PyAny>,
        policies: BTreeMap<String, NativeNodePolicy>,
        default_policy: Option<NativeNodePolicy>,
        max_concurrency: usize,
        max_queued_jobs: usize,
        max_event_buffer: usize,
        preview_capacity: usize,
        session_epoch: u64,
        manual_clock: bool,
        storage: Option<&Storage>,
        memory_budget: Option<u64>,
        pools: Option<BTreeMap<String, NativePoolConfig>>,
        fairness_aging_steps: u64,
        max_speculative_in_flight: usize,
        max_speculative_queued: usize,
    ) -> PyResult<NativeCoordinator> {
        let graph = validate_python_graph(self.inner.take())?;
        self.bridge.state().coordinator_weak = Some(functions_weak);
        NativeCoordinator::create(
            graph,
            policies,
            default_policy,
            max_concurrency,
            max_queued_jobs,
            max_event_buffer,
            preview_capacity,
            session_epoch,
            manual_clock,
            catalog(storage, memory_budget),
            pools,
            fairness_aging_steps,
            max_speculative_in_flight,
            max_speculative_queued,
        )
    }
}

pub(crate) fn options(force: &str) -> PyResult<EvalOptions> {
    match force {
        "none" => Ok(EvalOptions::incremental()),
        "target" => Ok(EvalOptions::force_target()),
        "subgraph" => Ok(EvalOptions::force_subgraph()),
        _ => Err(PyValueError::new_err(
            "force must be 'none', 'target' or 'subgraph'",
        )),
    }
}

#[pyclass]
struct NativeEngine {
    inner: Engine,
    bridge: Bridge,
}

#[pymethods]
impl NativeEngine {
    fn set_input(&mut self, node: String, state: &State) -> PyResult<u64> {
        self.inner
            .set_input_state(node, state.0.clone())
            .map(tokeiflow::Revision::get)
            .map_err(eval_error)
    }

    fn plan(&self, py: Python<'_>, target: String, force: &str) -> PyResult<Py<PyAny>> {
        metadata(
            py,
            &self
                .inner
                .plan_with(target, options(force)?)
                .map_err(eval_error)?,
        )
    }

    fn evaluate(
        &mut self,
        py: Python<'_>,
        target: String,
        force: &str,
        functions: Py<PyDict>,
    ) -> PyResult<ResultHandle> {
        let options = options(force)?;
        self.bridge.state().functions = Some(functions);
        let result = self.inner.evaluate_with(target, options);
        let dispatch = std::mem::take(&mut *self.bridge.state());
        if let Some((node, cause)) = dispatch.failure {
            if !cause.is_instance_of::<PyException>(py) {
                return Err(cause);
            }
            let err = CallbackError::new_err(format!("Python callback failed at node {node:?}"));
            err.value(py).setattr("node", node)?;
            if let Err(error) = result {
                err.value(py).setattr("details", metadata(py, &error)?)?;
            }
            err.set_cause(py, Some(cause));
            return Err(err);
        }
        result.map(ResultHandle).map_err(eval_error)
    }

    fn inspect_graph(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.inner.inspect_graph())
    }

    fn export_graph(&self) -> PyResult<String> {
        tokeiflow_inspect::export(self.inner.inspect_graph()).map_err(PyValueError::new_err)
    }

    fn export_snapshot(&self, name: String) -> PyResult<String> {
        let snapshot = self.inner.capture_snapshot(name).map_err(identity_error)?;
        tokeiflow_inspect::export_snapshot(snapshot).map_err(PyValueError::new_err)
    }

    fn start_profiling(&mut self) {
        self.inner.start_profiling();
    }

    fn profile(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.inner.profile())
    }

    fn export_profile(&self) -> PyResult<String> {
        export_profile(self.inner.profile())
    }

    fn stop_profiling(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.inner.stop_profiling())
    }

    fn inspect_catalog(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.inner.inspect_catalog())
    }

    fn provenance(&self, py: Python<'_>, node: String) -> PyResult<Py<PyAny>> {
        metadata(py, &self.inner.inspect_provenance(node))
    }

    fn invalidate(&mut self, node: String) -> PyResult<usize> {
        self.inner.invalidate_node(node).map_err(eval_error)
    }

    fn clear_catalog(&mut self) {
        self.inner.clear_catalog();
    }
}

/// Immutable result snapshot. Reading a mutable inline value returns a fresh copy.
#[pyclass(frozen, module = "tokeiflow")]
struct ResultHandle(EvaluationReport);

#[pymethods]
impl ResultHandle {
    #[getter]
    fn value(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_python(py, &self.0.value)
    }

    #[getter]
    fn artifact_id(&self) -> String {
        self.0.artifact_id.to_hex()
    }

    #[getter]
    fn equivalence_digest(&self) -> String {
        self.0.equivalence_digest.to_hex()
    }

    #[getter]
    fn computation_key(&self) -> Option<String> {
        self.0.computation_key.map(|key| key.to_hex())
    }

    #[getter]
    fn explanation(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.0.explanation)
    }
}

pub(crate) fn export_profile(profile: Option<ProfileReport>) -> PyResult<String> {
    let profile = profile.ok_or_else(|| PyValueError::new_err("profiling is off"))?;
    tokeiflow_inspect::export_profile(profile).map_err(PyValueError::new_err)
}

#[pyfunction]
fn compare_snapshots(py: Python<'_>, before: String, after: String) -> PyResult<String> {
    py.detach(move || tokeiflow_inspect::compare(before.as_bytes(), after.as_bytes(), true))
        .map_err(PyValueError::new_err)
}

#[pyfunction]
fn cli(py: Python<'_>, args: Vec<String>) -> PyResult<String> {
    py.detach(move || tokeiflow_inspect::run(args))
        .map_err(PyValueError::new_err)
}

#[pymodule(name = "_native")]
fn native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(cli, m)?)?;
    m.add_function(wrap_pyfunction!(compare_snapshots, m)?)?;
    m.add_function(wrap_pyfunction!(is_cancelled, m)?)?;
    m.add_function(wrap_pyfunction!(report_progress, m)?)?;
    m.add_class::<Builder>()?;
    m.add_class::<Storage>()?;
    m.add_class::<temporal::TemporalIndex>()?;
    m.add_class::<temporal::TemporalPlan>()?;
    m.add_class::<storage::Lease>()?;
    m.add_class::<State>()?;
    m.add_class::<ResultHandle>()?;
    m.add_class::<ExternalRef>()?;
    m.add_class::<NativePoolConfig>()?;
    m.add_class::<NativeNodePolicy>()?;
    m.add_class::<NativeTargetSnapshot>()?;
    m.add_class::<NativeRequestHandle>()?;
    m.add_class::<NativeSubscription>()?;
    m.add_class::<NativePrefetchReceipt>()?;
    m.add_class::<NativeTransientScope>()?;
    m.add_class::<NativeCoordinator>()?;
    m.add_class::<external::NativeExternalCoordinator>()?;
    m.add_class::<external::Proposal>()?;
    m.add_class::<external::NativeApproval>()?;
    let py = m.py();
    m.add("TokeiFlowError", py.get_type::<TokeiFlowError>())?;
    m.add("GraphError", py.get_type::<GraphError>())?;
    m.add("IdentityError", py.get_type::<IdentityError>())?;
    m.add("EvaluationError", py.get_type::<EvaluationError>())?;
    m.add("BlockedError", py.get_type::<BlockedError>())?;
    m.add("CallbackError", py.get_type::<CallbackError>())?;
    m.add("ConflictError", py.get_type::<ConflictError>())?;
    m.add("CoordinatorError", py.get_type::<CoordinatorError>())?;
    m.add("QueueSaturatedError", py.get_type::<QueueSaturatedError>())?;
    m.add(
        "RequestCancelledError",
        py.get_type::<RequestCancelledError>(),
    )?;
    m.add("RequestTimeoutError", py.get_type::<RequestTimeoutError>())?;
    m.add(
        "TransientScopeClosedError",
        py.get_type::<TransientScopeClosedError>(),
    )?;
    m.add("ExternalError", py.get_type::<ExternalError>())?;
    m.add("DispatchDeniedError", py.get_type::<DispatchDeniedError>())?;
    m.add("TemporaryFailure", py.get_type::<TemporaryFailure>())
}
