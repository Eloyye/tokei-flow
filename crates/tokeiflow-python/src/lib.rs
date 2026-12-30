//! Synchronous Python adapter. All decisions, identities and cache state belong to the core.
mod value;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use pyo3::exceptions::{PyException, PyRuntimeError, PyValueError};
use pyo3::types::PyDict;
use pyo3::{create_exception, prelude::*};
use serde::Serialize;
use tokeiflow::{
    CachePolicy, ComputationDefinition, ComputationError, Engine, EvalError, EvalOptions,
    EvaluationReport, GraphBuilder, GraphNode, Invocation, NodeBuilder, Parameters, PortKind,
    Scope, SemanticVersion, ValueEnvelope,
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

// Use the core's serde format only for metadata. Values never pass through JSON.
fn metadata(py: Python<'_>, data: &impl Serialize) -> PyResult<Py<PyAny>> {
    let json = serde_json::to_string(data).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    Ok(py.import("json")?.call_method1("loads", (json,))?.unbind())
}

fn details(err: PyErr, data: impl Serialize) -> PyErr {
    Python::attach(|py| {
        let result = metadata(py, &data).and_then(|info| err.value(py).setattr("details", info));
        result.err().unwrap_or(err)
    })
}

fn identity_error(error: tokeiflow::IdentityError) -> PyErr {
    details(IdentityError::new_err(error.to_string()), error)
}

fn graph_error(error: tokeiflow::GraphError) -> PyErr {
    details(GraphError::new_err(error.to_string()), error)
}

fn eval_error(error: EvalError) -> PyErr {
    let message = error.to_string();
    let err = match error {
        EvalError::Blocked { .. } => BlockedError::new_err(message),
        EvalError::ConflictingEvidence { .. } => ConflictError::new_err(message),
        _ => EvaluationError::new_err(message),
    };
    details(err, error)
}

// The Python Engine owns its callables so cycles remain visible to Python's GC.
// Install a temporary registry for one synchronous evaluation. Never hold the
// mutex across a callback, conversion, exception formatting or Python finalizer.
#[derive(Default)]
struct Dispatch {
    functions: Option<Py<PyDict>>,
    failure: Option<(String, PyErr)>,
}

#[derive(Clone, Default)]
struct Bridge(Arc<Mutex<Dispatch>>);

impl Bridge {
    fn state(&self) -> std::sync::MutexGuard<'_, Dispatch> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn invoke(
        &self,
        kind: &str,
        ports: &[String],
        inv: &Invocation<'_>,
    ) -> Result<ValueEnvelope, ComputationError> {
        Python::attach(|py| {
            let functions = {
                let state = self.state();
                if state.failure.is_some() {
                    return Err(ComputationError::execution_failed(
                        "aborted",
                        "earlier callback failed",
                    ));
                }
                state.functions.as_ref().map(|f| f.clone_ref(py))
            };
            let Some(functions) = functions else {
                return Err(ComputationError::execution_failed(
                    "missing_registry",
                    "no active request",
                ));
            };
            call(py, functions.bind(py), kind, ports, inv).map_err(|err| {
                self.state().failure = Some((inv.target().node.to_string(), err));
                ComputationError::execution_failed("python_callback", "Python callback failed")
            })
        })
    }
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
        cache: bool,
    ) -> PyResult<()> {
        let mut definition = ComputationDefinition::builder_with_schema(
            kind.clone(),
            SemanticVersion::new(version.0, version.1, version.2),
            schema(output)?,
        );
        if !cache {
            definition = definition.cache_policy(CachePolicy::Disabled);
        }
        let mut ports = Vec::new();
        for (specs, requirement) in [(inputs, PortKind::Required), (optional, PortKind::Optional)] {
            for (port, ty) in specs {
                definition = definition.input_schema(port.clone(), schema(&ty)?, requirement);
                ports.push(port);
            }
        }
        let bridge = self.bridge.clone();
        let def = definition
            .build_raw(move |inv| bridge.invoke(&kind, &ports, inv))
            .map_err(graph_error)?;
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

    fn build(&mut self) -> PyResult<NativeEngine> {
        let graph = self
            .inner
            .take()
            .ok_or_else(consumed)?
            .build()
            .map_err(graph_error)?;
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
        Ok(NativeEngine {
            inner: Engine::new(graph),
            bridge: self.bridge.clone(),
        })
    }
}

fn options(force: &str) -> PyResult<EvalOptions> {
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

#[pyfunction]
fn cli(py: Python<'_>, args: Vec<String>) -> PyResult<String> {
    py.detach(move || tokeiflow_inspect::run(args))
        .map_err(PyValueError::new_err)
}

#[pymodule(name = "_native")]
fn native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(cli, m)?)?;
    m.add_class::<Builder>()?;
    m.add_class::<State>()?;
    m.add_class::<ResultHandle>()?;
    m.add_class::<ExternalRef>()?;
    let py = m.py();
    m.add("TokeiFlowError", py.get_type::<TokeiFlowError>())?;
    m.add("GraphError", py.get_type::<GraphError>())?;
    m.add("IdentityError", py.get_type::<IdentityError>())?;
    m.add("EvaluationError", py.get_type::<EvaluationError>())?;
    m.add("BlockedError", py.get_type::<BlockedError>())?;
    m.add("CallbackError", py.get_type::<CallbackError>())?;
    m.add("ConflictError", py.get_type::<ConflictError>())
}
