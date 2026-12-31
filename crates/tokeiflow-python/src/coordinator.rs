//! Interactive Rust-to-Python coordinator, policy, pool, priority, transient scope,
//! speculative prefetch, snapshot, request, and subscription bindings (M3–M6).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use tokeiflow::{
    Catalog, Clock, Coordinator, CoordinatorConfig, CoordinatorError as CoreCoordinatorError,
    ExecutionAdapter, ExecutionPolicy, ForceMode, ManualClock, NodePolicy, PoolConfig, PoolId,
    PrefetchReceipt, PreviewRule, Priority, ReadMode, RequestHandle, RequestOptions, RetryPolicy,
    SessionEpoch, Subscription, SupersessionPolicy, SystemClock, TargetSnapshot,
    ThreadPoolExecutor, TransientScope,
};

use crate::value::{State, to_python};
use crate::{
    CoordinatorError, QueueSaturatedError, RequestCancelledError, RequestTimeoutError,
    TransientScopeClosedError, details, eval_error, export_profile, identity_error, metadata,
};

pub(crate) fn coordinator_error(error: CoreCoordinatorError) -> PyErr {
    match error {
        CoreCoordinatorError::Eval(eval) => eval_error(eval),
        CoreCoordinatorError::QueueSaturated { .. } => {
            let msg = error.to_string();
            details(QueueSaturatedError::new_err(msg), error)
        }
        CoreCoordinatorError::RequestCancelled { .. } => {
            let msg = error.to_string();
            details(RequestCancelledError::new_err(msg), error)
        }
        CoreCoordinatorError::RequestTimedOut { .. } => {
            let msg = error.to_string();
            details(RequestTimeoutError::new_err(msg), error)
        }
        CoreCoordinatorError::TransientScopeClosed { .. } => {
            let msg = error.to_string();
            details(TransientScopeClosedError::new_err(msg), error)
        }
        other => {
            let msg = other.to_string();
            details(CoordinatorError::new_err(msg), other)
        }
    }
}

pub(crate) fn parse_read_mode(mode: &str) -> PyResult<ReadMode> {
    match mode {
        "strict" => Ok(ReadMode::Strict),
        "preview" => Ok(ReadMode::Preview),
        _ => Err(PyValueError::new_err("mode must be 'strict' or 'preview'")),
    }
}

pub(crate) fn parse_force_mode(force: &str) -> PyResult<ForceMode> {
    Ok(crate::options(force)?.force)
}

pub(crate) fn parse_priority(priority: &str) -> PyResult<Priority> {
    match priority {
        "background" => Ok(Priority::Background),
        "normal" => Ok(Priority::Normal),
        "high" => Ok(Priority::High),
        "critical" => Ok(Priority::Critical),
        _ => Err(PyValueError::new_err(
            "priority must be 'background', 'normal', 'high' or 'critical'",
        )),
    }
}

pub(crate) fn parse_supersession(policy: &str) -> PyResult<SupersessionPolicy> {
    match policy {
        "cancel" | "cancel_cooperative" => Ok(SupersessionPolicy::CancelCooperative),
        "complete_for_reuse" => Ok(SupersessionPolicy::CompleteForReuse),
        _ => Err(PyValueError::new_err(
            "supersession must be 'cancel' or 'complete_for_reuse'",
        )),
    }
}

pub(crate) const fn priority_str(priority: Priority) -> &'static str {
    match priority {
        Priority::Background => "background",
        Priority::Normal => "normal",
        Priority::High => "high",
        Priority::Critical => "critical",
    }
}

pub(crate) fn request_options(
    mode: &str,
    force: &str,
    trigger_manual: bool,
    priority: Option<&str>,
) -> PyResult<RequestOptions> {
    let base = match parse_read_mode(mode)? {
        ReadMode::Strict => RequestOptions::strict(),
        ReadMode::Preview => RequestOptions::preview(),
    };
    let mut opts = base
        .force(parse_force_mode(force)?)
        .trigger_manual(trigger_manual);
    if let Some(p) = priority {
        opts = opts.priority(parse_priority(p)?);
    }
    Ok(opts)
}

/// Configuration for a named execution pool (M6, Q43).
#[pyclass(frozen, module = "tokeiflow", name = "PoolConfig", from_py_object)]
#[derive(Clone, Debug)]
pub(crate) struct NativePoolConfig(pub(crate) PoolConfig);

#[pymethods]
impl NativePoolConfig {
    #[new]
    #[pyo3(signature = (
        *,
        max_concurrency = 4,
        max_queue_size = 1024,
        fairness_aging_steps = None,
        max_speculative_concurrency = None
    ))]
    fn new(
        max_concurrency: usize,
        max_queue_size: usize,
        fairness_aging_steps: Option<u64>,
        max_speculative_concurrency: Option<usize>,
    ) -> Self {
        let mut cfg = PoolConfig::new(max_concurrency, max_queue_size);
        if let Some(steps) = fairness_aging_steps {
            cfg = cfg.fairness_aging_steps(steps);
        }
        if let Some(cap) = max_speculative_concurrency {
            cfg = cfg.max_speculative_concurrency(cap);
        }
        Self(cfg)
    }

    #[getter]
    fn max_concurrency(&self) -> usize {
        self.0.max_concurrency
    }

    #[getter]
    fn max_queue_size(&self) -> usize {
        self.0.max_queue_size
    }

    #[getter]
    fn fairness_aging_steps(&self) -> u64 {
        self.0.fairness_aging_steps
    }

    #[getter]
    fn max_speculative_concurrency(&self) -> usize {
        self.0.max_speculative_concurrency
    }

    fn __repr__(&self) -> String {
        format!("PoolConfig({:?})", self.0)
    }
}

/// Immutable per-node execution, supersession, retry, preview, pool, priority, and
/// speculative prefetch policy (M3–M6).
#[pyclass(frozen, module = "tokeiflow", name = "NodePolicy", from_py_object)]
#[derive(Clone, Debug)]
pub(crate) struct NativeNodePolicy(pub(crate) NodePolicy);

#[pymethods]
impl NativeNodePolicy {
    #[new]
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        *,
        execution = "on_demand",
        debounce_ms = None,
        supersession = "cancel",
        max_auto_retries = 0,
        retry_backoff_ms = 0,
        preview_ports = None,
        preview_on_pending = true,
        preview_on_failed = true,
        pool = "default",
        priority = "normal",
        allow_speculative = false
    ))]
    fn new(
        execution: &str,
        debounce_ms: Option<u64>,
        supersession: &str,
        max_auto_retries: u32,
        retry_backoff_ms: u64,
        preview_ports: Option<Vec<String>>,
        preview_on_pending: bool,
        preview_on_failed: bool,
        pool: &str,
        priority: &str,
        allow_speculative: bool,
    ) -> PyResult<Self> {
        let exec_policy = match execution {
            "immediate" => ExecutionPolicy::Immediate,
            "on_demand" => ExecutionPolicy::OnDemand,
            "manual" => ExecutionPolicy::Manual,
            "latest_only" => ExecutionPolicy::LatestOnly,
            "debounced" => {
                let ms = debounce_ms.ok_or_else(|| {
                    PyValueError::new_err("debounce_ms is required when execution='debounced'")
                })?;
                ExecutionPolicy::Debounced {
                    delay: Duration::from_millis(ms),
                }
            }
            _ => {
                return Err(PyValueError::new_err(
                    "execution must be 'immediate', 'on_demand', 'manual', 'latest_only' or 'debounced'",
                ));
            }
        };

        let super_policy = parse_supersession(supersession)?;

        let retry = if max_auto_retries == 0 {
            RetryPolicy::none()
        } else {
            RetryPolicy::bounded(max_auto_retries, Duration::from_millis(retry_backoff_ms))
        };

        let pool_id = PoolId::new(pool).map_err(identity_error)?;
        let parsed_priority = parse_priority(priority)?;

        let mut policy = NodePolicy::new()
            .execution(exec_policy)
            .supersession(super_policy)
            .retry(retry)
            .pool(pool_id)
            .priority(parsed_priority)
            .allow_speculative(allow_speculative);
        if let Some(ports) = preview_ports {
            let rule = PreviewRule::for_ports(ports)
                .with_on_pending(preview_on_pending)
                .with_on_failed(preview_on_failed);
            policy = policy.preview(rule);
        }
        Ok(Self(policy))
    }

    fn __repr__(&self) -> String {
        format!("NodePolicy({:?})", self.0)
    }
}

/// Immutable point-in-time snapshot of a target's freshness, work status, value, and provenance.
#[pyclass(frozen, module = "tokeiflow", name = "TargetSnapshot")]
pub(crate) struct NativeTargetSnapshot(pub(crate) TargetSnapshot);

#[pymethods]
impl NativeTargetSnapshot {
    #[getter]
    fn value(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match &self.0.value {
            Some(env) => to_python(py, env),
            None => Ok(py.None()),
        }
    }

    #[getter]
    fn freshness(&self) -> &'static str {
        match self.0.freshness {
            tokeiflow::Freshness::Current => "Current",
            tokeiflow::Freshness::Provisional => "Provisional",
            tokeiflow::Freshness::Unavailable => "Unavailable",
        }
    }

    #[getter]
    fn is_current(&self) -> bool {
        self.0.is_current()
    }

    #[getter]
    fn is_provisional(&self) -> bool {
        self.0.is_provisional()
    }

    #[getter]
    fn is_transient(&self) -> bool {
        self.0.is_transient()
    }

    #[getter]
    fn transient_scope(&self) -> Option<u64> {
        self.0.transient_scope.map(|s| s.0)
    }

    #[getter]
    fn work_status(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.0.work_status)
    }

    #[getter]
    fn generation(&self) -> u64 {
        self.0.generation.get()
    }

    #[getter]
    fn session_epoch(&self) -> u64 {
        self.0.session_epoch.get()
    }

    #[getter]
    fn snapshot_revision(&self) -> u64 {
        self.0.snapshot_revision.get()
    }

    #[getter]
    fn artifact_id(&self) -> Option<String> {
        self.0.artifact_id.map(|id| id.to_hex())
    }

    #[getter]
    fn equivalence_digest(&self) -> Option<String> {
        self.0.equivalence_digest.map(|d| d.to_hex())
    }

    #[getter]
    fn computation_key(&self) -> Option<String> {
        self.0.computation_key.map(|k| k.to_hex())
    }

    #[getter]
    fn attempt_id(&self) -> Option<u64> {
        self.0.attempt_id.map(|id| id.0)
    }

    #[getter]
    fn reused(&self) -> bool {
        self.0.reused
    }

    #[getter]
    fn provisional(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match &self.0.provisional {
            Some(info) => metadata(py, info),
            None => Ok(py.None()),
        }
    }

    #[getter]
    fn failure(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match &self.0.failure {
            Some(fail) => metadata(py, fail),
            None => Ok(py.None()),
        }
    }

    #[getter]
    fn metadata(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.0.metadata())
    }
}

/// Native handle for an in-flight coordinator request (supports sync wait and callback bridging).
#[pyclass(module = "tokeiflow")]
pub(crate) struct NativeRequestHandle(pub(crate) RequestHandle);

#[pymethods]
impl NativeRequestHandle {
    #[getter]
    fn target(&self) -> String {
        self.0.target().to_string()
    }

    #[getter]
    fn attempt_id(&self) -> Option<u64> {
        self.0.attempt_id().map(|id| id.0)
    }

    fn done(&self) -> bool {
        self.0.is_done()
    }

    #[pyo3(signature = (timeout_ms = None))]
    fn result(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<NativeTargetSnapshot> {
        let res = py.detach(|| match timeout_ms {
            Some(ms) => self.0.wait_timeout(Duration::from_millis(ms)),
            None => self.0.wait(),
        });
        res.map(NativeTargetSnapshot).map_err(coordinator_error)
    }

    fn set_priority(&self, py: Python<'_>, priority: &str) -> PyResult<bool> {
        let prio = parse_priority(priority)?;
        Ok(py.detach(|| self.0.set_priority(prio)))
    }

    fn cancel(&self, py: Python<'_>) -> bool {
        py.detach(|| self.0.cancel())
    }

    fn add_done_callback(&self, py: Python<'_>, callback: Py<PyAny>) {
        py.detach(move || {
            self.0.add_done_callback(move || {
                Python::attach(move |py| {
                    let _ = callback.call0(py);
                    drop(callback);
                });
            });
        });
    }
}

/// Native reactive subscription handle (sync polling, blocking wait, and async wake callback).
#[pyclass(module = "tokeiflow")]
pub(crate) struct NativeSubscription(pub(crate) Subscription);

#[pymethods]
impl NativeSubscription {
    #[getter]
    fn target(&self) -> String {
        self.0.target().to_string()
    }

    #[getter]
    fn mode(&self) -> &'static str {
        match self.0.read_mode() {
            ReadMode::Strict => "strict",
            ReadMode::Preview => "preview",
        }
    }

    fn set_priority(&self, py: Python<'_>, priority: &str) -> PyResult<()> {
        let prio = parse_priority(priority)?;
        py.detach(|| self.0.set_priority(prio));
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.0.is_closed()
    }

    fn snapshot(&self, py: Python<'_>) -> PyResult<NativeTargetSnapshot> {
        py.detach(|| self.0.snapshot())
            .map(NativeTargetSnapshot)
            .map_err(coordinator_error)
    }

    fn poll(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        match self.0.try_recv() {
            Some(ev) => Ok(Some(metadata(py, &ev)?)),
            None => Ok(None),
        }
    }

    #[pyo3(signature = (timeout_ms = None))]
    fn next_event(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<Option<Py<PyAny>>> {
        let ev = py.detach(|| match timeout_ms {
            Some(ms) => self.0.recv_timeout(Duration::from_millis(ms)),
            None => self.0.recv(),
        });
        match ev {
            Some(event) => Ok(Some(metadata(py, &event)?)),
            None => Ok(None),
        }
    }

    fn add_event_callback(&self, py: Python<'_>, callback: Py<PyAny>) {
        py.detach(move || {
            self.0.add_event_callback(move || {
                Python::attach(move |py| {
                    let _ = callback.call0(py);
                    drop(callback);
                });
            });
        });
    }

    fn detach(&self, py: Python<'_>) {
        py.detach(|| self.0.detach());
    }
}

/// Native receipt tracking a bounded speculative prefetch (M6, Q41).
#[pyclass(module = "tokeiflow", name = "PrefetchReceipt")]
pub(crate) struct NativePrefetchReceipt(pub(crate) PrefetchReceipt);

#[pymethods]
impl NativePrefetchReceipt {
    #[getter]
    fn id(&self) -> u64 {
        self.0.id().0
    }

    #[getter]
    fn target(&self) -> String {
        self.0.target().to_string()
    }

    #[getter]
    fn initial_status(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.0.initial_status())
    }

    #[getter]
    fn status(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let st = py.detach(|| self.0.status());
        metadata(py, &st)
    }

    #[getter]
    fn attempt_id(&self, py: Python<'_>) -> Option<u64> {
        py.detach(|| self.0.attempt_id()).map(|id| id.0)
    }

    fn cancel(&self, py: Python<'_>) -> bool {
        py.detach(|| self.0.cancel())
    }

    fn __repr__(&self) -> String {
        format!(
            "PrefetchReceipt(id={}, target={:?})",
            self.0.id().0,
            self.0.target().as_str()
        )
    }
}

/// Native handle for an isolated transient preview scope (M6, Q37, A17).
#[pyclass(module = "tokeiflow")]
pub(crate) struct NativeTransientScope(pub(crate) TransientScope);

#[pymethods]
impl NativeTransientScope {
    #[getter]
    fn id(&self) -> u64 {
        self.0.id().0
    }

    #[getter]
    fn revision(&self, py: Python<'_>) -> PyResult<u64> {
        py.detach(|| self.0.revision())
            .map(tokeiflow::Revision::get)
            .map_err(coordinator_error)
    }

    fn is_closed(&self) -> bool {
        self.0.is_closed()
    }

    fn overrides(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let ov = py
            .detach(|| self.0.overrides())
            .map_err(coordinator_error)?;
        metadata(py, &ov)
    }

    fn set_input(&self, py: Python<'_>, node: String, state: &State) -> PyResult<u64> {
        let input_state = state.0.clone();
        py.detach(move || self.0.set_input_state(node, input_state))
            .map(tokeiflow::Revision::get)
            .map_err(coordinator_error)
    }

    fn clear_override(&self, py: Python<'_>, node: String) -> PyResult<u64> {
        py.detach(move || self.0.clear_override(node))
            .map(tokeiflow::Revision::get)
            .map_err(coordinator_error)
    }

    fn status(&self, py: Python<'_>, target: String, mode: &str) -> PyResult<NativeTargetSnapshot> {
        let read_mode = parse_read_mode(mode)?;
        py.detach(move || self.0.status(target, read_mode))
            .map(NativeTargetSnapshot)
            .map_err(coordinator_error)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (target, mode, force, trigger_manual, priority = None, timeout_ms = None))]
    fn request(
        &self,
        py: Python<'_>,
        target: String,
        mode: &str,
        force: &str,
        trigger_manual: bool,
        priority: Option<&str>,
        timeout_ms: Option<u64>,
    ) -> PyResult<NativeTargetSnapshot> {
        let opts = request_options(mode, force, trigger_manual, priority)?;
        let res = py.detach(move || {
            let handle = self.0.request_async_with(target, opts)?;
            match timeout_ms {
                Some(ms) => handle.wait_timeout(Duration::from_millis(ms)),
                None => handle.wait(),
            }
        });
        res.map(NativeTargetSnapshot).map_err(coordinator_error)
    }

    #[pyo3(signature = (target, mode, force, trigger_manual, priority = None))]
    fn request_async(
        &self,
        py: Python<'_>,
        target: String,
        mode: &str,
        force: &str,
        trigger_manual: bool,
        priority: Option<&str>,
    ) -> PyResult<NativeRequestHandle> {
        let opts = request_options(mode, force, trigger_manual, priority)?;
        py.detach(move || self.0.request_async_with(target, opts))
            .map(NativeRequestHandle)
            .map_err(coordinator_error)
    }

    fn commit(&self, py: Python<'_>) -> PyResult<u64> {
        py.detach(|| self.0.commit())
            .map(tokeiflow::Revision::get)
            .map_err(coordinator_error)
    }

    fn discard(&self, py: Python<'_>) {
        py.detach(|| self.0.discard());
    }
}

/// Authoritative native interactive coordinator backed by Rust worker thread pools.
#[pyclass(module = "tokeiflow")]
pub(crate) struct NativeCoordinator {
    pub(crate) inner: Coordinator,
    manual_clock: Option<Arc<ManualClock>>,
}

impl NativeCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create(
        graph: tokeiflow::DependencyGraph,
        policies: BTreeMap<String, NativeNodePolicy>,
        default_policy: Option<NativeNodePolicy>,
        max_concurrency: usize,
        max_queued_jobs: usize,
        max_event_buffer: usize,
        preview_capacity: usize,
        session_epoch: u64,
        manual_clock: bool,
        catalog: Catalog,
        pools: Option<BTreeMap<String, NativePoolConfig>>,
        fairness_aging_steps: u64,
        max_speculative_in_flight: usize,
        max_speculative_queued: usize,
    ) -> PyResult<Self> {
        let mut config = CoordinatorConfig::new()
            .max_concurrency(max_concurrency)
            .max_queue_size(max_queued_jobs)
            .max_event_buffer(max_event_buffer)
            .max_preview_entries(preview_capacity)
            .session_epoch(SessionEpoch(session_epoch))
            .fairness_aging_steps(fairness_aging_steps)
            .max_speculative_in_flight(max_speculative_in_flight)
            .max_speculative_queued(max_speculative_queued);
        if let Some(pool_map) = pools {
            for (name, pool_cfg) in pool_map {
                let pool_id = PoolId::new(name).map_err(identity_error)?;
                config = config.pool(pool_id, pool_cfg.0);
            }
        }
        if let Some(def) = default_policy {
            config = config.default_policy(def.0);
        }
        for (node, policy) in policies {
            config = config.node_policy(node, policy.0);
        }
        config.validate().map_err(coordinator_error)?;

        let resolved = config.resolved_pools();
        let default_id = PoolId::default();
        let default_threads = resolved
            .get(&default_id)
            .map_or(config.max_concurrency, |p| p.max_concurrency);
        let default_executor: Arc<dyn ExecutionAdapter> =
            Arc::new(ThreadPoolExecutor::new(default_threads));
        let mut pool_executors: BTreeMap<PoolId, Arc<dyn ExecutionAdapter>> = BTreeMap::new();
        for (pool_id, pool_cfg) in resolved {
            if pool_id == default_id {
                pool_executors.insert(pool_id, Arc::clone(&default_executor));
            } else {
                pool_executors.insert(
                    pool_id,
                    Arc::new(ThreadPoolExecutor::new(pool_cfg.max_concurrency)),
                );
            }
        }

        let (clock, manual_ref): (Arc<dyn Clock>, Option<Arc<ManualClock>>) = if manual_clock {
            let mc = Arc::new(ManualClock::new());
            (Arc::clone(&mc) as Arc<dyn Clock>, Some(mc))
        } else {
            (Arc::new(SystemClock::new()), None)
        };
        let coord = Coordinator::with_pool_adapters(
            graph,
            catalog,
            config,
            default_executor,
            pool_executors,
            clock,
        )
        .map_err(coordinator_error)?;
        Ok(Self {
            inner: coord,
            manual_clock: manual_ref,
        })
    }
}

impl Drop for NativeCoordinator {
    fn drop(&mut self) {
        // Non-blocking shutdown prevents deadlocking worker threads waiting on the Python GIL.
        self.inner.shutdown_nonblocking();
    }
}

#[pymethods]
impl NativeCoordinator {
    #[getter]
    fn session_epoch(&self) -> u64 {
        self.inner.session_epoch().get()
    }

    #[getter]
    fn revision(&self) -> u64 {
        self.inner.revision().get()
    }

    fn generation(&self, node: String) -> PyResult<u64> {
        self.inner
            .generation(node)
            .map(tokeiflow::Generation::get)
            .map_err(coordinator_error)
    }

    fn set_input(&self, py: Python<'_>, node: String, state: &State) -> PyResult<u64> {
        let input_state = state.0.clone();
        py.detach(move || self.inner.set_input_state(node, input_state))
            .map(tokeiflow::Revision::get)
            .map_err(coordinator_error)
    }

    fn status(&self, py: Python<'_>, target: String, mode: &str) -> PyResult<NativeTargetSnapshot> {
        let read_mode = parse_read_mode(mode)?;
        py.detach(move || self.inner.status(target, read_mode))
            .map(NativeTargetSnapshot)
            .map_err(coordinator_error)
    }

    fn plan(&self, py: Python<'_>, target: String, force: &str) -> PyResult<Py<PyAny>> {
        let opts = crate::options(force)?;
        let plan = py
            .detach(move || self.inner.plan_with(target, opts))
            .map_err(coordinator_error)?;
        metadata(py, &plan)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (target, mode, force, trigger_manual, priority = None, timeout_ms = None))]
    fn request(
        &self,
        py: Python<'_>,
        target: String,
        mode: &str,
        force: &str,
        trigger_manual: bool,
        priority: Option<&str>,
        timeout_ms: Option<u64>,
    ) -> PyResult<NativeTargetSnapshot> {
        let opts = request_options(mode, force, trigger_manual, priority)?;
        let res = py.detach(move || {
            let handle = self.inner.request_async_with(target, opts)?;
            match timeout_ms {
                Some(ms) => handle.wait_timeout(Duration::from_millis(ms)),
                None => handle.wait(),
            }
        });
        res.map(NativeTargetSnapshot).map_err(coordinator_error)
    }

    #[pyo3(signature = (target, mode, force, trigger_manual, priority = None))]
    fn request_async(
        &self,
        py: Python<'_>,
        target: String,
        mode: &str,
        force: &str,
        trigger_manual: bool,
        priority: Option<&str>,
    ) -> PyResult<NativeRequestHandle> {
        let opts = request_options(mode, force, trigger_manual, priority)?;
        py.detach(move || self.inner.request_async_with(target, opts))
            .map(NativeRequestHandle)
            .map_err(coordinator_error)
    }

    #[pyo3(signature = (target, mode, priority = None))]
    fn subscribe(
        &self,
        py: Python<'_>,
        target: String,
        mode: &str,
        priority: Option<&str>,
    ) -> PyResult<NativeSubscription> {
        let read_mode = parse_read_mode(mode)?;
        let prio = priority.map(parse_priority).transpose()?;
        py.detach(move || self.inner.subscribe_with(target, read_mode, prio))
            .map(NativeSubscription)
            .map_err(coordinator_error)
    }

    fn set_target_priority(&self, py: Python<'_>, target: String, priority: &str) -> PyResult<()> {
        let prio = parse_priority(priority)?;
        py.detach(move || self.inner.set_target_priority(target, prio))
            .map_err(coordinator_error)
    }

    fn clear_target_priority(
        &self,
        py: Python<'_>,
        target: String,
    ) -> PyResult<Option<&'static str>> {
        let prev = py
            .detach(move || self.inner.clear_target_priority(target))
            .map_err(coordinator_error)?;
        Ok(prev.map(priority_str))
    }

    fn target_priority(&self, py: Python<'_>, target: String) -> PyResult<&'static str> {
        let prio = py
            .detach(move || self.inner.target_priority(target))
            .map_err(coordinator_error)?;
        Ok(priority_str(prio))
    }

    fn begin_transient_scope(&self, py: Python<'_>) -> PyResult<NativeTransientScope> {
        py.detach(|| self.inner.begin_transient_scope())
            .map(NativeTransientScope)
            .map_err(coordinator_error)
    }

    fn prefetch(&self, py: Python<'_>, target: String) -> PyResult<NativePrefetchReceipt> {
        py.detach(move || self.inner.prefetch(target))
            .map(NativePrefetchReceipt)
            .map_err(coordinator_error)
    }

    fn set_prefetch_window(
        &self,
        py: Python<'_>,
        targets: Vec<String>,
    ) -> PyResult<Vec<NativePrefetchReceipt>> {
        let receipts = py
            .detach(move || self.inner.set_prefetch_window(targets))
            .map_err(coordinator_error)?;
        Ok(receipts.into_iter().map(NativePrefetchReceipt).collect())
    }

    fn cancel_speculative_for(&self, py: Python<'_>, target: String) -> usize {
        py.detach(move || self.inner.cancel_speculative_for(target))
    }

    fn cancel_all_speculative(&self, py: Python<'_>) -> usize {
        py.detach(|| self.inner.cancel_all_speculative())
    }

    fn inspect_scheduler(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let info = py.detach(|| self.inner.inspect_scheduler());
        metadata(py, &info)
    }

    fn active_transient_scope_count(&self) -> usize {
        self.inner.active_transient_scope_count()
    }

    fn trigger(&self, py: Python<'_>, target: String) -> PyResult<NativeRequestHandle> {
        py.detach(move || self.inner.trigger(target))
            .map(NativeRequestHandle)
            .map_err(coordinator_error)
    }

    fn force_recompute(
        &self,
        py: Python<'_>,
        target: String,
        force: &str,
    ) -> PyResult<NativeRequestHandle> {
        let force_mode = parse_force_mode(force)?;
        py.detach(move || self.inner.force_recompute(target, force_mode))
            .map(NativeRequestHandle)
            .map_err(coordinator_error)
    }

    fn retry(&self, py: Python<'_>, target: String) -> PyResult<NativeRequestHandle> {
        py.detach(move || self.inner.retry(target))
            .map(NativeRequestHandle)
            .map_err(coordinator_error)
    }

    fn verify_clean(&self, py: Python<'_>, target: String) -> PyResult<Py<PyAny>> {
        let report = py
            .detach(move || self.inner.verify_clean(target))
            .map_err(coordinator_error)?;
        metadata(py, &report)
    }

    fn inspect_graph(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.inner.inspect_graph())
    }

    fn export_graph(&self) -> PyResult<String> {
        tokeiflow_inspect::export(self.inner.inspect_graph()).map_err(PyValueError::new_err)
    }

    fn export_snapshot(&self, py: Python<'_>, name: String) -> PyResult<String> {
        let snapshot = py
            .detach(move || self.inner.capture_snapshot(name))
            .map_err(identity_error)?;
        tokeiflow_inspect::export_snapshot(snapshot).map_err(PyValueError::new_err)
    }

    fn start_profiling(&self, py: Python<'_>) {
        py.detach(|| self.inner.start_profiling());
    }

    fn profile(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &py.detach(|| self.inner.profile()))
    }

    fn export_profile(&self, py: Python<'_>) -> PyResult<String> {
        export_profile(py.detach(|| self.inner.profile()))
    }

    fn stop_profiling(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &py.detach(|| self.inner.stop_profiling()))
    }

    fn inspect_catalog(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.inner.inspect_catalog())
    }

    fn inspect_previews(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.inner.inspect_previews())
    }

    fn provenance(&self, py: Python<'_>, node: String) -> PyResult<Py<PyAny>> {
        metadata(py, &self.inner.inspect_provenance(node))
    }

    fn invalidate(&self, py: Python<'_>, node: String) -> PyResult<usize> {
        py.detach(move || self.inner.invalidate_node(node))
            .map_err(coordinator_error)
    }

    fn clear_catalog(&self, py: Python<'_>) {
        py.detach(|| self.inner.clear_catalog());
    }

    fn clear_previews(&self, py: Python<'_>) {
        py.detach(|| self.inner.clear_previews());
    }

    fn active_attempt_count(&self) -> usize {
        self.inner.active_attempt_count()
    }

    fn subscription_count(&self) -> usize {
        self.inner.subscription_count()
    }

    fn poll_timers(&self, py: Python<'_>) -> usize {
        py.detach(|| self.inner.poll_timers())
    }

    fn advance_clock_ms(&self, ms: u64) -> PyResult<()> {
        let Some(clock) = &self.manual_clock else {
            return Err(PyValueError::new_err(
                "advance_clock_ms is only available when manual_clock=True",
            ));
        };
        clock.advance(Duration::from_millis(ms));
        Ok(())
    }

    fn shutdown(&self, py: Python<'_>) {
        py.detach(|| self.inner.shutdown());
    }
}
