//! Host execution adapter contract, cooperative cancellation, progress reporting,
//! built-in safe worker pool, and deterministic manual executor (M3).

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::computation::{ComputationDefinition, Invocation, Parameters, ResolvedPortValue, Scope};
use crate::error::ComputationError;
use crate::id::{AttemptId, ComputationKey, NodeId, PoolId, PortName, TargetId};
use crate::policy::Priority;
use crate::value::ValueEnvelope;

/// Cooperative cancellation token shared between the coordinator and an executing worker.
#[derive(Clone, Debug, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
}

impl CancellationToken {
    /// Create a new uncancelled token.
    pub fn new() -> Self {
        Self::default()
    }

    /// Signal cooperative cancellation. Idempotent.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    /// Returns `true` once cancellation has been signaled.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

/// Callback sink for bounded, non-blocking worker progress reports.
type ProgressCallback = Arc<dyn Fn(f32, Option<String>) + Send + Sync>;

/// Non-blocking progress reporter passed to cooperative computations.
#[derive(Clone, Default)]
pub struct ProgressReporter {
    callback: Option<ProgressCallback>,
}

impl fmt::Debug for ProgressReporter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProgressReporter")
            .field("active", &self.callback.is_some())
            .finish()
    }
}

impl ProgressReporter {
    /// Create a no-op reporter (used for detached/synchronous evaluation).
    pub fn detached() -> Self {
        Self { callback: None }
    }

    /// Create a reporter backed by a coordinator callback.
    pub(crate) fn new(callback: ProgressCallback) -> Self {
        Self {
            callback: Some(callback),
        }
    }

    /// Report bounded progress (`fraction` clamped to `0.0..=1.0`; `NaN` is ignored).
    pub fn report(&self, fraction: f32, message: Option<String>) {
        if !fraction.is_finite() {
            return;
        }
        let clamped = fraction.clamp(0.0, 1.0);
        if let Some(cb) = &self.callback {
            cb(clamped, message);
        }
    }
}

/// Read-only execution context provided to interactive/cooperative computations.
#[derive(Clone, Debug)]
pub struct ExecutionContext {
    attempt_id: AttemptId,
    target: TargetId,
    is_provisional: bool,
    is_transient: bool,
    is_speculative: bool,
    pool: PoolId,
    priority: Priority,
    cancellation: CancellationToken,
    progress: ProgressReporter,
}

impl ExecutionContext {
    /// Construct a new [`ExecutionContext`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        attempt_id: AttemptId,
        target: TargetId,
        is_provisional: bool,
        is_transient: bool,
        is_speculative: bool,
        pool: PoolId,
        priority: Priority,
        cancellation: CancellationToken,
        progress: ProgressReporter,
    ) -> Self {
        Self {
            attempt_id,
            target,
            is_provisional,
            is_transient,
            is_speculative,
            pool,
            priority,
            cancellation,
            progress,
        }
    }

    /// Detached context for synchronous M1 `Engine` or clean-run oracle execution.
    pub(crate) fn detached(target: TargetId) -> Self {
        Self {
            attempt_id: AttemptId(0),
            target,
            is_provisional: false,
            is_transient: false,
            is_speculative: false,
            pool: PoolId::default(),
            priority: Priority::Normal,
            cancellation: CancellationToken::new(),
            progress: ProgressReporter::detached(),
        }
    }

    /// Unique [`AttemptId`] of this execution try.
    pub const fn attempt_id(&self) -> AttemptId {
        self.attempt_id
    }

    /// Logical [`TargetId`] being computed.
    pub fn target(&self) -> &TargetId {
        &self.target
    }

    /// Whether this execution is computing a marked provisional preview.
    pub const fn is_provisional(&self) -> bool {
        self.is_provisional
    }

    /// Whether this execution belongs to an uncommitted transient preview scope (M6).
    pub const fn is_transient(&self) -> bool {
        self.is_transient
    }

    /// Whether this execution was admitted as low-priority speculative prefetch (M6).
    pub const fn is_speculative(&self) -> bool {
        self.is_speculative
    }

    /// Execution pool running this attempt (M6).
    pub fn pool(&self) -> &PoolId {
        &self.pool
    }

    /// Effective demand priority at dispatch time (M6).
    pub const fn priority(&self) -> Priority {
        self.priority
    }

    /// Check whether cooperative cancellation has been requested for this attempt.
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    /// Borrow the underlying [`CancellationToken`].
    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.cancellation
    }

    /// Emit a bounded progress notification (`fraction` clamped to `0.0..=1.0`).
    pub fn report_progress(&self, fraction: f32, message: Option<String>) {
        self.progress.report(fraction, message);
    }
}

/// Terminal outcome returned by a worker executing an [`ExecutionJob`].
#[derive(Clone, Debug)]
pub enum ExecutionOutcome {
    /// Computation succeeded with a candidate output envelope.
    Completed(ValueEnvelope),
    /// Computation returned a structured failure.
    Failed(ComputationError),
    /// Execution observed cooperative cancellation before finishing.
    Cancelled,
}

/// Self-contained unit of computation work handed to an [`ExecutionAdapter`].
///
/// Carries immutable snapshotted inputs so workers execute concurrently without
/// holding any coordinator lock (RFC 0001 §5).
pub struct ExecutionJob {
    attempt_id: AttemptId,
    node_id: NodeId,
    target: TargetId,
    scope: Scope,
    parameters: Parameters,
    inputs: BTreeMap<PortName, ResolvedPortValue>,
    definition: ComputationDefinition,
    computation_key: ComputationKey,
    is_provisional: bool,
    is_transient: bool,
    is_speculative: bool,
    pool: PoolId,
    priority: Priority,
    cancellation: CancellationToken,
    progress: ProgressReporter,
}

impl fmt::Debug for ExecutionJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecutionJob")
            .field("attempt_id", &self.attempt_id)
            .field("node_id", &self.node_id)
            .field("pool", &self.pool)
            .field("priority", &self.priority)
            .field("computation_key", &self.computation_key)
            .field("is_provisional", &self.is_provisional)
            .field("is_transient", &self.is_transient)
            .field("is_speculative", &self.is_speculative)
            .field("cancelled", &self.cancellation.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl ExecutionJob {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        attempt_id: AttemptId,
        node_id: NodeId,
        target: TargetId,
        scope: Scope,
        parameters: Parameters,
        inputs: BTreeMap<PortName, ResolvedPortValue>,
        definition: ComputationDefinition,
        computation_key: ComputationKey,
        is_provisional: bool,
        is_transient: bool,
        is_speculative: bool,
        pool: PoolId,
        priority: Priority,
        cancellation: CancellationToken,
        progress: ProgressReporter,
    ) -> Self {
        Self {
            attempt_id,
            node_id,
            target,
            scope,
            parameters,
            inputs,
            definition,
            computation_key,
            is_provisional,
            is_transient,
            is_speculative,
            pool,
            priority,
            cancellation,
            progress,
        }
    }

    pub(crate) fn update_dispatch_metadata(&mut self, priority: Priority, is_speculative: bool) {
        self.priority = priority;
        self.is_speculative = is_speculative;
    }

    /// Unique [`AttemptId`] allocated by the coordinator.
    pub const fn attempt_id(&self) -> AttemptId {
        self.attempt_id
    }

    /// Node identifier being computed.
    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    /// Logical [`TargetId`].
    pub fn target(&self) -> &TargetId {
        &self.target
    }

    /// Semantic [`ComputationKey`] (or provisional key when `is_provisional()` is `true`).
    pub const fn computation_key(&self) -> ComputationKey {
        self.computation_key
    }

    /// Whether this job is computing a marked provisional preview.
    pub const fn is_provisional(&self) -> bool {
        self.is_provisional
    }

    /// Whether this job belongs to an uncommitted transient preview scope (M6).
    pub const fn is_transient(&self) -> bool {
        self.is_transient
    }

    /// Whether this job was dispatched as low-priority speculative prefetch (M6).
    pub const fn is_speculative(&self) -> bool {
        self.is_speculative
    }

    /// Named execution pool admitting this job (M6).
    pub fn pool(&self) -> &PoolId {
        &self.pool
    }

    /// Effective demand priority at dispatch time (M6).
    pub const fn priority(&self) -> Priority {
        self.priority
    }

    /// Whether cooperative cancellation has already been signaled.
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    /// Borrow the cooperative [`CancellationToken`].
    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }

    /// Emit a progress update for this attempt.
    pub fn report_progress(&self, fraction: f32, message: Option<String>) {
        self.progress.report(fraction, message);
    }

    /// Execute the registered computation synchronously on the caller's worker thread.
    pub fn run(self) -> ExecutionOutcome {
        if self.cancellation.is_cancelled() {
            return ExecutionOutcome::Cancelled;
        }
        let invocation = Invocation::new(&self.target, &self.scope, &self.parameters, &self.inputs);
        let ctx = ExecutionContext::new(
            self.attempt_id,
            self.target.clone(),
            self.is_provisional,
            self.is_transient,
            self.is_speculative,
            self.pool,
            self.priority,
            self.cancellation.clone(),
            self.progress.clone(),
        );
        match self.definition.invoke_with_context(&invocation, &ctx) {
            Ok(env) => ExecutionOutcome::Completed(env),
            Err(ComputationError::Cancelled) => ExecutionOutcome::Cancelled,
            Err(err) => ExecutionOutcome::Failed(err),
        }
    }
}

/// Callback invoked once by the host [`ExecutionAdapter`] when an [`ExecutionJob`] finishes.
pub struct CompletionSink {
    attempt_id: AttemptId,
    callback: Box<dyn FnOnce(ExecutionOutcome) + Send + 'static>,
}

impl fmt::Debug for CompletionSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompletionSink")
            .field("attempt_id", &self.attempt_id)
            .finish_non_exhaustive()
    }
}

impl CompletionSink {
    pub(crate) fn new(
        attempt_id: AttemptId,
        callback: impl FnOnce(ExecutionOutcome) + Send + 'static,
    ) -> Self {
        Self {
            attempt_id,
            callback: Box::new(callback),
        }
    }

    /// Attempt identity bound to this completion sink.
    pub const fn attempt_id(&self) -> AttemptId {
        self.attempt_id
    }

    /// Deliver `outcome` back to the coordinator under the original [`AttemptId`].
    pub fn complete(self, outcome: ExecutionOutcome) {
        (self.callback)(outcome);
    }
}

/// Host execution adapter boundary (RFC 0001 §3).
///
/// The coordinator never holds its state lock while calling [`ExecutionAdapter::submit`],
/// allowing host workers to execute concurrently on thread pools, dedicated workers,
/// or deterministic test harnesses.
pub trait ExecutionAdapter: fmt::Debug + Send + Sync + 'static {
    /// Admit `job` for execution; invoke `completion.complete(...)` when finished.
    fn submit(&self, job: ExecutionJob, completion: CompletionSink) -> Result<(), String>;

    /// Signal worker threads to stop accepting work (optional; default no-op).
    fn shutdown(&self) {}

    /// Non-blocking shutdown variant for FFI destructors that cannot join while holding a host lock.
    fn detach_shutdown(&self) {
        self.shutdown();
    }
}

struct PoolQueue {
    jobs: VecDeque<(ExecutionJob, CompletionSink)>,
    closed: bool,
}

/// Built-in, safe-Rust bounded worker thread pool implementing [`ExecutionAdapter`].
pub struct ThreadPoolExecutor {
    queue: Arc<(Mutex<PoolQueue>, Condvar)>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl fmt::Debug for ThreadPoolExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len();
        f.debug_struct("ThreadPoolExecutor")
            .field("worker_threads", &count)
            .finish_non_exhaustive()
    }
}

impl ThreadPoolExecutor {
    /// Spawn a worker pool with `threads` worker threads (clamped to at least 1).
    pub fn new(threads: usize) -> Self {
        let threads = threads.max(1);
        let queue = Arc::new((
            Mutex::new(PoolQueue {
                jobs: VecDeque::new(),
                closed: false,
            }),
            Condvar::new(),
        ));

        let mut workers = Vec::with_capacity(threads);
        for index in 0..threads {
            let shared = Arc::clone(&queue);
            let builder = thread::Builder::new().name(format!("tokeiflow-worker-{index}"));
            let spawn_res = builder.spawn(move || worker_loop(&shared));
            if let Ok(handle) = spawn_res {
                workers.push(handle);
            }
        }
        // Fallback: if OS naming failed, ensure at least one worker exists.
        if workers.is_empty() {
            let shared = Arc::clone(&queue);
            workers.push(thread::spawn(move || worker_loop(&shared)));
        }

        Self {
            queue,
            workers: Mutex::new(workers),
        }
    }

    /// Close the worker queue without blocking on thread join.
    pub fn signal_shutdown(&self) {
        let (lock, cv) = &*self.queue;
        let mut guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.closed = true;
        let dropped: Vec<_> = guard.jobs.drain(..).collect();
        cv.notify_all();
        drop(guard);
        for (_, sink) in dropped {
            sink.complete(ExecutionOutcome::Cancelled);
        }
    }

    /// Close the pool and wait for all worker threads to finish cleanly.
    pub fn shutdown_and_join(&self) {
        self.signal_shutdown();
        let handles: Vec<_> = {
            let mut guard = self
                .workers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        let current = thread::current().id();
        for handle in handles {
            if handle.thread().id() != current {
                let _ = handle.join();
            }
        }
    }
}

impl Drop for ThreadPoolExecutor {
    fn drop(&mut self) {
        self.shutdown_and_join();
    }
}

impl ExecutionAdapter for ThreadPoolExecutor {
    fn submit(&self, job: ExecutionJob, completion: CompletionSink) -> Result<(), String> {
        let (lock, cv) = &*self.queue;
        let mut guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.closed {
            return Err("thread pool executor has shut down".to_owned());
        }
        guard.jobs.push_back((job, completion));
        cv.notify_one();
        Ok(())
    }

    fn shutdown(&self) {
        self.shutdown_and_join();
    }

    fn detach_shutdown(&self) {
        self.signal_shutdown();
        let mut guard = self
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.clear();
    }
}

fn worker_loop(shared: &(Mutex<PoolQueue>, Condvar)) {
    let (lock, cv) = shared;
    loop {
        let task = {
            let mut guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            loop {
                if let Some(item) = guard.jobs.pop_front() {
                    break Some(item);
                }
                if guard.closed {
                    break None;
                }
                guard = cv
                    .wait(guard)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        };
        let Some((job, sink)) = task else {
            return;
        };
        let outcome = job.run();
        sink.complete(outcome);
    }
}

/// Summary metadata for a job held inside [`ManualExecutor`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct PendingJobInfo {
    /// Attempt identifier of the held job.
    pub attempt_id: AttemptId,
    /// Node identifier being computed.
    pub node_id: NodeId,
    /// Named execution pool admitting this job (M6).
    pub pool: PoolId,
    /// Effective demand priority at dispatch time (M6).
    pub priority: Priority,
    /// Semantic (or provisional) computation key.
    pub computation_key: ComputationKey,
    /// Whether this job is computing a provisional preview.
    pub is_provisional: bool,
    /// Whether this job belongs to an uncommitted transient preview scope (M6).
    pub is_transient: bool,
    /// Whether this job was dispatched as low-priority speculative prefetch (M6).
    pub is_speculative: bool,
    /// Whether cooperative cancellation has been signaled on this job.
    pub is_cancelled: bool,
}

/// Deterministic, manually stepped [`ExecutionAdapter`] for controlled interleavings,
/// out-of-order completions, held solves, and race-free testing without sleeps.
#[derive(Default)]
pub struct ManualExecutor {
    inner: Mutex<VecDeque<(ExecutionJob, CompletionSink)>>,
    cv: Condvar,
}

impl fmt::Debug for ManualExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManualExecutor")
            .field("pending", &self.pending_count())
            .finish()
    }
}

impl ManualExecutor {
    /// Create a new [`ManualExecutor`].
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Number of currently held jobs waiting to be stepped.
    pub fn pending_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Inspect metadata for all currently held jobs in FIFO order.
    pub fn pending_jobs(&self) -> Vec<PendingJobInfo> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(job, _)| PendingJobInfo {
                attempt_id: job.attempt_id(),
                node_id: job.node_id().clone(),
                pool: job.pool().clone(),
                priority: job.priority(),
                computation_key: job.computation_key(),
                is_provisional: job.is_provisional(),
                is_transient: job.is_transient(),
                is_speculative: job.is_speculative(),
                is_cancelled: job.is_cancelled(),
            })
            .collect()
    }

    /// Block until at least `min_count` jobs are held, or `timeout` elapses.
    pub fn wait_for_pending(&self, min_count: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while guard.len() < min_count {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            let (next, wait_res) = self
                .cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = next;
            if wait_res.timed_out() && guard.len() < min_count {
                return false;
            }
        }
        true
    }

    /// Execute and complete the oldest held job, returning its [`AttemptId`].
    pub fn run_next(&self) -> Option<AttemptId> {
        let (job, sink) = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front()?;
        let id = job.attempt_id();
        let outcome = job.run();
        sink.complete(outcome);
        Some(id)
    }

    /// Execute and complete a specific held job by [`AttemptId`] (supporting out-of-order completion).
    pub fn run_attempt(&self, attempt_id: AttemptId) -> bool {
        let item = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .iter()
                .position(|(job, _)| job.attempt_id() == attempt_id)
                .and_then(|pos| guard.remove(pos))
        };
        let Some((job, sink)) = item else {
            return false;
        };
        let outcome = job.run();
        sink.complete(outcome);
        true
    }

    /// Complete a specific held job with an explicit synthetic [`ExecutionOutcome`]
    /// (for example, simulating a worker that ignores cancellation and returns a stale result).
    pub fn complete_attempt(&self, attempt_id: AttemptId, outcome: ExecutionOutcome) -> bool {
        let item = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .iter()
                .position(|(job, _)| job.attempt_id() == attempt_id)
                .and_then(|pos| guard.remove(pos))
        };
        let Some((_job, sink)) = item else {
            return false;
        };
        sink.complete(outcome);
        true
    }

    /// Report progress on a currently held job without completing it.
    pub fn report_progress(
        &self,
        attempt_id: AttemptId,
        fraction: f32,
        message: Option<String>,
    ) -> bool {
        let reporter = {
            let guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .iter()
                .find(|(job, _)| job.attempt_id() == attempt_id)
                .map(|(job, _)| job.progress.clone())
        };
        if let Some(rep) = reporter {
            rep.report(fraction, message);
            true
        } else {
            false
        }
    }

    /// Drain and run all currently held jobs in FIFO order, returning how many ran.
    pub fn run_all(&self) -> usize {
        let mut ran = 0usize;
        while self.run_next().is_some() {
            ran += 1;
        }
        ran
    }
}

impl ExecutionAdapter for ManualExecutor {
    fn submit(&self, job: ExecutionJob, completion: CompletionSink) -> Result<(), String> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.push_back((job, completion));
        self.cv.notify_all();
        Ok(())
    }

    fn shutdown(&self) {
        let dropped: Vec<_> = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.drain(..).collect()
        };
        for (_, sink) in dropped {
            sink.complete(ExecutionOutcome::Cancelled);
        }
    }
}
