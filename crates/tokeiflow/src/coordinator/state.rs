//! Internal authoritative state machine and lock-free outbound action runner for [`super::Coordinator`].

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::task::Waker;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::catalog::{Catalog, CatalogEntry, CatalogSlot, DependencyEvidence, EvidenceOrigin};
use crate::clock::Clock;
use crate::computation::{CachePolicy, ComputationDefinition, PortKind, ResolvedPortValue, Scope};
use crate::decision::{
    AggregateReadiness, EdgePropagation, EdgePropagationInput, M6RetentionDecision,
    M6RetentionInput, PortReadiness, PortUpstreamOutcome, PreviewEligibility,
    PreviewEligibilityInput, PublicationCheckInput, PublicationDecision, RetryCheckInput,
    RetryDecision, ReuseCheckOutcome, aggregate_node_readiness, evaluate_cache_reuse,
    evaluate_edge_propagation, evaluate_m6_retention, evaluate_port_readiness,
    evaluate_preview_eligibility, evaluate_publication_authority, evaluate_retry_eligibility,
};
use crate::engine::{
    Engine, NodeBinding, build_reuse_check_input, computation_error_to_failure,
    compute_computation_key, compute_provisional_key, conflict_block_reasons,
    determine_reuse_source, external_result_required, needs_provenance_repair, should_force_node,
    validate_output,
};
use crate::error::{ComputationError, CoordinatorError, EvalError};
use crate::executor::{
    CancellationToken, CompletionSink, ExecutionAdapter, ExecutionJob, ExecutionOutcome,
    ProgressReporter,
};
use crate::explain::{BlockReason, ExternalStatus, ForceMode, PrunedEdge, ReuseSource};
use crate::graph::{ComputationNode, DependencyGraph, GraphNode, PortBinding};
use crate::id::{
    ArtifactId, AttemptId, ComputationKey, EquivalenceDigest, ExecutionProfile, Generation, NodeId,
    PoolId, PortName, PrefetchId, RequestId, Revision, SessionEpoch, SubscriptionId,
    TransientScopeId, WorkspaceId,
};
use crate::input::{FailureInfo, InputState, UnavailabilityReason};
use crate::policy::{
    CoordinatorConfig, ExecutionPolicy, NodePolicy, PoolConfig, PreviewPolicy, PreviewRule,
    Priority, ReadMode, SupersessionPolicy,
};
use crate::preview::{PreviewCache, PreviewEntry};
use crate::profile::{AttemptTiming, RunEnd};
use crate::value::{
    EquivalenceContract, EquivalenceContractDescriptor, ValueEnvelope, ValueSchema,
};

use super::types::{
    ActualInputRef, CoordinatorEvent, DesiredInput, EventKind, Freshness, PrefetchStatus,
    ProvisionalInfo, ProvisionalReason, StrictReadStatus, TargetSnapshot, WorkStatus,
};

#[derive(Clone, Debug)]
pub(super) struct LastGoodEvidence {
    pub(super) workspace: WorkspaceId,
    pub(super) scope: Scope,
    pub(super) schema: ValueSchema,
    pub(super) value: ValueEnvelope,
    pub(super) artifact_id: ArtifactId,
    pub(super) equivalence_digest: EquivalenceDigest,
    pub(super) equivalence_contract: EquivalenceContractDescriptor,
    pub(super) source_revision: Revision,
    pub(super) computation_key: Option<ComputationKey>,
}

#[derive(Clone, Debug)]
pub(super) struct PublishedCurrent {
    pub(super) generation: Generation,
    pub(super) attempt_id: Option<AttemptId>,
    pub(super) computation_key: Option<ComputationKey>,
    pub(super) artifact_id: ArtifactId,
    pub(super) equivalence_digest: EquivalenceDigest,
    pub(super) value: ValueEnvelope,
    pub(super) pruned_edges: Vec<PrunedEdge>,
}

#[derive(Clone, Debug)]
pub(super) struct PublishedProvisional {
    pub(super) provisional_key: ComputationKey,
    pub(super) attempt_id: AttemptId,
    pub(super) artifact_id: ArtifactId,
    pub(super) equivalence_digest: EquivalenceDigest,
    pub(super) value: ValueEnvelope,
}

#[derive(Clone, Debug)]
pub(super) struct LatchedFailure {
    pub(super) failure: FailureInfo,
    pub(super) auto_retries_used: u32,
}

/// Last reported state of an external submission for one key (M7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ExternalState {
    /// A submission exists and its result has not been published here.
    Submitted(ExternalStatus),
    /// The most recent submission ended without a usable result.
    Failed(FailureInfo),
}

#[derive(Clone, Debug)]
pub(super) struct TargetRuntime {
    pub(super) generation: Generation,
    pub(super) active_strict_attempt: Option<AttemptId>,
    pub(super) active_provisional_attempt: Option<AttemptId>,
    pub(super) latest_only_pending: bool,
    pub(super) last_output_equivalent: bool,
    pub(super) debounce_deadline: Option<Duration>,
    pub(super) retry_backoff_deadline: Option<Duration>,
    pub(super) manual_triggered_gen: Option<Generation>,
    pub(super) last_published: Option<PublishedCurrent>,
    pub(super) last_provisional: Option<PublishedProvisional>,
}

impl Default for TargetRuntime {
    fn default() -> Self {
        Self {
            generation: Generation(1),
            active_strict_attempt: None,
            active_provisional_attempt: None,
            latest_only_pending: false,
            last_output_equivalent: false,
            debounce_deadline: None,
            retry_backoff_deadline: None,
            manual_triggered_gen: None,
            last_published: None,
            last_provisional: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AttemptKind {
    Strict { needs_repair: bool },
    Provisional,
    Transient { scope_id: TransientScopeId },
}

impl AttemptKind {
    pub(super) const fn is_provisional(self) -> bool {
        matches!(self, Self::Provisional | Self::Transient { .. })
    }

    pub(super) const fn is_transient(self) -> bool {
        matches!(self, Self::Transient { .. })
    }

    pub(super) const fn transient_scope(self) -> Option<TransientScopeId> {
        match self {
            Self::Transient { scope_id } => Some(scope_id),
            Self::Strict { .. } | Self::Provisional => None,
        }
    }

    pub(super) const fn needs_repair(self) -> bool {
        matches!(self, Self::Strict { needs_repair: true })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AttemptAuthority {
    Active,
    Superseded,
    Cancelled,
}

impl AttemptAuthority {
    pub(super) const fn is_cancelled(self) -> bool {
        matches!(self, Self::Cancelled)
    }

    pub(super) const fn is_superseded(self) -> bool {
        matches!(self, Self::Superseded | Self::Cancelled)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AttemptLifecycle {
    Queued,
    Running,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ConsumerRef {
    Request(RequestId),
    Subscription(SubscriptionId),
    Speculative(PrefetchId),
}

#[derive(Debug)]
pub(super) struct ActiveAttempt {
    pub(super) attempt_id: AttemptId,
    pub(super) node_id: NodeId,
    pub(super) workspace: WorkspaceId,
    pub(super) pool: PoolId,
    pub(super) computation_key: ComputationKey,
    pub(super) origin_epoch: SessionEpoch,
    pub(super) origin_generation: Generation,
    pub(super) kind: AttemptKind,
    pub(super) is_speculative: bool,
    pub(super) authority: AttemptAuthority,
    pub(super) supersession: SupersessionPolicy,
    pub(super) dependencies: BTreeMap<PortName, DependencyEvidence>,
    pub(super) provisional_info: Option<ProvisionalInfo>,
    pub(super) cancellation: CancellationToken,
    pub(super) lifecycle: AttemptLifecycle,
    pub(super) progress: Option<f32>,
    pub(super) progress_message: Option<String>,
    pub(super) consumers: BTreeSet<ConsumerRef>,
    pub(super) dependent_targets: BTreeSet<NodeId>,
    pub(super) prior_binding: Option<NodeBinding>,
    pub(super) origin: EvidenceOrigin,
    /// Set only for attempts admitted while profiling is on (M8).
    pub(super) timing: Option<AttemptTiming>,
}

pub(super) struct QueuedJob {
    pub(super) attempt_id: AttemptId,
    pub(super) enqueue_seq: u64,
    pub(super) enqueued_at_dispatch: u64,
    pub(super) job: ExecutionJob,
}

impl fmt::Debug for QueuedJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueuedJob")
            .field("attempt_id", &self.attempt_id)
            .field("enqueue_seq", &self.enqueue_seq)
            .finish_non_exhaustive()
    }
}

pub(super) struct PoolRuntime {
    pub(super) config: PoolConfig,
    pub(super) ready_queue: Vec<QueuedJob>,
    pub(super) running_count: usize,
    pub(super) speculative_running_count: usize,
    pub(super) dispatch_seq: u64,
    pub(super) speculative_evicted: u64,
}

impl PoolRuntime {
    pub(super) fn new(config: PoolConfig) -> Self {
        Self {
            config,
            ready_queue: Vec::new(),
            running_count: 0,
            speculative_running_count: 0,
            dispatch_seq: 0,
            speculative_evicted: 0,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct ActivePrefetch {
    pub(super) id: PrefetchId,
    pub(super) target: NodeId,
    pub(super) status: PrefetchStatus,
    pub(super) attempt_id: Option<AttemptId>,
}

#[derive(Clone, Debug)]
pub(super) struct PublishedTransient {
    pub(super) generation: Generation,
    pub(super) provisional_key: ComputationKey,
    pub(super) attempt_id: AttemptId,
    pub(super) artifact_id: ArtifactId,
    pub(super) equivalence_digest: EquivalenceDigest,
    pub(super) equivalence_contract: EquivalenceContractDescriptor,
    pub(super) value: ValueEnvelope,
}

#[derive(Clone, Debug)]
pub(super) struct TransientScopeState {
    pub(super) id: TransientScopeId,
    pub(super) overrides: BTreeMap<NodeId, InputState<ValueEnvelope>>,
    pub(super) revision: Revision,
    pub(super) generation: Generation,
    pub(super) last_results: BTreeMap<NodeId, PublishedTransient>,
    pub(super) latest_only_pending: BTreeSet<NodeId>,
    pub(super) closed: bool,
}

impl TransientScopeState {
    pub(super) fn new(id: TransientScopeId, base_revision: Revision) -> Self {
        Self {
            id,
            overrides: BTreeMap::new(),
            revision: base_revision,
            generation: Generation(1),
            last_results: BTreeMap::new(),
            latest_only_pending: BTreeSet::new(),
            closed: false,
        }
    }
}

pub(super) struct RequestSlotInner {
    pub(super) result: Option<Result<TargetSnapshot, CoordinatorError>>,
    pub(super) attempt_id: Option<AttemptId>,
    pub(super) waker: Option<Waker>,
    pub(super) done_callbacks: Vec<Box<dyn FnOnce() + Send + 'static>>,
}

pub(super) struct RequestSlot {
    pub(super) inner: Mutex<RequestSlotInner>,
    pub(super) cv: Condvar,
}

impl fmt::Debug for RequestSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f.debug_struct("RequestSlot")
            .field("done", &guard.result.is_some())
            .field("attempt_id", &guard.attempt_id)
            .finish_non_exhaustive()
    }
}

impl RequestSlot {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(RequestSlotInner {
                result: None,
                attempt_id: None,
                waker: None,
                done_callbacks: Vec::new(),
            }),
            cv: Condvar::new(),
        })
    }

    pub(super) fn set_attempt_id(&self, id: AttemptId) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.attempt_id = Some(id);
    }

    pub(super) fn resolve(&self, outcome: Result<TargetSnapshot, CoordinatorError>) {
        let (waker, callbacks) = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.result.is_some() {
                return;
            }
            guard.result = Some(outcome);
            self.cv.notify_all();
            (
                guard.waker.take(),
                std::mem::take(&mut guard.done_callbacks),
            )
        };
        if let Some(w) = waker {
            w.wake();
        }
        for cb in callbacks {
            cb();
        }
    }
}

pub(super) struct ActiveRequest {
    pub(super) id: RequestId,
    pub(super) target: NodeId,
    pub(super) mode: ReadMode,
    pub(super) generation: Generation,
    pub(super) force: ForceMode,
    /// Work this request already forced. Each key is forced once, not on every upstream event.
    pub(super) forced: BTreeSet<(NodeId, ComputationKey)>,
    pub(super) trigger_manual: bool,
    pub(super) priority: Option<Priority>,
    pub(super) transient_scope: Option<TransientScopeId>,
    pub(super) slot: Arc<RequestSlot>,
}

pub(super) struct SubscriptionInboxInner {
    pub(super) events: VecDeque<CoordinatorEvent>,
    pub(super) max_buffer: usize,
    pub(super) lagged: u64,
    pub(super) closed: bool,
    pub(super) waker: Option<Waker>,
    pub(super) event_callbacks: Vec<Box<dyn FnOnce() + Send + 'static>>,
}

pub(super) struct SubscriptionInbox {
    pub(super) inner: Mutex<SubscriptionInboxInner>,
    pub(super) cv: Condvar,
}

impl fmt::Debug for SubscriptionInbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f.debug_struct("SubscriptionInbox")
            .field("queued", &guard.events.len())
            .field("lagged", &guard.lagged)
            .field("closed", &guard.closed)
            .finish_non_exhaustive()
    }
}

impl SubscriptionInbox {
    pub(super) fn new(max_buffer: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(SubscriptionInboxInner {
                events: VecDeque::new(),
                max_buffer: max_buffer.max(1),
                lagged: 0,
                closed: false,
                waker: None,
                event_callbacks: Vec::new(),
            }),
            cv: Condvar::new(),
        })
    }

    pub(super) fn push(&self, event: CoordinatorEvent) {
        let (waker, callbacks) = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.closed {
                return;
            }
            if guard.events.len() >= guard.max_buffer {
                if let Some(pos) = guard
                    .events
                    .iter()
                    .position(|ev| matches!(ev.kind, EventKind::Progress { .. }))
                {
                    guard.events.remove(pos);
                } else {
                    guard.events.pop_front();
                }
                guard.lagged = guard.lagged.saturating_add(1);
            }
            guard.events.push_back(event);
            self.cv.notify_all();
            (
                guard.waker.take(),
                std::mem::take(&mut guard.event_callbacks),
            )
        };
        if let Some(w) = waker {
            w.wake();
        }
        for cb in callbacks {
            cb();
        }
    }

    pub(super) fn close(&self) {
        let (waker, callbacks) = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.closed = true;
            self.cv.notify_all();
            (
                guard.waker.take(),
                std::mem::take(&mut guard.event_callbacks),
            )
        };
        if let Some(w) = waker {
            w.wake();
        }
        for cb in callbacks {
            cb();
        }
    }

    pub(super) fn pop_or_lagged(guard: &mut SubscriptionInboxInner) -> Option<CoordinatorEvent> {
        if guard.lagged > 0 {
            let dropped = guard.lagged;
            guard.lagged = 0;
            if let Some(first) = guard.events.front() {
                return Some(CoordinatorEvent {
                    sequence: first.sequence,
                    target: first.target.clone(),
                    generation: first.generation,
                    session_epoch: first.session_epoch,
                    kind: EventKind::EventsLagged { dropped },
                });
            }
        }
        guard.events.pop_front()
    }
}

pub(super) struct ActiveSubscription {
    pub(super) id: SubscriptionId,
    pub(super) target: NodeId,
    pub(super) mode: ReadMode,
    pub(super) priority: Option<Priority>,
    pub(super) inbox: Arc<SubscriptionInbox>,
}

pub(super) enum OutboundAction {
    Submit {
        pool: PoolId,
        attempt_id: AttemptId,
        job: Box<ExecutionJob>,
    },
    CancelToken(CancellationToken),
    ResolveRequest {
        slot: Arc<RequestSlot>,
        result: Box<Result<TargetSnapshot, CoordinatorError>>,
    },
    PushEvent {
        inbox: Arc<SubscriptionInbox>,
        event: Box<CoordinatorEvent>,
    },
    CloseInbox(Arc<SubscriptionInbox>),
    NotifyTimer,
}

impl OutboundAction {
    pub(super) fn resolve_request(
        slot: Arc<RequestSlot>,
        result: Result<TargetSnapshot, CoordinatorError>,
    ) -> Self {
        Self::ResolveRequest {
            slot,
            result: Box::new(result),
        }
    }
}

pub(super) struct TimerControl {
    pub(super) next_deadline: Option<Duration>,
    pub(super) stopped: bool,
}

pub(super) struct CoordinatorState {
    pub(super) engine: Engine,
    pub(super) config: CoordinatorConfig,
    pub(super) previews: PreviewCache,
    pub(super) last_good: BTreeMap<NodeId, LastGoodEvidence>,
    pub(super) targets: BTreeMap<NodeId, TargetRuntime>,
    pub(super) latched_failures: BTreeMap<(NodeId, ComputationKey), LatchedFailure>,
    /// Submissions reported by the external coordinator (M7). Read-only here: an entry can
    /// explain why a result is missing, but nothing in this module can start external work.
    pub(super) external: BTreeMap<(WorkspaceId, ComputationKey), ExternalState>,
    pub(super) attempts: BTreeMap<AttemptId, ActiveAttempt>,
    pub(super) in_flight_by_key: BTreeMap<(WorkspaceId, ComputationKey, bool), AttemptId>,
    pub(super) pools: BTreeMap<PoolId, PoolRuntime>,
    pub(super) next_enqueue_seq: u64,
    pub(super) speculative_running_count: usize,
    pub(super) speculative_queued_count: usize,
    pub(super) target_priorities: BTreeMap<NodeId, Priority>,
    pub(super) transient_scopes: BTreeMap<TransientScopeId, TransientScopeState>,
    pub(super) next_transient_scope_id: u64,
    pub(super) prefetches: BTreeMap<PrefetchId, ActivePrefetch>,
    pub(super) next_prefetch_id: u64,
    pub(super) requests: BTreeMap<RequestId, ActiveRequest>,
    pub(super) subscriptions: BTreeMap<SubscriptionId, ActiveSubscription>,
    pub(super) next_request_id: u64,
    pub(super) next_subscription_id: u64,
    pub(super) next_event_seq: u64,
    pub(super) defer_pool_pump: bool,
    pub(super) shutdown: bool,
}

pub(super) struct CoordinatorInner {
    pub(super) state: Mutex<CoordinatorState>,
    pub(super) executor: Arc<dyn ExecutionAdapter>,
    pub(super) pool_executors: BTreeMap<PoolId, Arc<dyn ExecutionAdapter>>,
    pub(super) clock: Arc<dyn Clock>,
    pub(super) timer_ctrl: Arc<(Mutex<TimerControl>, Condvar)>,
    pub(super) timer_thread: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for CoordinatorInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoordinatorInner")
            .field("executor", &self.executor)
            .field("pool_executors", &self.pool_executors.len())
            .field("clock", &self.clock)
            .finish_non_exhaustive()
    }
}

impl Drop for CoordinatorInner {
    fn drop(&mut self) {
        self.stop_timer_thread();
    }
}

impl CoordinatorInner {
    pub(super) fn executor_for(&self, pool: &PoolId) -> &Arc<dyn ExecutionAdapter> {
        self.pool_executors.get(pool).unwrap_or(&self.executor)
    }

    pub(super) fn shutdown_executors(&self) {
        let mut seen: Vec<&Arc<dyn ExecutionAdapter>> = Vec::new();
        for exec in std::iter::once(&self.executor).chain(self.pool_executors.values()) {
            if !seen.iter().any(|existing| Arc::ptr_eq(existing, exec)) {
                seen.push(exec);
                exec.shutdown();
            }
        }
    }

    pub(super) fn detach_shutdown_executors(&self) {
        let mut seen: Vec<&Arc<dyn ExecutionAdapter>> = Vec::new();
        for exec in std::iter::once(&self.executor).chain(self.pool_executors.values()) {
            if !seen.iter().any(|existing| Arc::ptr_eq(existing, exec)) {
                seen.push(exec);
                exec.detach_shutdown();
            }
        }
    }

    pub(super) fn stop_timer_thread(&self) {
        {
            let (lock, cv) = &*self.timer_ctrl;
            let mut guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.stopped = true;
            cv.notify_all();
        }
        let handle = self
            .timer_thread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(h) = handle
            && h.thread().id() != thread::current().id()
        {
            let _ = h.join();
        }
    }

    pub(super) fn detach_timer_thread(&self) {
        {
            let (lock, cv) = &*self.timer_ctrl;
            let mut guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.stopped = true;
            cv.notify_all();
        }
        let _ = self
            .timer_thread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
    }

    fn ensure_timer_thread(self: &Arc<Self>) {
        if self.clock.is_manual() {
            return;
        }
        let mut slot = self
            .timer_thread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.is_some() {
            return;
        }
        let weak = Arc::downgrade(self);
        let ctrl = Arc::clone(&self.timer_ctrl);
        let clock = Arc::clone(&self.clock);
        if let Ok(handle) = thread::Builder::new()
            .name("tokeiflow-timer".to_owned())
            .spawn(move || timer_loop(&weak, &ctrl, &clock))
        {
            *slot = Some(handle);
        }
    }

    fn sync_timer_deadline(self: &Arc<Self>, earliest: Option<Duration>) {
        if self.clock.is_manual() {
            return;
        }
        if earliest.is_some() {
            self.ensure_timer_thread();
        }
        let (lock, cv) = &*self.timer_ctrl;
        let mut guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.next_deadline = earliest;
        cv.notify_all();
    }

    /// Execute outbound actions strictly AFTER dropping `self.state` mutex.
    pub(super) fn flush_actions(self: &Arc<Self>, actions: Vec<OutboundAction>) {
        let mut notify_timer = false;
        for action in actions {
            match action {
                OutboundAction::CancelToken(token) => token.cancel(),
                OutboundAction::ResolveRequest { slot, result } => slot.resolve(*result),
                OutboundAction::PushEvent { inbox, event } => inbox.push(*event),
                OutboundAction::CloseInbox(inbox) => inbox.close(),
                OutboundAction::NotifyTimer => notify_timer = true,
                OutboundAction::Submit {
                    pool,
                    attempt_id,
                    job,
                } => {
                    let weak = Arc::downgrade(self);
                    let sink = CompletionSink::new(attempt_id, move |outcome| {
                        if let Some(inner) = weak.upgrade() {
                            inner.on_attempt_complete(attempt_id, outcome);
                        }
                    });
                    if let Err(msg) = self.executor_for(&pool).submit(*job, sink) {
                        self.on_attempt_complete(
                            attempt_id,
                            ExecutionOutcome::Failed(ComputationError::execution_failed(
                                "executor_rejected",
                                msg,
                            )),
                        );
                    }
                }
            }
        }
        if notify_timer {
            let earliest = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .earliest_deadline();
            self.sync_timer_deadline(earliest);
        }
    }

    pub(super) fn make_progress_reporter(
        self: &Arc<Self>,
        attempt_id: AttemptId,
    ) -> ProgressReporter {
        let weak = Arc::downgrade(self);
        ProgressReporter::new(Arc::new(move |fraction, message| {
            if let Some(inner) = weak.upgrade() {
                inner.on_progress(attempt_id, fraction, message.as_deref());
            }
        }))
    }

    fn on_progress(self: &Arc<Self>, attempt_id: AttemptId, fraction: f32, message: Option<&str>) {
        let actions = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let Some(att) = st.attempts.get_mut(&attempt_id) else {
                return;
            };
            if att.authority.is_cancelled() {
                return;
            }
            att.progress = Some(fraction);
            att.progress_message = message.map(str::to_owned);
            let generation = att.origin_generation;
            let mut targets_to_notify = att.dependent_targets.clone();
            targets_to_notify.insert(att.node_id.clone());
            for target_node in targets_to_notify {
                st.emit_to_subscribers(
                    &target_node,
                    generation,
                    EventKind::Progress {
                        attempt_id,
                        fraction,
                        message: message.map(str::to_owned),
                    },
                    &mut actions,
                );
            }
            actions
        };
        self.flush_actions(actions);
    }

    fn on_attempt_complete(self: &Arc<Self>, attempt_id: AttemptId, outcome: ExecutionOutcome) {
        let actions = {
            let mut st = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let now = self.clock.now();
            st.handle_attempt_complete(attempt_id, outcome, now, self, &mut actions);
            actions
        };
        self.flush_actions(actions);
    }
}

fn timer_loop(
    weak: &Weak<CoordinatorInner>,
    ctrl: &Arc<(Mutex<TimerControl>, Condvar)>,
    clock: &Arc<dyn Clock>,
) {
    let (lock, cv) = &**ctrl;
    loop {
        {
            let mut guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            loop {
                if guard.stopped {
                    return;
                }
                if let Some(deadline) = guard.next_deadline {
                    let now = clock.now();
                    if now >= deadline {
                        guard.next_deadline = None;
                        break;
                    }
                    let remaining = deadline.saturating_sub(now);
                    let (next_guard, _) = cv
                        .wait_timeout(guard, remaining)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard = next_guard;
                } else {
                    guard = cv
                        .wait(guard)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
            }
        }
        let Some(inner) = weak.upgrade() else {
            return;
        };
        let actions = {
            let mut st = inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.shutdown {
                return;
            }
            let mut actions = Vec::new();
            st.poll_timers_locked(clock.now(), &inner, &mut actions);
            actions
        };
        inner.flush_actions(actions);
    }
}

// ============================================================================
// Walk state & preview planning types
// ============================================================================

#[derive(Clone, Debug)]
pub(super) struct WalkAvailable {
    pub(super) value: ValueEnvelope,
    pub(super) artifact_id: ArtifactId,
    pub(super) equivalence_digest: EquivalenceDigest,
    pub(super) equivalence_contract: EquivalenceContractDescriptor,
    pub(super) reused: bool,
    pub(super) reuse_source: Option<ReuseSource>,
    pub(super) reconsidered: bool,
    pub(super) pruned_edges: Vec<PrunedEdge>,
    pub(super) computation_key: Option<ComputationKey>,
    pub(super) attempt_id: Option<AttemptId>,
}

#[derive(Clone, Debug)]
pub(super) enum WalkNode {
    Available(Box<WalkAvailable>),
    IntentionallyAbsent,
    Unavailable {
        reason: UnavailabilityReason,
    },
    Running {
        attempt_id: AttemptId,
        lifecycle: AttemptLifecycle,
        progress: Option<f32>,
        progress_message: Option<String>,
    },
    Debouncing {
        remaining_ms: u64,
    },
    ManualIdle,
    Failed {
        failure: FailureInfo,
    },
    Blocked {
        reasons: Vec<BlockReason>,
    },
}

pub(super) static EMPTY_BLOCKED: WalkNode = WalkNode::Blocked {
    reasons: Vec::new(),
};

impl WalkNode {
    pub(super) fn as_port_outcome(&self) -> PortUpstreamOutcome {
        match self {
            Self::Available(_) => PortUpstreamOutcome::Available,
            Self::IntentionallyAbsent => PortUpstreamOutcome::IntentionallyAbsent,
            Self::Unavailable { .. }
            | Self::Running { .. }
            | Self::Debouncing { .. }
            | Self::ManualIdle
            | Self::Blocked { .. } => PortUpstreamOutcome::Unavailable,
            Self::Failed { .. } => PortUpstreamOutcome::Failed,
        }
    }
}

pub(super) struct PreviewPlan {
    pub(super) provisional_key: ComputationKey,
    pub(super) dependencies: BTreeMap<PortName, DependencyEvidence>,
    pub(super) invocation_inputs: BTreeMap<PortName, ResolvedPortValue>,
    pub(super) info: ProvisionalInfo,
}

pub(super) enum TargetStepOutcome {
    Ready(Box<TargetSnapshot>),
    InFlight(AttemptId),
    WaitingUpstream(Option<AttemptId>),
    Debouncing,
    Terminal(Box<TargetSnapshot>),
}

pub(super) enum PreviewEnsureOutcome {
    Ready(Box<TargetSnapshot>),
    InFlight(AttemptId),
    NotApplicable,
}

pub(super) struct PortWalkSummary {
    pub(super) readiness: AggregateReadiness,
    pub(super) block_reasons: Vec<BlockReason>,
    pub(super) dependencies: BTreeMap<PortName, DependencyEvidence>,
    pub(super) invocation_inputs: BTreeMap<PortName, ResolvedPortValue>,
    pub(super) pruned_edges: Vec<PrunedEdge>,
    pub(super) running_upstream_attempts: Vec<AttemptId>,
}

// ============================================================================
// CoordinatorState methods
// ============================================================================

impl CoordinatorState {
    pub(super) fn new(
        graph: DependencyGraph,
        catalog: Catalog,
        config: CoordinatorConfig,
    ) -> Result<Self, CoordinatorError> {
        config.validate()?;
        for node in config.node_policies.keys() {
            if graph.node(node).is_none() {
                return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                    node: node.clone(),
                }));
            }
        }
        let engine = Engine::with_catalog(graph, catalog);
        let mut last_good = BTreeMap::new();
        let mut targets = BTreeMap::new();
        let rev = engine.revision();
        for node in engine.graph().nodes() {
            targets.insert(node.id().clone(), TargetRuntime::default());
            if let GraphNode::Input(inp) = node
                && let Some(InputState::Available(env)) = engine.snapshot().get(&inp.id)
                && let Ok(equiv) = EquivalenceContract::Exact.equivalence_digest(env)
            {
                last_good.insert(
                    inp.id.clone(),
                    LastGoodEvidence {
                        workspace: inp.workspace.clone(),
                        scope: Scope::Agnostic,
                        schema: inp.schema.clone(),
                        value: env.clone(),
                        artifact_id: env.artifact_id(),
                        equivalence_digest: equiv,
                        equivalence_contract: EquivalenceContract::Exact.descriptor(),
                        source_revision: rev,
                        computation_key: None,
                    },
                );
            }
        }

        let preview_cap = config.max_preview_entries;
        let pools = config
            .resolved_pools()
            .into_iter()
            .map(|(id, cfg)| (id, PoolRuntime::new(cfg)))
            .collect();
        Ok(Self {
            engine,
            config,
            previews: PreviewCache::new(preview_cap),
            last_good,
            targets,
            latched_failures: BTreeMap::new(),
            external: BTreeMap::new(),
            attempts: BTreeMap::new(),
            in_flight_by_key: BTreeMap::new(),
            pools,
            next_enqueue_seq: 0,
            speculative_running_count: 0,
            speculative_queued_count: 0,
            target_priorities: BTreeMap::new(),
            transient_scopes: BTreeMap::new(),
            next_transient_scope_id: 0,
            prefetches: BTreeMap::new(),
            next_prefetch_id: 0,
            requests: BTreeMap::new(),
            subscriptions: BTreeMap::new(),
            next_request_id: 0,
            next_subscription_id: 0,
            next_event_seq: 0,
            defer_pool_pump: false,
            shutdown: false,
        })
    }

    fn next_seq(&mut self) -> u64 {
        self.next_event_seq = self.next_event_seq.saturating_add(1);
        self.next_event_seq
    }

    pub(super) fn target_gen(&self, node: &NodeId) -> Generation {
        self.targets
            .get(node)
            .map_or(Generation(1), |rt| rt.generation)
    }

    pub(super) fn policy_for(&self, node: &NodeId) -> NodePolicy {
        self.config.policy_for(node).clone()
    }

    pub(super) fn earliest_deadline(&self) -> Option<Duration> {
        self.targets
            .values()
            .flat_map(|rt| [rt.debounce_deadline, rt.retry_backoff_deadline])
            .flatten()
            .min()
    }

    pub(super) fn emit_to_subscribers(
        &mut self,
        node: &NodeId,
        generation: Generation,
        kind: EventKind,
        actions: &mut Vec<OutboundAction>,
    ) {
        self.emit_to_mode_subscribers(node, None, generation, kind, actions);
    }

    pub(super) fn emit_to_mode_subscribers(
        &mut self,
        node: &NodeId,
        mode_filter: Option<ReadMode>,
        generation: Generation,
        kind: EventKind,
        actions: &mut Vec<OutboundAction>,
    ) {
        let Some(target) = self.engine.graph().node(node).map(GraphNode::target_id) else {
            return;
        };
        let matching: Vec<Arc<SubscriptionInbox>> = self
            .subscriptions
            .values()
            .filter(|sub| &sub.target == node && mode_filter.is_none_or(|m| sub.mode == m))
            .map(|sub| Arc::clone(&sub.inbox))
            .collect();
        if matching.is_empty() {
            return;
        }
        let seq = self.next_seq();
        let event = CoordinatorEvent {
            sequence: seq,
            target,
            generation,
            session_epoch: self.config.session_epoch,
            kind,
        };
        for inbox in matching {
            actions.push(OutboundAction::PushEvent {
                inbox,
                event: Box::new(event.clone()),
            });
        }
    }

    fn has_active_subscribers(&self, node: &NodeId) -> bool {
        self.subscriptions.values().any(|s| &s.target == node)
    }

    fn has_active_demand(&self, node: &NodeId) -> bool {
        self.has_active_subscribers(node)
            || self
                .requests
                .values()
                .any(|r| &r.target == node && r.transient_scope.is_none())
    }

    pub(super) fn update_input_locked(
        &mut self,
        node_id: &NodeId,
        state: InputState<ValueEnvelope>,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<Revision, CoordinatorError> {
        if self.shutdown {
            return Err(CoordinatorError::Shutdown);
        }
        let available_env = match &state {
            InputState::Available(env) => Some(env.clone()),
            _ => None,
        };
        let rev = self.engine.set_input_state(node_id.clone(), state)?;

        if let Some(GraphNode::Input(inp)) = self.engine.graph().node(node_id)
            && let Some(env) = available_env
            && let Ok(equiv) = EquivalenceContract::Exact.equivalence_digest(&env)
        {
            self.last_good.insert(
                node_id.clone(),
                LastGoodEvidence {
                    workspace: inp.workspace.clone(),
                    scope: Scope::Agnostic,
                    schema: inp.schema.clone(),
                    artifact_id: env.artifact_id(),
                    value: env,
                    equivalence_digest: equiv,
                    equivalence_contract: EquivalenceContract::Exact.descriptor(),
                    source_revision: rev,
                    computation_key: None,
                },
            );
        }

        let affected = self
            .engine
            .graph()
            .downstream_closure(node_id)
            .unwrap_or_default();
        for affected_node in &affected {
            self.advance_target_generation(affected_node, actions);
        }
        self.invalidate_open_transient_scopes_for_committed_edit(node_id, &affected, actions);
        for affected_node in &affected {
            self.reconcile_subscribed_after_edit(affected_node, now, inner, actions);
        }
        Ok(rev)
    }

    pub(super) fn reconcile_subscribed_after_edit(
        &mut self,
        affected_node: &NodeId,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        if !self.has_active_subscribers(affected_node) {
            return;
        }
        match self.policy_for(affected_node).execution {
            ExecutionPolicy::Immediate => {
                self.drive_subscribed_target(affected_node, now, inner, actions);
            }
            ExecutionPolicy::LatestOnly => {
                let has_running = self.attempts.values().any(|a| {
                    &a.node_id == affected_node
                        && !a.kind.is_provisional()
                        && !a.is_speculative
                        && a.lifecycle == AttemptLifecycle::Running
                });
                if has_running {
                    if let Some(rt) = self.targets.get_mut(affected_node) {
                        rt.latest_only_pending = true;
                    }
                    self.notify_target_state_changed(affected_node, now, actions);
                } else {
                    self.drive_subscribed_target(affected_node, now, inner, actions);
                }
            }
            ExecutionPolicy::Debounced { delay } => {
                let deadline = now.saturating_add(delay);
                if let Some(rt) = self.targets.get_mut(affected_node) {
                    rt.debounce_deadline = Some(deadline);
                }
                actions.push(OutboundAction::NotifyTimer);
                self.notify_target_state_changed(affected_node, now, actions);
            }
            ExecutionPolicy::OnDemand | ExecutionPolicy::Manual => {
                self.notify_target_state_changed(affected_node, now, actions);
            }
        }
    }

    pub(super) fn advance_target_generation(
        &mut self,
        node: &NodeId,
        actions: &mut Vec<OutboundAction>,
    ) {
        let (old_gen, new_gen, prev_strict, prev_prov) = {
            let rt = self.targets.entry(node.clone()).or_default();
            let old = rt.generation;
            let next = old.next();
            rt.generation = next;
            rt.debounce_deadline = None;
            rt.retry_backoff_deadline = None;
            rt.last_provisional = None;
            rt.last_output_equivalent = false;
            (
                old,
                next,
                rt.active_strict_attempt,
                rt.active_provisional_attempt,
            )
        };

        for attempt_id in [prev_strict, prev_prov].into_iter().flatten() {
            self.supersede_attempt(attempt_id, old_gen, new_gen, actions);
        }

        // Purely speculative work for an invalidated node is cancelled cooperatively immediately.
        let _ = self.cancel_speculative_for_target_locked(node, actions);

        let superseded_reqs: Vec<RequestId> = self
            .requests
            .values()
            .filter(|req| {
                &req.target == node && req.transient_scope.is_none() && req.generation < new_gen
            })
            .map(|req| req.id)
            .collect();
        for req_id in superseded_reqs {
            if let Some(req) = self.requests.remove(&req_id) {
                self.detach_consumer_from_attempts(&ConsumerRef::Request(req_id), actions);
                actions.push(OutboundAction::resolve_request(
                    req.slot,
                    Err(CoordinatorError::RequestCancelled { target: req.target }),
                ));
            }
        }
    }

    fn supersede_attempt(
        &mut self,
        attempt_id: AttemptId,
        old_generation: Generation,
        new_generation: Generation,
        actions: &mut Vec<OutboundAction>,
    ) {
        let Some(att) = self.attempts.get_mut(&attempt_id) else {
            return;
        };
        if att.authority != AttemptAuthority::Active {
            return;
        }
        let key_tuple = (
            att.workspace.clone(),
            att.computation_key,
            att.kind.is_provisional(),
        );
        if self.in_flight_by_key.get(&key_tuple) == Some(&attempt_id) {
            self.in_flight_by_key.remove(&key_tuple);
        }
        let policy = if att.is_speculative || att.kind.is_transient() {
            SupersessionPolicy::CancelCooperative
        } else {
            att.supersession
        };
        let node_id = att.node_id.clone();
        let token = att.cancellation.clone();
        let is_provisional = att.kind.is_provisional();
        let is_speculative = att.is_speculative;

        let retained_for_reuse = match policy {
            SupersessionPolicy::CancelCooperative => {
                att.authority = AttemptAuthority::Cancelled;
                if att.lifecycle == AttemptLifecycle::Queued {
                    self.remove_queued_attempt(attempt_id, &node_id);
                }
                actions.push(OutboundAction::CancelToken(token));
                false
            }
            SupersessionPolicy::CompleteForReuse => {
                att.authority = AttemptAuthority::Superseded;
                !is_provisional
            }
        };

        if !is_speculative && !is_provisional {
            self.emit_to_subscribers(
                &node_id,
                new_generation,
                EventKind::WorkSuperseded {
                    attempt_id,
                    old_generation,
                    new_generation,
                    retained_for_reuse,
                },
                actions,
            );
        } else if !is_speculative {
            self.emit_to_mode_subscribers(
                &node_id,
                Some(ReadMode::Preview),
                new_generation,
                EventKind::WorkSuperseded {
                    attempt_id,
                    old_generation,
                    new_generation,
                    retained_for_reuse,
                },
                actions,
            );
        }
    }

    pub(super) fn remove_queued_attempt(&mut self, attempt_id: AttemptId, node_id: &NodeId) {
        if let Some(att) = self.attempts.remove(&attempt_id) {
            if let Some(pool) = self.pools.get_mut(&att.pool) {
                pool.ready_queue.retain(|q| q.attempt_id != attempt_id);
            }
            if att.is_speculative {
                self.speculative_queued_count = self.speculative_queued_count.saturating_sub(1);
            }
            let key_tuple = (
                att.workspace.clone(),
                att.computation_key,
                att.kind.is_provisional(),
            );
            if self.in_flight_by_key.get(&key_tuple) == Some(&attempt_id) {
                self.in_flight_by_key.remove(&key_tuple);
            }
            self.mark_prefetches_cancelled_for_attempt(attempt_id);
        }
        if let Some(rt) = self.targets.get_mut(node_id) {
            if rt.active_strict_attempt == Some(attempt_id) {
                rt.active_strict_attempt = None;
            }
            if rt.active_provisional_attempt == Some(attempt_id) {
                rt.active_provisional_attempt = None;
            }
        }
    }

    pub(super) fn detach_consumer_from_attempts(
        &mut self,
        consumer: &ConsumerRef,
        actions: &mut Vec<OutboundAction>,
    ) {
        let mut orphaned = Vec::new();
        for (&attempt_id, att) in &mut self.attempts {
            if att.consumers.remove(consumer) && att.consumers.is_empty() {
                orphaned.push(attempt_id);
            }
        }
        for attempt_id in orphaned {
            self.handle_last_consumer_left(attempt_id, actions);
        }
    }

    pub(super) fn handle_last_consumer_left(
        &mut self,
        attempt_id: AttemptId,
        actions: &mut Vec<OutboundAction>,
    ) {
        let Some(att) = self.attempts.get_mut(&attempt_id) else {
            return;
        };
        if att.authority != AttemptAuthority::Active {
            return;
        }
        let policy = if att.is_speculative || att.kind.is_transient() {
            SupersessionPolicy::CancelCooperative
        } else {
            att.supersession
        };
        let node_id = att.node_id.clone();
        let comp_key = att.computation_key;
        let generation = att.origin_generation;
        let token = att.cancellation.clone();
        let is_speculative = att.is_speculative;
        let is_transient = att.kind.is_transient();
        let key_tuple = (att.workspace.clone(), comp_key, att.kind.is_provisional());
        if self.in_flight_by_key.get(&key_tuple) == Some(&attempt_id) {
            self.in_flight_by_key.remove(&key_tuple);
        }

        match policy {
            SupersessionPolicy::CancelCooperative => {
                att.authority = AttemptAuthority::Cancelled;
                if att.lifecycle == AttemptLifecycle::Queued {
                    self.remove_queued_attempt(attempt_id, &node_id);
                }
                actions.push(OutboundAction::CancelToken(token));
                if !is_speculative && !is_transient {
                    self.emit_to_subscribers(
                        &node_id,
                        generation,
                        EventKind::WorkCancelled {
                            attempt_id,
                            computation_key: comp_key,
                        },
                        actions,
                    );
                }
            }
            SupersessionPolicy::CompleteForReuse => {
                att.authority = AttemptAuthority::Superseded;
            }
        }
    }

    pub(super) fn notify_target_state_changed(
        &mut self,
        node: &NodeId,
        now: Duration,
        actions: &mut Vec<OutboundAction>,
    ) {
        let modes: BTreeSet<ReadMode> = self
            .subscriptions
            .values()
            .filter(|s| &s.target == node)
            .map(|s| s.mode)
            .collect();
        for mode in modes {
            if let Ok(snap) = self.inspect_target_snapshot(node, mode, now) {
                self.emit_to_mode_subscribers(
                    node,
                    Some(mode),
                    snap.generation,
                    EventKind::StateChanged {
                        freshness: snap.freshness,
                        work_status: snap.work_status,
                        artifact_id: snap.artifact_id,
                    },
                    actions,
                );
            }
        }
    }

    pub(super) fn drive_subscribed_target(
        &mut self,
        node: &NodeId,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        let sub_consumers: Vec<(SubscriptionId, ReadMode)> = self
            .subscriptions
            .values()
            .filter(|s| &s.target == node)
            .map(|s| (s.id, s.mode))
            .collect();
        if sub_consumers.is_empty() {
            return;
        }
        let strict_consumers: Vec<ConsumerRef> = sub_consumers
            .iter()
            .map(|(id, _)| ConsumerRef::Subscription(*id))
            .collect();
        let _ = self.step_target_strict(
            node,
            ForceMode::None,
            false,
            &strict_consumers,
            now,
            inner,
            actions,
        );

        let preview_consumers: Vec<ConsumerRef> = sub_consumers
            .iter()
            .filter(|(_, m)| *m == ReadMode::Preview)
            .map(|(id, _)| ConsumerRef::Subscription(*id))
            .collect();
        if !preview_consumers.is_empty() {
            let _ = self.ensure_target_preview(node, &preview_consumers, now, inner, actions);
        }
    }

    // ------------------------------------------------------------------------
    // Read-only Snapshot Inspection
    // ------------------------------------------------------------------------

    pub(super) fn inspect_target_snapshot(
        &self,
        node_id: &NodeId,
        mode: ReadMode,
        now: Duration,
    ) -> Result<TargetSnapshot, CoordinatorError> {
        let Some(graph_node) = self.engine.graph().node(node_id) else {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: node_id.clone(),
            }));
        };
        let target = graph_node.target_id();
        let generation = self.target_gen(node_id);
        let rev = self.engine.revision();

        let (walked, strict_status) = self.walk_strict_readonly(node_id, now);
        let node_state = walked.get(node_id).unwrap_or(&EMPTY_BLOCKED);

        if let WalkNode::Available(avail) = node_state {
            return Ok(self.snapshot_from_available(target, mode, generation, rev, avail));
        }

        let (work_status, failure, block_reasons) =
            self.extract_non_current_status(node_id, node_state, &walked, now);

        if mode == ReadMode::Preview
            && let GraphNode::Computation(comp) = graph_node
            && let Some(def) = self.engine.graph().definition(&comp.computation)
            && let Some(plan) = self.plan_preview_for_node(comp, def, &walked, strict_status)
            && let Some(rt) = self.targets.get(node_id)
            && let Some(pub_prov) = &rt.last_provisional
            && pub_prov.provisional_key == plan.provisional_key
        {
            let mut info = plan.info;
            info.reused_preview = true;
            return Ok(TargetSnapshot {
                target,
                read_mode: ReadMode::Preview,
                freshness: Freshness::Provisional,
                work_status,
                session_epoch: self.config.session_epoch,
                generation,
                snapshot_revision: rev,
                value: Some(pub_prov.value.clone()),
                artifact_id: Some(pub_prov.artifact_id),
                equivalence_digest: Some(pub_prov.equivalence_digest),
                computation_key: Some(pub_prov.provisional_key),
                attempt_id: Some(pub_prov.attempt_id),
                provisional: Some(info),
                transient_scope: None,
                failure,
                block_reasons,
                reused: true,
                reuse_source: None,
                pruned_edges: Vec::new(),
            });
        }

        let attempt_id = self.targets.get(node_id).and_then(|rt| {
            if mode == ReadMode::Preview {
                rt.active_provisional_attempt.or(rt.active_strict_attempt)
            } else {
                rt.active_strict_attempt
            }
        });
        Ok(TargetSnapshot {
            target,
            read_mode: mode,
            freshness: Freshness::Unavailable,
            work_status,
            session_epoch: self.config.session_epoch,
            generation,
            snapshot_revision: rev,
            value: None,
            artifact_id: None,
            equivalence_digest: None,
            computation_key: None,
            attempt_id,
            provisional: None,
            transient_scope: None,
            failure,
            block_reasons,
            reused: false,
            reuse_source: None,
            pruned_edges: Vec::new(),
        })
    }

    pub(super) fn snapshot_from_available(
        &self,
        target: crate::id::TargetId,
        read_mode: ReadMode,
        generation: Generation,
        snapshot_revision: Revision,
        avail: &WalkAvailable,
    ) -> TargetSnapshot {
        TargetSnapshot {
            target,
            read_mode,
            freshness: Freshness::Current,
            work_status: WorkStatus::Completed,
            session_epoch: self.config.session_epoch,
            generation,
            snapshot_revision,
            value: Some(avail.value.clone()),
            artifact_id: Some(avail.artifact_id),
            equivalence_digest: Some(avail.equivalence_digest),
            computation_key: avail.computation_key,
            attempt_id: avail.attempt_id,
            provisional: None,
            transient_scope: None,
            failure: None,
            block_reasons: Vec::new(),
            reused: avail.reused,
            reuse_source: avail.reuse_source.clone(),
            pruned_edges: avail.pruned_edges.clone(),
        }
    }

    pub(super) fn extract_non_current_status(
        &self,
        node_id: &NodeId,
        node_state: &WalkNode,
        walked: &BTreeMap<NodeId, WalkNode>,
        now: Duration,
    ) -> (WorkStatus, Option<FailureInfo>, Vec<BlockReason>) {
        if let Some(rt) = self.targets.get(node_id)
            && let Some(deadline) = rt.debounce_deadline
            && now < deadline
        {
            let rem_ms =
                u64::try_from(deadline.saturating_sub(now).as_millis()).unwrap_or(u64::MAX);
            return (
                WorkStatus::Debouncing {
                    remaining_ms: rem_ms,
                },
                None,
                Vec::new(),
            );
        }

        match node_state {
            WalkNode::Running {
                attempt_id,
                lifecycle,
                progress,
                progress_message,
            } => {
                let st = match lifecycle {
                    AttemptLifecycle::Queued => WorkStatus::Queued {
                        attempt_id: *attempt_id,
                    },
                    AttemptLifecycle::Running => WorkStatus::Running {
                        attempt_id: *attempt_id,
                        progress: *progress,
                        progress_message: progress_message.clone(),
                    },
                };
                (st, None, Vec::new())
            }
            WalkNode::Debouncing { remaining_ms } => (
                WorkStatus::Debouncing {
                    remaining_ms: *remaining_ms,
                },
                None,
                Vec::new(),
            ),
            WalkNode::ManualIdle => (WorkStatus::Idle, None, Vec::new()),
            WalkNode::Failed { failure } => (
                WorkStatus::Failed(failure.clone()),
                Some(failure.clone()),
                Vec::new(),
            ),
            WalkNode::Unavailable { reason } => {
                let br = vec![BlockReason::MissingInput {
                    node: node_id.clone(),
                    reason: reason.clone(),
                }];
                let st = match reason {
                    UnavailabilityReason::Pending { .. } => WorkStatus::PendingUpstream {
                        waiting_on: vec![node_id.clone()],
                    },
                    _ => WorkStatus::Blocked(br.clone()),
                };
                (st, None, br)
            }
            WalkNode::Blocked { reasons } => self.classify_blocked_status(node_id, reasons, walked),
            WalkNode::Available(_) => (WorkStatus::Completed, None, Vec::new()),
            WalkNode::IntentionallyAbsent => (
                WorkStatus::Blocked(vec![BlockReason::MissingInput {
                    node: node_id.clone(),
                    reason: UnavailabilityReason::Custom {
                        code: "intentionally_absent".to_owned(),
                        detail: "standalone target input is marked intentionally absent".to_owned(),
                    },
                }]),
                None,
                Vec::new(),
            ),
        }
    }

    fn classify_blocked_status(
        &self,
        node_id: &NodeId,
        reasons: &[BlockReason],
        walked: &BTreeMap<NodeId, WalkNode>,
    ) -> (WorkStatus, Option<FailureInfo>, Vec<BlockReason>) {
        let mut waiting = Vec::new();
        let mut failure = None;
        if let Some(GraphNode::Computation(comp)) = self.engine.graph().node(node_id) {
            for binding in comp.bindings.values() {
                if let PortBinding::Node(up_id) = binding {
                    match walked.get(up_id) {
                        Some(
                            WalkNode::Running { .. }
                            | WalkNode::Debouncing { .. }
                            | WalkNode::Unavailable {
                                reason: UnavailabilityReason::Pending { .. },
                            },
                        ) => waiting.push(up_id.clone()),
                        Some(WalkNode::Failed { failure: f }) if failure.is_none() => {
                            failure = Some(f.clone());
                        }
                        _ => {}
                    }
                }
            }
        }
        for r in reasons {
            if failure.is_none() {
                match r {
                    BlockReason::FailedInput { failure: f, .. }
                    | BlockReason::FailedDependency { failure: f, .. } => {
                        failure = Some(f.clone());
                    }
                    _ => {}
                }
            }
            if let BlockReason::UnavailableDependency {
                upstream,
                reason: UnavailabilityReason::Pending { .. },
                ..
            } = r
                && !waiting.contains(upstream)
            {
                waiting.push(upstream.clone());
            }
        }
        let status = if let Some(ref f) = failure {
            WorkStatus::Failed(f.clone())
        } else if !waiting.is_empty() {
            WorkStatus::PendingUpstream {
                waiting_on: waiting,
            }
        } else {
            WorkStatus::Blocked(reasons.to_vec())
        };
        (status, failure, reasons.to_vec())
    }

    // ------------------------------------------------------------------------
    // Strict DAG Walking & Stepping
    // ------------------------------------------------------------------------

    pub(super) fn walk_strict_readonly(
        &self,
        target_node: &NodeId,
        now: Duration,
    ) -> (BTreeMap<NodeId, WalkNode>, StrictReadStatus) {
        let mut walked = BTreeMap::new();
        let Some(reachable) = self.engine.graph().reachable_subgraph(target_node) else {
            return (walked, StrictReadStatus::Blocked);
        };
        for node_id in &reachable {
            let Some(graph_node) = self.engine.graph().node(node_id) else {
                continue;
            };
            let state = match graph_node {
                GraphNode::Input(inp) => self.resolve_input_walk(inp),
                GraphNode::Computation(comp) => self
                    .engine
                    .graph()
                    .definition(&comp.computation)
                    .map_or_else(
                        || WalkNode::Blocked {
                            reasons: Vec::new(),
                        },
                        |def| self.resolve_comp_walk_readonly(comp, def, &walked, now),
                    ),
            };
            walked.insert(node_id.clone(), state);
        }

        let strict_status = self.classify_strict_read_status(target_node, &walked);
        (walked, strict_status)
    }

    fn classify_strict_read_status(
        &self,
        target_node: &NodeId,
        walked: &BTreeMap<NodeId, WalkNode>,
    ) -> StrictReadStatus {
        match walked.get(target_node) {
            Some(WalkNode::Available(_)) => StrictReadStatus::Current,
            Some(
                WalkNode::Running { .. }
                | WalkNode::Debouncing { .. }
                | WalkNode::Unavailable {
                    reason: UnavailabilityReason::Pending { .. },
                },
            ) => StrictReadStatus::Pending,
            Some(WalkNode::ManualIdle) => StrictReadStatus::Idle,
            Some(WalkNode::Failed { .. }) => StrictReadStatus::Failed,
            Some(WalkNode::Blocked { reasons }) => {
                let any_failed = reasons.iter().any(|r| {
                    matches!(
                        r,
                        BlockReason::FailedInput { .. } | BlockReason::FailedDependency { .. }
                    )
                });
                let any_pending = reasons.iter().any(|r| {
                    matches!(
                        r,
                        BlockReason::UnavailableDependency {
                            reason: UnavailabilityReason::Pending { .. },
                            ..
                        }
                    ) || is_submitted_external(r)
                }) || self.has_pending_or_running_upstream(target_node, walked);
                if any_failed {
                    StrictReadStatus::Failed
                } else if any_pending {
                    StrictReadStatus::Pending
                } else {
                    StrictReadStatus::Blocked
                }
            }
            _ => StrictReadStatus::Blocked,
        }
    }

    fn has_pending_or_running_upstream(
        &self,
        node_id: &NodeId,
        walked: &BTreeMap<NodeId, WalkNode>,
    ) -> bool {
        let Some(GraphNode::Computation(comp)) = self.engine.graph().node(node_id) else {
            return false;
        };
        comp.bindings.values().any(|binding| {
            let PortBinding::Node(up) = binding else {
                return false;
            };
            matches!(
                walked.get(up),
                Some(
                    WalkNode::Running { .. }
                        | WalkNode::Debouncing { .. }
                        | WalkNode::Unavailable {
                            reason: UnavailabilityReason::Pending { .. }
                        }
                )
            )
        })
    }

    pub(super) fn resolve_input_walk(&self, inp: &crate::graph::InputNode) -> WalkNode {
        let state = self
            .engine
            .snapshot()
            .get(&inp.id)
            .cloned()
            .unwrap_or(InputState::Unavailable(UnavailabilityReason::NotProvided));
        match state {
            InputState::Available(env) => {
                let exact = EquivalenceContract::Exact;
                match exact.equivalence_digest(&env) {
                    Ok(equiv) => WalkNode::Available(Box::new(WalkAvailable {
                        artifact_id: env.artifact_id(),
                        value: env,
                        equivalence_digest: equiv,
                        equivalence_contract: exact.descriptor(),
                        reused: true,
                        reuse_source: None,
                        reconsidered: false,
                        pruned_edges: Vec::new(),
                        computation_key: None,
                        attempt_id: None,
                    })),
                    Err(_) => WalkNode::Blocked {
                        reasons: Vec::new(),
                    },
                }
            }
            InputState::IntentionallyAbsent => WalkNode::IntentionallyAbsent,
            InputState::Unavailable(reason) => WalkNode::Unavailable { reason },
            InputState::Failed(failure) => WalkNode::Failed { failure },
        }
    }

    pub(super) fn inspect_comp_ports(
        &self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        walked: &BTreeMap<NodeId, WalkNode>,
        prior: Option<&NodeBinding>,
    ) -> PortWalkSummary {
        let mut port_readinesses = Vec::with_capacity(def.ports().len());
        let mut block_reasons = Vec::new();
        let mut dependencies = BTreeMap::new();
        let mut invocation_inputs = BTreeMap::new();
        let mut pruned_edges = Vec::new();
        let mut running_upstream_attempts = Vec::new();

        for (port_name, port_spec) in def.ports() {
            let binding = comp
                .bindings
                .get(port_name)
                .unwrap_or(&PortBinding::IntentionallyAbsent);
            let prior_dep = prior.and_then(|p| p.dependencies.get(port_name));
            let (up_opt, up_state) = match binding {
                PortBinding::IntentionallyAbsent => (None, &WalkNode::IntentionallyAbsent),
                PortBinding::Node(up_id) => {
                    (Some(up_id), walked.get(up_id).unwrap_or(&EMPTY_BLOCKED))
                }
            };
            let readiness = evaluate_port_readiness(port_spec.kind, up_state.as_port_outcome());
            port_readinesses.push(readiness);

            match readiness {
                PortReadiness::ReadyAvailable => {
                    if let WalkNode::Available(avail) = up_state {
                        let up_equiv_reconsidered = up_opt.is_some_and(|u| {
                            self.targets
                                .get(u)
                                .is_some_and(|rt| rt.last_output_equivalent)
                        });
                        if let Some(edge) = check_pruned_edge(
                            port_name,
                            up_opt,
                            avail,
                            prior.is_some(),
                            prior_dep,
                            avail.reconsidered || up_equiv_reconsidered,
                        ) {
                            pruned_edges.push(edge);
                        }
                        dependencies.insert(
                            port_name.clone(),
                            DependencyEvidence::Available {
                                upstream: up_opt.cloned(),
                                artifact_id: avail.artifact_id,
                                content_digest: avail.value.content_digest(),
                                equivalence_digest: avail.equivalence_digest,
                                equivalence_contract: avail.equivalence_contract.clone(),
                            },
                        );
                        invocation_inputs.insert(
                            port_name.clone(),
                            ResolvedPortValue::Available(avail.value.clone()),
                        );
                    }
                }
                PortReadiness::ReadyIntentionallyAbsent => {
                    dependencies.insert(port_name.clone(), DependencyEvidence::IntentionallyAbsent);
                    invocation_inputs
                        .insert(port_name.clone(), ResolvedPortValue::IntentionallyAbsent);
                }
                PortReadiness::BlockedRequiredAbsent => {
                    block_reasons.push(BlockReason::RequiredPortAbsent {
                        port: port_name.clone(),
                    });
                }
                PortReadiness::BlockedUnavailable => {
                    if let Some(up_id) = up_opt {
                        self.record_unavailable_port(
                            port_name,
                            up_id,
                            up_state,
                            &mut block_reasons,
                            &mut running_upstream_attempts,
                        );
                    }
                }
                PortReadiness::BlockedFailed => {
                    if let (Some(up_id), WalkNode::Failed { failure }) = (up_opt, up_state) {
                        block_reasons.push(BlockReason::FailedDependency {
                            port: port_name.clone(),
                            upstream: up_id.clone(),
                            failure: failure.clone(),
                        });
                    }
                }
                PortReadiness::Deferred => {}
            }
        }

        PortWalkSummary {
            readiness: aggregate_node_readiness(&port_readinesses),
            block_reasons,
            dependencies,
            invocation_inputs,
            pruned_edges,
            running_upstream_attempts,
        }
    }

    fn record_unavailable_port(
        &self,
        port_name: &PortName,
        up_id: &NodeId,
        up_state: &WalkNode,
        block_reasons: &mut Vec<BlockReason>,
        running_upstream_attempts: &mut Vec<AttemptId>,
    ) {
        match up_state {
            WalkNode::Unavailable { reason } => {
                block_reasons.push(BlockReason::UnavailableDependency {
                    port: port_name.clone(),
                    upstream: up_id.clone(),
                    reason: reason.clone(),
                });
            }
            WalkNode::Running { attempt_id, .. } => {
                running_upstream_attempts.push(*attempt_id);
                block_reasons.push(self.pending_dependency(port_name, up_id));
            }
            WalkNode::Debouncing { .. } => {
                block_reasons.push(self.pending_dependency(port_name, up_id));
            }
            WalkNode::Blocked { reasons } if reasons.iter().any(is_submitted_external) => {
                block_reasons.push(self.pending_dependency(port_name, up_id));
            }
            _ => {
                block_reasons.push(BlockReason::UpstreamBlocked {
                    port: port_name.clone(),
                    upstream: up_id.clone(),
                });
            }
        }
    }

    fn pending_dependency(&self, port: &PortName, upstream: &NodeId) -> BlockReason {
        BlockReason::UnavailableDependency {
            port: port.clone(),
            upstream: upstream.clone(),
            reason: UnavailabilityReason::Pending {
                desired: Some(format!("gen:{}", self.target_gen(upstream).get())),
            },
        }
    }

    /// Explain why an external result is missing. This never starts work.
    pub(super) fn external_walk(
        &self,
        comp: &ComputationNode,
        profile: &ExecutionProfile,
        key: ComputationKey,
    ) -> WalkNode {
        let status = match self.external.get(&(comp.workspace.clone(), key)) {
            Some(ExternalState::Failed(failure)) => {
                return WalkNode::Failed {
                    failure: failure.clone(),
                };
            }
            Some(ExternalState::Submitted(status)) => *status,
            None => ExternalStatus::default(),
        };
        WalkNode::Blocked {
            reasons: vec![external_result_required(key, profile, status)],
        }
    }

    // A current publication outlives cache eviction. Only use it for a
    // read-only snapshot or to feed a dependent in the same generation.
    pub(super) fn published_value(
        &self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        key: ComputationKey,
    ) -> Option<WalkNode> {
        let rt = self.targets.get(&comp.id)?;
        let current = rt.last_published.as_ref()?;
        let binding = self.engine.binding(&comp.id)?;
        if current.generation != rt.generation
            || current.computation_key != Some(key)
            || binding.computation_key != key
            || binding.artifact_id != current.artifact_id
        {
            return None;
        }
        Some(WalkNode::Available(Box::new(WalkAvailable {
            value: current.value.clone(),
            artifact_id: current.artifact_id,
            equivalence_digest: current.equivalence_digest,
            equivalence_contract: def.equivalence().descriptor(),
            reused: false,
            reuse_source: None,
            reconsidered: false,
            pruned_edges: current.pruned_edges.clone(),
            computation_key: Some(key),
            attempt_id: current.attempt_id,
        })))
    }

    fn resolve_comp_walk_readonly(
        &self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        walked: &BTreeMap<NodeId, WalkNode>,
        now: Duration,
    ) -> WalkNode {
        let summary = self.inspect_comp_ports(comp, def, walked, self.engine.binding(&comp.id));
        if summary.readiness != AggregateReadiness::Ready {
            return WalkNode::Blocked {
                reasons: summary.block_reasons,
            };
        }

        let key = compute_computation_key(comp, def, &summary.dependencies);
        let cached = self.engine.cached_slot(key, def.cache_policy());
        let slot = cached.as_ref();
        let reuse_in = build_reuse_check_input(def, comp, key, &summary.dependencies, slot, false);
        match evaluate_cache_reuse(reuse_in) {
            ReuseCheckOutcome::BlockedByConflict => {
                return WalkNode::Blocked {
                    reasons: conflict_block_reasons(slot, key),
                };
            }
            ReuseCheckOutcome::Reuse => {
                if let Some(CatalogSlot::Validated(entry)) = slot {
                    let source = determine_reuse_source(self.engine.binding(&comp.id), entry, comp);
                    let pruned_edges = self
                        .targets
                        .get(&comp.id)
                        .and_then(|rt| rt.last_published.as_ref())
                        .filter(|p| p.computation_key == Some(key))
                        .map(|p| p.pruned_edges.clone())
                        .unwrap_or_default();
                    return WalkNode::Available(Box::new(WalkAvailable {
                        artifact_id: entry.value.artifact_id(),
                        value: entry.value.clone(),
                        equivalence_digest: entry.equivalence_digest,
                        equivalence_contract: entry.equivalence_contract.clone(),
                        reused: true,
                        reuse_source: Some(source),
                        reconsidered: false,
                        pruned_edges,
                        computation_key: Some(key),
                        attempt_id: Some(entry.attempt_id),
                    }));
                }
            }
            ReuseCheckOutcome::Miss(_) => {
                if slot.is_none()
                    && let Some(current) = self.published_value(comp, def, key)
                {
                    return current;
                }
            }
        }

        if let Some(profile) = def.external_profile() {
            return self.external_walk(comp, profile, key);
        }

        if let Some(&att_id) = self
            .in_flight_by_key
            .get(&(comp.workspace.clone(), key, false))
            && let Some(att) = self.attempts.get(&att_id)
            && !att.authority.is_cancelled()
            && !att.is_speculative
        {
            return WalkNode::Running {
                attempt_id: att_id,
                lifecycle: att.lifecycle,
                progress: att.progress,
                progress_message: att.progress_message.clone(),
            };
        }
        if let Some(rt) = self.targets.get(&comp.id)
            && let Some(deadline) = rt.debounce_deadline
            && now < deadline
        {
            let rem_ms =
                u64::try_from(deadline.saturating_sub(now).as_millis()).unwrap_or(u64::MAX);
            return WalkNode::Debouncing {
                remaining_ms: rem_ms,
            };
        }
        if let Some(latched) = self.latched_failures.get(&(comp.id.clone(), key)) {
            return WalkNode::Failed {
                failure: latched.failure.clone(),
            };
        }
        WalkNode::ManualIdle
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn step_target_strict(
        &mut self,
        target_node: &NodeId,
        force: ForceMode,
        trigger_manual: bool,
        consumers: &[ConsumerRef],
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<TargetStepOutcome, CoordinatorError> {
        let Some(reachable) = self.engine.graph().reachable_subgraph(target_node) else {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: target_node.clone(),
            }));
        };
        let target_gen = self.target_gen(target_node);
        if trigger_manual && let Some(rt) = self.targets.get_mut(target_node) {
            rt.manual_triggered_gen = Some(target_gen);
        }

        let mut walked = BTreeMap::new();
        let mut target_attempt = None;
        for node_id in &reachable {
            let Some(graph_node) = self.engine.graph().node(node_id).cloned() else {
                continue;
            };
            let res = match graph_node {
                GraphNode::Input(inp) => self.resolve_input_walk(&inp),
                GraphNode::Computation(comp) => {
                    let Some(def) = self.engine.graph().definition(&comp.computation).cloned()
                    else {
                        continue;
                    };
                    let force_this = should_force_node(force, &def, &comp.id, target_node);
                    let r = self.step_computation_node_strict(
                        &comp,
                        &def,
                        target_node,
                        force_this,
                        trigger_manual,
                        consumers,
                        &walked,
                        now,
                        inner,
                        actions,
                    )?;
                    if let WalkNode::Running { attempt_id, .. } = &r {
                        target_attempt = Some(*attempt_id);
                    }
                    r
                }
            };
            walked.insert(node_id.clone(), res);
        }

        let final_state = walked.get(target_node).unwrap_or(&EMPTY_BLOCKED);
        match final_state {
            WalkNode::Available(avail) => {
                let target_id = self
                    .engine
                    .graph()
                    .node(target_node)
                    .map(GraphNode::target_id)
                    .ok_or_else(|| {
                        CoordinatorError::Eval(EvalError::UnknownNode {
                            node: target_node.clone(),
                        })
                    })?;
                let snap = self.snapshot_from_available(
                    target_id,
                    ReadMode::Strict,
                    target_gen,
                    self.engine.revision(),
                    avail,
                );
                Ok(TargetStepOutcome::Ready(Box::new(snap)))
            }
            WalkNode::Running { attempt_id, .. } => Ok(TargetStepOutcome::InFlight(*attempt_id)),
            WalkNode::Debouncing { .. } => Ok(TargetStepOutcome::Debouncing),
            WalkNode::Failed { .. } | WalkNode::Unavailable { .. } | WalkNode::Blocked { .. }
                if self.has_running_or_debouncing_upstream(target_node, &walked) =>
            {
                Ok(TargetStepOutcome::WaitingUpstream(target_attempt))
            }
            WalkNode::ManualIdle
            | WalkNode::Failed { .. }
            | WalkNode::Unavailable { .. }
            | WalkNode::Blocked { .. }
            | WalkNode::IntentionallyAbsent => {
                let snap = self.inspect_target_snapshot(target_node, ReadMode::Strict, now)?;
                Ok(TargetStepOutcome::Terminal(Box::new(snap)))
            }
        }
    }

    /// Claim the forced execution of `key` for the requests waiting on `target`.
    ///
    /// A request is stepped again whenever an upstream node finishes. Without this record every
    /// step would force the finished node again, and the request would never complete.
    pub(super) fn consume_force(
        &mut self,
        target: &NodeId,
        scope: Option<TransientScopeId>,
        node: &NodeId,
        key: ComputationKey,
    ) -> bool {
        let work = (node.clone(), key);
        let mut outstanding = false;
        for request in self.requests.values_mut() {
            if &request.target == target
                && request.transient_scope == scope
                && request.force != ForceMode::None
            {
                outstanding |= request.forced.insert(work.clone());
            }
        }
        outstanding
    }

    fn has_running_or_debouncing_upstream(
        &self,
        node_id: &NodeId,
        walked: &BTreeMap<NodeId, WalkNode>,
    ) -> bool {
        let Some(reachable) = self.engine.graph().reachable_subgraph(node_id) else {
            return false;
        };
        reachable.iter().any(|id| {
            id != node_id
                && matches!(
                    walked.get(id),
                    Some(WalkNode::Running { .. } | WalkNode::Debouncing { .. })
                )
        })
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn step_computation_node_strict(
        &mut self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        requesting_target: &NodeId,
        force_this: bool,
        trigger_manual: bool,
        consumers: &[ConsumerRef],
        walked: &BTreeMap<NodeId, WalkNode>,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<WalkNode, CoordinatorError> {
        let prior = self.engine.binding(&comp.id).cloned();
        let summary = self.inspect_comp_ports(comp, def, walked, prior.as_ref());

        // Attach requesting_target & consumers to any running upstream attempts!
        for up_att in &summary.running_upstream_attempts {
            if let Some(att) = self.attempts.get_mut(up_att) {
                att.dependent_targets.insert(requesting_target.clone());
                for c in consumers {
                    att.consumers.insert(c.clone());
                }
            }
        }

        if summary.readiness != AggregateReadiness::Ready {
            return Ok(WalkNode::Blocked {
                reasons: summary.block_reasons,
            });
        }

        let key = compute_computation_key(comp, def, &summary.dependencies);
        let force_this = force_this && self.consume_force(requesting_target, None, &comp.id, key);
        let lookup = self.engine.lookup(key, def);
        let slot = lookup.slot;
        let reuse_in = build_reuse_check_input(
            def,
            comp,
            key,
            &summary.dependencies,
            slot.as_ref(),
            force_this,
        );

        match evaluate_cache_reuse(reuse_in) {
            ReuseCheckOutcome::BlockedByConflict => {
                return Ok(WalkNode::Blocked {
                    reasons: conflict_block_reasons(slot.as_ref(), key),
                });
            }
            ReuseCheckOutcome::Reuse => {
                let Some(CatalogSlot::Validated(entry)) = slot else {
                    unreachable!("reuse requires a validated slot");
                };
                self.engine.catalog_mut().reused(&entry, def.cache_policy());
                return Ok(self.apply_reused_strict_entry(
                    comp,
                    key,
                    &entry,
                    lookup.from_storage,
                    prior.as_ref(),
                    summary.dependencies,
                    summary.pruned_edges,
                    actions,
                ));
            }
            ReuseCheckOutcome::Miss(_) => {}
        }

        // A local target recomputes after its value is evicted. Repeating external work would
        // cost money, so its published value stays valid for direct requests too.
        if !force_this
            && (requesting_target != &comp.id || def.is_external())
            && slot.is_none()
            && let Some(current) = self.published_value(comp, def, key)
        {
            return Ok(current);
        }

        // No request, retry, subscription or manual trigger can start external work (A11).
        if let Some(profile) = def.external_profile() {
            return Ok(self.external_walk(comp, profile, key));
        }

        // Coalesce with an active compatible in-flight attempt (promoting speculative prefetch if matched)!
        if !force_this
            && let Some(walk_running) =
                self.try_coalesce_in_flight(comp, key, consumers, requesting_target, actions)
        {
            return Ok(walk_running);
        }

        if !force_this && let Some(latched) = self.latched_failures.get(&(comp.id.clone(), key)) {
            return Ok(WalkNode::Failed {
                failure: latched.failure.clone(),
            });
        }

        // Policy gating (Manual / Debounced / LatestOnly).
        if let Some(gated) = self.check_execution_policy_gate(comp, force_this, trigger_manual, now)
        {
            return Ok(gated);
        }

        let node_gen = self.target_gen(&comp.id);
        let attempt_id = self.admit_attempt(
            comp,
            def,
            key,
            AttemptKind::Strict {
                needs_repair: needs_provenance_repair(reuse_in),
            },
            node_gen,
            summary.dependencies,
            summary.invocation_inputs,
            None,
            prior,
            consumers,
            requesting_target,
            inner,
            actions,
        )?;

        let lifecycle = self
            .attempts
            .get(&attempt_id)
            .map_or(AttemptLifecycle::Queued, |a| a.lifecycle);
        Ok(WalkNode::Running {
            attempt_id,
            lifecycle,
            progress: None,
            progress_message: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_reused_strict_entry(
        &mut self,
        comp: &ComputationNode,
        key: ComputationKey,
        entry: &CatalogEntry,
        from_storage: bool,
        prior: Option<&NodeBinding>,
        dependencies: BTreeMap<PortName, DependencyEvidence>,
        pruned_edges: Vec<PrunedEdge>,
        actions: &mut Vec<OutboundAction>,
    ) -> WalkNode {
        let source = if from_storage {
            ReuseSource::Persistent
        } else {
            determine_reuse_source(prior, entry, comp)
        };
        let output_changed = prior.is_none_or(|prev| {
            prev.equivalence_digest != entry.equivalence_digest
                || prev.equivalence_contract != entry.equivalence_contract
        });
        self.engine.set_binding(
            comp.id.clone(),
            NodeBinding {
                computation_key: key,
                artifact_id: entry.value.artifact_id(),
                equivalence_digest: entry.equivalence_digest,
                equivalence_contract: entry.equivalence_contract.clone(),
                dependencies,
            },
        );
        self.record_last_good_comp(
            comp,
            &entry.value,
            entry.equivalence_digest,
            entry.equivalence_contract.clone(),
            Some(key),
        );

        let node_gen = self.target_gen(&comp.id);
        let should_emit = self
            .targets
            .get(&comp.id)
            .and_then(|rt| rt.last_published.as_ref())
            .is_none_or(|p| p.generation != node_gen || p.artifact_id != entry.value.artifact_id());

        if let Some(rt) = self.targets.get_mut(&comp.id) {
            rt.last_published = Some(PublishedCurrent {
                generation: node_gen,
                attempt_id: Some(entry.attempt_id),
                computation_key: Some(key),
                artifact_id: entry.value.artifact_id(),
                equivalence_digest: entry.equivalence_digest,
                value: entry.value.clone(),
                pruned_edges: pruned_edges.clone(),
            });
        }
        if should_emit {
            // A request steps the whole graph again after each upstream result, so count the
            // first reuse of a generation only.
            if let Some(profiler) = self.engine.profiler_mut() {
                profiler.record_reuse(comp);
            }
            self.emit_to_subscribers(
                &comp.id,
                node_gen,
                EventKind::ResultPublished {
                    attempt_id: Some(entry.attempt_id),
                    computation_key: Some(key),
                    artifact_id: entry.value.artifact_id(),
                    freshness: Freshness::Current,
                    reused: true,
                },
                actions,
            );
        }

        WalkNode::Available(Box::new(WalkAvailable {
            artifact_id: entry.value.artifact_id(),
            value: entry.value.clone(),
            equivalence_digest: entry.equivalence_digest,
            equivalence_contract: entry.equivalence_contract.clone(),
            reused: true,
            reuse_source: Some(source),
            reconsidered: output_changed,
            pruned_edges,
            computation_key: Some(key),
            attempt_id: Some(entry.attempt_id),
        }))
    }

    fn try_coalesce_in_flight(
        &mut self,
        comp: &ComputationNode,
        key: ComputationKey,
        consumers: &[ConsumerRef],
        requesting_target: &NodeId,
        actions: &mut Vec<OutboundAction>,
    ) -> Option<WalkNode> {
        let &att_id = self
            .in_flight_by_key
            .get(&(comp.workspace.clone(), key, false))?;
        let (is_speculative, active) = self
            .attempts
            .get(&att_id)
            .map(|a| (a.is_speculative, a.authority == AttemptAuthority::Active))?;
        if !active {
            return None;
        }
        if is_speculative {
            self.promote_speculative_attempt(att_id, comp, consumers, requesting_target, actions);
        } else if let Some(att) = self.attempts.get_mut(&att_id) {
            for c in consumers {
                att.consumers.insert(c.clone());
            }
            att.dependent_targets.insert(requesting_target.clone());
        }
        let att = self.attempts.get(&att_id)?;
        let lifecycle = att.lifecycle;
        let progress = att.progress;
        let progress_message = att.progress_message.clone();
        if let Some(rt) = self.targets.get_mut(&comp.id) {
            rt.active_strict_attempt = Some(att_id);
        }
        Some(WalkNode::Running {
            attempt_id: att_id,
            lifecycle,
            progress,
            progress_message,
        })
    }

    fn check_execution_policy_gate(
        &mut self,
        comp: &ComputationNode,
        force_this: bool,
        trigger_manual: bool,
        now: Duration,
    ) -> Option<WalkNode> {
        let policy = self.policy_for(&comp.id);
        let node_gen = self.target_gen(&comp.id);

        if policy.execution == ExecutionPolicy::Manual && !force_this && !trigger_manual {
            let triggered = self
                .targets
                .get(&comp.id)
                .is_some_and(|rt| rt.manual_triggered_gen == Some(node_gen));
            if !triggered {
                return Some(WalkNode::ManualIdle);
            }
        }
        if let Some(rt) = self.targets.get(&comp.id)
            && let Some(deadline) = rt.debounce_deadline
            && now < deadline
            && !force_this
        {
            let rem_ms =
                u64::try_from(deadline.saturating_sub(now).as_millis()).unwrap_or(u64::MAX);
            return Some(WalkNode::Debouncing {
                remaining_ms: rem_ms,
            });
        }
        if policy.execution == ExecutionPolicy::LatestOnly
            && !force_this
            && let Some(running_att) = self
                .attempts
                .values()
                .find(|a| {
                    a.node_id == comp.id
                        && !a.kind.is_provisional()
                        && !a.is_speculative
                        && a.lifecycle == AttemptLifecycle::Running
                })
                .map(|a| a.attempt_id)
        {
            if let Some(rt) = self.targets.get_mut(&comp.id) {
                rt.latest_only_pending = true;
            }
            return Some(WalkNode::Running {
                attempt_id: running_att,
                lifecycle: AttemptLifecycle::Running,
                progress: None,
                progress_message: None,
            });
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    fn admit_attempt(
        &mut self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        key: ComputationKey,
        kind: AttemptKind,
        origin_generation: Generation,
        dependencies: BTreeMap<PortName, DependencyEvidence>,
        invocation_inputs: BTreeMap<PortName, ResolvedPortValue>,
        provisional_info: Option<ProvisionalInfo>,
        prior_binding: Option<NodeBinding>,
        consumers: &[ConsumerRef],
        requesting_target: &NodeId,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<AttemptId, CoordinatorError> {
        self.admit_attempt_with_class(
            comp,
            def,
            key,
            kind,
            false,
            origin_generation,
            dependencies,
            invocation_inputs,
            provisional_info,
            prior_binding,
            consumers,
            requesting_target,
            inner,
            actions,
        )
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(super) fn admit_attempt_with_class(
        &mut self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        key: ComputationKey,
        kind: AttemptKind,
        is_speculative: bool,
        origin_generation: Generation,
        dependencies: BTreeMap<PortName, DependencyEvidence>,
        invocation_inputs: BTreeMap<PortName, ResolvedPortValue>,
        provisional_info: Option<ProvisionalInfo>,
        prior_binding: Option<NodeBinding>,
        consumers: &[ConsumerRef],
        requesting_target: &NodeId,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<AttemptId, CoordinatorError> {
        let pool_id = self.pool_id_for(&comp.id);
        let will_queue = self.pool_will_queue(&pool_id, is_speculative);
        if will_queue {
            self.ensure_pool_queue_room(
                &pool_id,
                &comp.id,
                origin_generation,
                is_speculative,
                actions,
            )?;
        }

        let attempt_id = self
            .engine
            .catalog_mut()
            .allocate_attempt()
            .ok_or(CoordinatorError::Eval(EvalError::AttemptIdExhausted))?;

        let is_provisional = kind.is_provisional();
        let is_transient = kind.is_transient();
        let consumer_set = if is_speculative || is_transient {
            consumers.iter().cloned().collect()
        } else {
            self.collect_attempt_consumers(&comp.id, is_provisional, consumers)
        };
        let priority = if is_speculative {
            Priority::Background
        } else {
            self.effective_priority_for_consumers(&comp.id, &consumer_set)
        };

        let token = CancellationToken::new();
        let job = ExecutionJob::new(
            attempt_id,
            comp.id.clone(),
            GraphNode::Computation(comp.clone()).target_id(),
            comp.scope.clone(),
            comp.parameters.clone(),
            invocation_inputs,
            def.clone(),
            key,
            is_provisional,
            is_transient,
            is_speculative,
            pool_id.clone(),
            priority,
            token.clone(),
            inner.make_progress_reporter(attempt_id),
        );

        let lifecycle = if will_queue {
            AttemptLifecycle::Queued
        } else {
            AttemptLifecycle::Running
        };
        let mut dep_targets = BTreeSet::new();
        dep_targets.insert(requesting_target.clone());

        let supersession = if is_speculative || is_transient {
            SupersessionPolicy::CancelCooperative
        } else {
            self.policy_for(&comp.id).supersession
        };

        self.attempts.insert(
            attempt_id,
            ActiveAttempt {
                attempt_id,
                node_id: comp.id.clone(),
                workspace: comp.workspace.clone(),
                pool: pool_id.clone(),
                computation_key: key,
                origin_epoch: self.config.session_epoch,
                origin_generation,
                kind,
                is_speculative,
                authority: AttemptAuthority::Active,
                supersession,
                dependencies,
                provisional_info,
                cancellation: token,
                lifecycle,
                progress: None,
                progress_message: None,
                consumers: consumer_set,
                dependent_targets: dep_targets,
                prior_binding,
                origin: EvidenceOrigin::Computed,
                timing: self.engine.admit_timing(),
            },
        );
        self.in_flight_by_key
            .insert((comp.workspace.clone(), key, is_provisional), attempt_id);

        if !is_speculative
            && !is_transient
            && let Some(rt) = self.targets.get_mut(&comp.id)
        {
            if is_provisional {
                rt.active_provisional_attempt = Some(attempt_id);
            } else {
                rt.active_strict_attempt = Some(attempt_id);
                rt.latest_only_pending = false;
            }
        }
        if will_queue {
            self.next_enqueue_seq = self.next_enqueue_seq.saturating_add(1);
            let enqueue_seq = self.next_enqueue_seq;
            if let Some(pool) = self.pools.get_mut(&pool_id) {
                let enqueued_at_dispatch = pool.dispatch_seq;
                pool.ready_queue.push(QueuedJob {
                    attempt_id,
                    enqueue_seq,
                    enqueued_at_dispatch,
                    job,
                });
            }
            if is_speculative {
                self.speculative_queued_count = self.speculative_queued_count.saturating_add(1);
            }
            if !self.defer_pool_pump {
                self.pump_pool_queue(&pool_id, actions);
            }
        } else {
            if let Some(pool) = self.pools.get_mut(&pool_id) {
                pool.running_count = pool.running_count.saturating_add(1);
                pool.dispatch_seq = pool.dispatch_seq.saturating_add(1);
                if is_speculative {
                    pool.speculative_running_count =
                        pool.speculative_running_count.saturating_add(1);
                }
            }
            if is_speculative {
                self.speculative_running_count = self.speculative_running_count.saturating_add(1);
            }
            actions.push(OutboundAction::Submit {
                pool: pool_id,
                attempt_id,
                job: Box::new(job),
            });
        }
        if !is_speculative && !is_transient {
            self.emit_to_mode_subscribers(
                &comp.id,
                is_provisional.then_some(ReadMode::Preview),
                origin_generation,
                EventKind::WorkStarted {
                    attempt_id,
                    computation_key: key,
                    is_provisional,
                },
                actions,
            );
        }
        Ok(attempt_id)
    }

    fn collect_attempt_consumers(
        &self,
        node_id: &NodeId,
        is_provisional: bool,
        consumers: &[ConsumerRef],
    ) -> BTreeSet<ConsumerRef> {
        let mut set: BTreeSet<ConsumerRef> = consumers.iter().cloned().collect();
        for sub in self.subscriptions.values() {
            if &sub.target == node_id && (!is_provisional || sub.mode == ReadMode::Preview) {
                set.insert(ConsumerRef::Subscription(sub.id));
            }
        }
        set
    }

    // ------------------------------------------------------------------------
    // Provisional Preview Planning & Dispatch
    // ------------------------------------------------------------------------

    fn plan_preview_for_node(
        &self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        walked: &BTreeMap<NodeId, WalkNode>,
        strict_status: StrictReadStatus,
    ) -> Option<PreviewPlan> {
        let PreviewPolicy::Enabled(rule) = self.policy_for(&comp.id).preview else {
            return None;
        };
        // A preview of an external node would itself be external work.
        if def.is_external() {
            return None;
        }

        let mut acc = PreviewAccumulator::default();
        for (port_name, port_spec) in def.ports() {
            let binding = comp
                .bindings
                .get(port_name)
                .unwrap_or(&PortBinding::IntentionallyAbsent);
            if !self
                .resolve_preview_port(comp, &rule, port_name, port_spec, binding, walked, &mut acc)
            {
                return None;
            }
        }

        let final_verdict = evaluate_preview_eligibility(PreviewEligibilityInput {
            preview_mode_requested: true,
            preview_rule_enabled: acc.substituted_any,
            upstream_state_eligible: acc.primary_reason.is_some(),
            prior_evidence_exists: acc.oldest_source_rev.is_some(),
            prior_not_conflicted: true,
            workspace_matches: true,
            scope_matches: true,
            schema_and_contract_matches: true,
            other_ports_ready: true,
        });
        if final_verdict != PreviewEligibility::EligibleProvisional {
            return None;
        }

        let source_revision = acc.oldest_source_rev?;
        let current_rev = self.engine.revision();
        let provisional_key = compute_provisional_key(comp, def, &acc.actual_deps);
        Some(PreviewPlan {
            provisional_key,
            dependencies: acc.actual_deps,
            invocation_inputs: acc.invocation_inputs,
            info: ProvisionalInfo {
                actual_inputs: acc.actual_refs,
                desired_inputs: acc.desired_inputs,
                source_revision,
                age_revisions: current_rev.get().saturating_sub(source_revision.get()),
                reused_preview: false,
                reason: acc.primary_reason?,
                strict_status,
            },
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_preview_port(
        &self,
        comp: &ComputationNode,
        rule: &PreviewRule,
        port_name: &PortName,
        port_spec: &crate::computation::PortSpec,
        binding: &PortBinding,
        walked: &BTreeMap<NodeId, WalkNode>,
        acc: &mut PreviewAccumulator,
    ) -> bool {
        match binding {
            PortBinding::IntentionallyAbsent => {
                if port_spec.kind == PortKind::Required {
                    return false;
                }
                acc.record_absent(port_name, None, self.engine.revision());
                true
            }
            PortBinding::Node(up_id) => {
                let up_state = walked.get(up_id).unwrap_or(&EMPTY_BLOCKED);
                match up_state {
                    WalkNode::Available(avail) => {
                        acc.record_current_available(
                            port_name,
                            up_id,
                            avail,
                            self.engine.revision(),
                        );
                        true
                    }
                    WalkNode::IntentionallyAbsent if port_spec.kind == PortKind::Optional => {
                        acc.record_absent(port_name, Some(up_id), self.engine.revision());
                        true
                    }
                    _ => self.try_substitute_stale_port(
                        comp, rule, port_name, port_spec, up_id, up_state, acc,
                    ),
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_substitute_stale_port(
        &self,
        comp: &ComputationNode,
        rule: &PreviewRule,
        port_name: &PortName,
        port_spec: &crate::computation::PortSpec,
        up_id: &NodeId,
        up_state: &WalkNode,
        acc: &mut PreviewAccumulator,
    ) -> bool {
        let Some((prov_reason, desired_label, upstream_failure, state_allowed)) =
            self.classify_stale_upstream(up_id, up_state, rule)
        else {
            return false;
        };

        let prior = self.last_good.get(up_id);
        let not_conflicted = prior.is_some_and(|p| {
            p.computation_key.is_none_or(|k| {
                !matches!(
                    self.engine.catalog().get(&k),
                    Some(CatalogSlot::Conflicted(_))
                )
            })
        });
        let workspace_ok = prior.is_some_and(|p| p.workspace == comp.workspace);
        let schema_ok = prior.is_some_and(|p| p.schema == port_spec.schema);
        let scope_ok = !rule.require_matching_scope
            || prior.is_some_and(|p| {
                self.engine.graph().node(up_id).is_some_and(|gn| match gn {
                    GraphNode::Input(_) => true,
                    GraphNode::Computation(up_c) => up_c.scope == p.scope,
                })
            });

        let verdict = evaluate_preview_eligibility(PreviewEligibilityInput {
            preview_mode_requested: true,
            preview_rule_enabled: rule.allow_stale_ports.contains(port_name),
            upstream_state_eligible: state_allowed,
            prior_evidence_exists: prior.is_some(),
            prior_not_conflicted: not_conflicted,
            workspace_matches: workspace_ok,
            scope_matches: scope_ok,
            schema_and_contract_matches: schema_ok,
            other_ports_ready: true,
        });
        if verdict != PreviewEligibility::EligibleProvisional {
            return false;
        }
        let Some(good) = prior else {
            return false;
        };

        acc.record_provisional(
            port_name,
            up_id,
            good,
            prov_reason,
            desired_label,
            upstream_failure,
        );
        true
    }

    pub(super) fn classify_stale_upstream(
        &self,
        up_id: &NodeId,
        up_state: &WalkNode,
        rule: &PreviewRule,
    ) -> Option<(ProvisionalReason, Option<String>, Option<FailureInfo>, bool)> {
        match up_state {
            WalkNode::Unavailable {
                reason: UnavailabilityReason::Pending { desired },
            } => Some((
                ProvisionalReason::UpstreamPending,
                desired.clone(),
                None,
                rule.allow_on_pending,
            )),
            WalkNode::Running { .. } | WalkNode::Debouncing { .. } => Some((
                ProvisionalReason::UpstreamRunning,
                Some(format!("gen:{}", self.target_gen(up_id).get())),
                None,
                rule.allow_on_pending,
            )),
            WalkNode::Failed { failure } => Some((
                ProvisionalReason::UpstreamFailed,
                None,
                Some(failure.clone()),
                rule.allow_on_failed,
            )),
            WalkNode::Blocked { reasons } => {
                for r in reasons {
                    if let BlockReason::FailedInput { failure, .. }
                    | BlockReason::FailedDependency { failure, .. } = r
                    {
                        return Some((
                            ProvisionalReason::UpstreamFailed,
                            None,
                            Some(failure.clone()),
                            rule.allow_on_failed,
                        ));
                    }
                }
                for r in reasons {
                    if let BlockReason::UnavailableDependency {
                        reason: UnavailabilityReason::Pending { desired },
                        ..
                    } = r
                    {
                        return Some((
                            ProvisionalReason::UpstreamPending,
                            desired.clone(),
                            None,
                            rule.allow_on_pending,
                        ));
                    }
                    if let BlockReason::ExternalResultRequired { status, .. } = r {
                        let reason = if status.is_submitted() {
                            ProvisionalReason::UpstreamRunning
                        } else {
                            ProvisionalReason::UpstreamPending
                        };
                        return Some((
                            reason,
                            Some(format!("gen:{}", self.target_gen(up_id).get())),
                            None,
                            rule.allow_on_pending,
                        ));
                    }
                }
                None
            }
            _ => None,
        }
    }

    pub(super) fn ensure_target_preview(
        &mut self,
        node_id: &NodeId,
        consumers: &[ConsumerRef],
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<PreviewEnsureOutcome, CoordinatorError> {
        let Some(GraphNode::Computation(comp)) = self.engine.graph().node(node_id).cloned() else {
            return Ok(PreviewEnsureOutcome::NotApplicable);
        };
        let Some(def) = self.engine.graph().definition(&comp.computation).cloned() else {
            return Ok(PreviewEnsureOutcome::NotApplicable);
        };

        let (walked, strict_status) = self.walk_strict_readonly(node_id, now);
        if matches!(walked.get(node_id), Some(WalkNode::Available(_))) {
            let snap = self.inspect_target_snapshot(node_id, ReadMode::Preview, now)?;
            return Ok(PreviewEnsureOutcome::Ready(Box::new(snap)));
        }
        let Some(plan) = self.plan_preview_for_node(&comp, &def, &walked, strict_status) else {
            return Ok(PreviewEnsureOutcome::NotApplicable);
        };

        let generation = self.target_gen(node_id);
        let (work_status, failure, block_reasons) = self.extract_non_current_status(
            node_id,
            walked.get(node_id).unwrap_or(&EMPTY_BLOCKED),
            &walked,
            now,
        );

        if let Some(cached) =
            self.previews
                .lookup_compatible(&plan.provisional_key, &comp, &def, &plan.dependencies)
        {
            let mut info = plan.info;
            info.reused_preview = true;
            if let Some(rt) = self.targets.get_mut(node_id) {
                rt.last_provisional = Some(PublishedProvisional {
                    provisional_key: cached.provisional_key,
                    attempt_id: cached.attempt_id,
                    artifact_id: cached.value.artifact_id(),
                    equivalence_digest: cached.equivalence_digest,
                    value: cached.value.clone(),
                });
            }
            let snap = TargetSnapshot {
                target: GraphNode::Computation(comp).target_id(),
                read_mode: ReadMode::Preview,
                freshness: Freshness::Provisional,
                work_status,
                session_epoch: self.config.session_epoch,
                generation,
                snapshot_revision: self.engine.revision(),
                value: Some(cached.value.clone()),
                artifact_id: Some(cached.value.artifact_id()),
                equivalence_digest: Some(cached.equivalence_digest),
                computation_key: Some(cached.provisional_key),
                attempt_id: Some(cached.attempt_id),
                provisional: Some(info),
                transient_scope: None,
                failure,
                block_reasons,
                reused: true,
                reuse_source: None,
                pruned_edges: Vec::new(),
            };
            self.emit_to_mode_subscribers(
                node_id,
                Some(ReadMode::Preview),
                generation,
                EventKind::ResultPublished {
                    attempt_id: Some(cached.attempt_id),
                    computation_key: Some(cached.provisional_key),
                    artifact_id: cached.value.artifact_id(),
                    freshness: Freshness::Provisional,
                    reused: true,
                },
                actions,
            );
            return Ok(PreviewEnsureOutcome::Ready(Box::new(snap)));
        }

        let key_tuple = (comp.workspace.clone(), plan.provisional_key, true);
        if let Some(&att_id) = self.in_flight_by_key.get(&key_tuple)
            && let Some(att) = self.attempts.get_mut(&att_id)
            && att.authority == AttemptAuthority::Active
            && !att.kind.is_transient()
        {
            for c in consumers {
                att.consumers.insert(c.clone());
            }
            att.dependent_targets.insert(node_id.clone());
            return Ok(PreviewEnsureOutcome::InFlight(att_id));
        }

        let attempt_id = self.admit_attempt(
            &comp,
            &def,
            plan.provisional_key,
            AttemptKind::Provisional,
            generation,
            plan.dependencies,
            plan.invocation_inputs,
            Some(plan.info),
            None,
            consumers,
            node_id,
            inner,
            actions,
        )?;
        Ok(PreviewEnsureOutcome::InFlight(attempt_id))
    }

    // ------------------------------------------------------------------------
    // Atomic Attempt Completion, Failure & Publication Authority
    // ------------------------------------------------------------------------

    fn handle_attempt_complete(
        &mut self,
        attempt_id: AttemptId,
        outcome: ExecutionOutcome,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        let Some(att) = self.attempts.remove(&attempt_id) else {
            return;
        };
        self.record_run(&att, &outcome);

        if att.lifecycle == AttemptLifecycle::Running {
            if let Some(pool) = self.pools.get_mut(&att.pool) {
                pool.running_count = pool.running_count.saturating_sub(1);
                if att.is_speculative {
                    pool.speculative_running_count =
                        pool.speculative_running_count.saturating_sub(1);
                }
            }
            if att.is_speculative {
                self.speculative_running_count = self.speculative_running_count.saturating_sub(1);
            }
        }
        let key_tuple = (
            att.workspace.clone(),
            att.computation_key,
            att.kind.is_provisional(),
        );
        if self.in_flight_by_key.get(&key_tuple) == Some(&attempt_id) {
            self.in_flight_by_key.remove(&key_tuple);
        }
        let was_active_for_target = !att.is_speculative
            && !att.kind.is_transient()
            && self.targets.get(&att.node_id).is_some_and(|rt| {
                if att.kind.is_provisional() {
                    rt.active_provisional_attempt == Some(attempt_id)
                } else {
                    rt.active_strict_attempt == Some(attempt_id)
                }
            });
        if let Some(rt) = self.targets.get_mut(&att.node_id) {
            if rt.active_strict_attempt == Some(attempt_id) {
                rt.active_strict_attempt = None;
            }
            if rt.active_provisional_attempt == Some(attempt_id) {
                rt.active_provisional_attempt = None;
            }
        }

        if self.shutdown {
            return;
        }

        let prev_defer = self.defer_pool_pump;
        self.defer_pool_pump = true;

        if att.is_speculative {
            self.handle_speculative_complete(&att, outcome, now, inner, actions);
        } else if let Some(scope_id) = att.kind.transient_scope() {
            self.handle_transient_complete(&att, scope_id, outcome, now, inner, actions);
        } else {
            match outcome {
                ExecutionOutcome::Cancelled => {
                    self.emit_to_subscribers(
                        &att.node_id,
                        att.origin_generation,
                        EventKind::WorkCancelled {
                            attempt_id,
                            computation_key: att.computation_key,
                        },
                        actions,
                    );
                    self.resolve_requests_for_cancelled_attempt(&att, actions);
                    self.maybe_resume_latest_only(&att.node_id, now, inner, actions);
                }
                ExecutionOutcome::Failed(comp_err) => {
                    self.handle_attempt_failure(&att, &comp_err, now, inner, actions);
                }
                ExecutionOutcome::Completed(output_env) => {
                    self.handle_attempt_success(
                        &att,
                        was_active_for_target,
                        &output_env,
                        now,
                        inner,
                        actions,
                    );
                }
            }
        }

        self.defer_pool_pump = prev_defer;
        if !self.defer_pool_pump && !self.shutdown {
            self.pump_pool_queue(&att.pool, actions);
            self.pump_all_pools(actions);
        }
    }

    fn record_run(&mut self, att: &ActiveAttempt, outcome: &ExecutionOutcome) {
        let Some(timing) = att.timing else {
            return;
        };
        let Some(GraphNode::Computation(comp)) = self.engine.graph().node(&att.node_id).cloned()
        else {
            return;
        };
        let end = match outcome {
            _ if att.authority.is_cancelled() => RunEnd::Cancelled,
            ExecutionOutcome::Completed(_) => RunEnd::Completed,
            ExecutionOutcome::Failed(_) => RunEnd::Failed,
            ExecutionOutcome::Cancelled => RunEnd::Cancelled,
        };
        if let Some(profiler) = self.engine.profiler_mut() {
            profiler.record_run(
                &comp,
                timing,
                end,
                att.kind.is_provisional(),
                att.is_speculative,
            );
        }
    }

    fn handle_attempt_failure(
        &mut self,
        att: &ActiveAttempt,
        comp_err: &ComputationError,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        if att.authority != AttemptAuthority::Active {
            self.maybe_resume_latest_only(&att.node_id, now, inner, actions);
            return;
        }
        let failure = computation_error_to_failure(comp_err);
        if att.kind.is_provisional() {
            let generation = self.target_gen(&att.node_id);
            self.emit_to_mode_subscribers(
                &att.node_id,
                Some(ReadMode::Preview),
                generation,
                EventKind::WorkFailed {
                    attempt_id: att.attempt_id,
                    computation_key: att.computation_key,
                    failure: failure.clone(),
                    will_retry: false,
                },
                actions,
            );
            self.resolve_preview_requests_on_failure(att, &failure, now, actions);
            return;
        }

        let policy = self.policy_for(&att.node_id);
        let prev_retries = self
            .latched_failures
            .get(&(att.node_id.clone(), att.computation_key))
            .map_or(0, |lf| lf.auto_retries_used);
        let current_gen = self.target_gen(&att.node_id);
        let is_conflicted = matches!(
            self.engine.catalog().get(&att.computation_key),
            Some(CatalogSlot::Conflicted(_))
        );
        let decision = evaluate_retry_eligibility(RetryCheckInput {
            explicit_caller_retry: false,
            failure_is_retryable: failure.retryable,
            auto_retries_remaining: prev_retries < policy.retry.max_auto_retries
                && att.origin_generation == current_gen,
            active_attempt_exists: self.in_flight_by_key.contains_key(&(
                att.workspace.clone(),
                att.computation_key,
                false,
            )),
            is_conflicted,
            has_demand: !att.consumers.is_empty() || self.has_active_demand(&att.node_id),
        });

        let will_retry = decision == RetryDecision::StartNewAttempt;
        let next_retries = if will_retry {
            prev_retries.saturating_add(1)
        } else {
            prev_retries
        };
        self.latched_failures.insert(
            (att.node_id.clone(), att.computation_key),
            LatchedFailure {
                failure: failure.clone(),
                auto_retries_used: next_retries,
            },
        );
        self.engine.remove_binding(&att.node_id);

        self.emit_to_subscribers(
            &att.node_id,
            current_gen,
            EventKind::WorkFailed {
                attempt_id: att.attempt_id,
                computation_key: att.computation_key,
                failure,
                will_retry,
            },
            actions,
        );

        if will_retry {
            self.schedule_auto_retry(att, next_retries, policy.retry.backoff, now, inner, actions);
            return;
        }
        self.finalize_terminal_failure(att, now, inner, actions);
    }

    fn schedule_auto_retry(
        &mut self,
        att: &ActiveAttempt,
        next_retries: u32,
        backoff: Duration,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        if backoff.is_zero() {
            let consumers: Vec<ConsumerRef> = att.consumers.iter().cloned().collect();
            let _ = self.dispatch_retry_for_node(
                &att.node_id,
                att.computation_key,
                next_retries,
                &consumers,
                &att.dependent_targets,
                now,
                inner,
                actions,
            );
        } else {
            if let Some(rt) = self.targets.get_mut(&att.node_id) {
                rt.retry_backoff_deadline = Some(now.saturating_add(backoff));
            }
            actions.push(OutboundAction::NotifyTimer);
        }
    }

    /// Serve preview consumers of a target whose strict work ended without a result.
    ///
    /// Requests receive a preview or, when none is possible, the reason nothing is available.
    /// Leaving them pending would strand their callers, because no further event is coming.
    pub(super) fn settle_preview_demand(
        &mut self,
        target_node: &NodeId,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        let consumers: Vec<ConsumerRef> = self
            .subscriptions
            .values()
            .filter(|s| &s.target == target_node && s.mode == ReadMode::Preview)
            .map(|s| ConsumerRef::Subscription(s.id))
            .chain(
                self.requests
                    .values()
                    .filter(|r| {
                        &r.target == target_node
                            && r.transient_scope.is_none()
                            && r.mode == ReadMode::Preview
                    })
                    .map(|r| ConsumerRef::Request(r.id)),
            )
            .collect();
        if consumers.is_empty() {
            return;
        }
        let snapshot =
            match self.ensure_target_preview(target_node, &consumers, now, inner, actions) {
                Ok(PreviewEnsureOutcome::Ready(snap)) => Some(*snap),
                Ok(PreviewEnsureOutcome::InFlight(_)) => None,
                Ok(PreviewEnsureOutcome::NotApplicable) | Err(_) => self
                    .inspect_target_snapshot(target_node, ReadMode::Preview, now)
                    .ok(),
            };
        if let Some(snapshot) = snapshot {
            self.resolve_preview_requests_with_snapshot(target_node, &snapshot, actions);
        }
    }

    fn finalize_terminal_failure(
        &mut self,
        att: &ActiveAttempt,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        for target_node in &att.dependent_targets {
            self.resolve_strict_requests_for_target(target_node, now, actions);
            self.settle_preview_demand(target_node, now, inner, actions);
        }
        self.resolve_strict_requests_for_target(&att.node_id, now, actions);
        self.maybe_resume_latest_only(&att.node_id, now, inner, actions);
    }

    fn handle_attempt_success(
        &mut self,
        att: &ActiveAttempt,
        was_active_for_target: bool,
        output_env: &ValueEnvelope,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        let Some(GraphNode::Computation(comp)) = self.engine.graph().node(&att.node_id).cloned()
        else {
            return;
        };
        let Some(def) = self.engine.graph().definition(&comp.computation).cloned() else {
            return;
        };

        let equiv_digest = match validate_output(&comp.id, &def, output_env) {
            Ok(d) => d,
            Err(eval_err) => {
                self.handle_invalid_output(&comp.id, &eval_err, now, inner, actions);
                return;
            }
        };

        let equiv_contract = def.equivalence().descriptor();
        let conflict =
            self.retain_attempt_output(att, &comp, &def, output_env, equiv_digest, &equiv_contract);

        if att.kind.is_provisional() {
            self.finish_provisional_success(att, &comp, output_env, equiv_digest, now, actions);
            return;
        }

        let current_gen = self.target_gen(&comp.id);
        let desired_key = self.current_desired_key_for_node(&comp, &def, now);
        let pub_decision = evaluate_publication_authority(PublicationCheckInput {
            epoch_matches: att.origin_epoch == self.config.session_epoch,
            generation_matches: att.origin_generation == current_gen,
            key_matches: desired_key == Some(att.computation_key),
            attempt_matches: att.authority == AttemptAuthority::Active && was_active_for_target,
            is_cancelled: att.authority.is_cancelled(),
            is_provisional: att.kind.is_provisional(),
            output_valid: true,
            has_conflict: conflict.is_some(),
        });

        if pub_decision == PublicationDecision::PublishCurrent {
            self.publish_strict_success(
                att,
                &comp,
                current_gen,
                output_env,
                equiv_digest,
                &equiv_contract,
                now,
                inner,
                actions,
            );
        } else if let Some(c) = conflict {
            self.fail_requests_on_conflict(&comp.id, &c, now, actions);
        } else {
            self.maybe_resume_latest_only(&comp.id, now, inner, actions);
        }
    }

    fn handle_invalid_output(
        &mut self,
        node: &NodeId,
        eval_err: &EvalError,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        self.engine.remove_binding(node);
        let waiting_ids: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| &r.target == node && r.transient_scope.is_none())
            .map(|r| r.id)
            .collect();
        for req_id in waiting_ids {
            if let Some(req) = self.requests.remove(&req_id) {
                actions.push(OutboundAction::resolve_request(
                    req.slot,
                    Err(CoordinatorError::Eval(eval_err.clone())),
                ));
            }
        }
        self.maybe_resume_latest_only(node, now, inner, actions);
    }

    pub(super) fn retain_attempt_output(
        &mut self,
        att: &ActiveAttempt,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        output_env: &ValueEnvelope,
        equiv_digest: EquivalenceDigest,
        equiv_contract: &EquivalenceContractDescriptor,
    ) -> Option<crate::catalog::CatalogConflict> {
        let retention_permitted = !att.authority.is_cancelled()
            && (!att.authority.is_superseded()
                || att.supersession == SupersessionPolicy::CompleteForReuse);
        let cache_policy = def.cache_policy();
        let existing_conflict_check = !att.is_speculative
            && !att.kind.is_provisional()
            && self.engine.catalog().get(&att.computation_key).is_some();
        let decision = evaluate_m6_retention(M6RetentionInput {
            output_valid: true,
            is_cancelled: att.authority.is_cancelled(),
            retention_permitted,
            is_transient: att.kind.is_transient(),
            is_provisional: att.kind.is_provisional() && !att.kind.is_transient(),
            is_speculative: att.is_speculative,
            memory_cache_enabled: cache_policy.memory() || existing_conflict_check,
            persistent_cache_enabled: cache_policy.persistent(),
        });
        match decision {
            M6RetentionDecision::RetainMemoryAndPersistent
            | M6RetentionDecision::RetainPersistentOnly
            | M6RetentionDecision::RetainMemoryCatalogOnly => {
                let effective_policy = match decision {
                    M6RetentionDecision::RetainMemoryAndPersistent => CachePolicy::Combined,
                    M6RetentionDecision::RetainPersistentOnly => CachePolicy::Persistent,
                    M6RetentionDecision::RetainMemoryCatalogOnly => CachePolicy::InMemory,
                    M6RetentionDecision::RetainPreviewCacheOnly | M6RetentionDecision::Discard => {
                        unreachable!()
                    }
                };
                let entry = CatalogEntry {
                    computation_key: att.computation_key,
                    workspace: comp.workspace.clone(),
                    computation_kind: comp.computation.clone(),
                    computation_version: def.version(),
                    origin_target: GraphNode::Computation(comp.clone()).target_id(),
                    attempt_id: att.attempt_id,
                    value: output_env.clone(),
                    equivalence_contract: equiv_contract.clone(),
                    equivalence_digest: equiv_digest,
                    dependencies: att.dependencies.clone(),
                    origin: att.origin,
                };
                match self.engine.catalog_mut().retain_result(
                    entry,
                    att.kind.needs_repair(),
                    effective_policy,
                ) {
                    Ok(()) => None,
                    Err(conflict) => {
                        self.last_good.remove(&comp.id);
                        self.previews.invalidate_involving(&comp.id);
                        self.engine.remove_binding(&comp.id);
                        Some(conflict)
                    }
                }
            }
            M6RetentionDecision::RetainPreviewCacheOnly => {
                self.previews.insert(PreviewEntry {
                    provisional_key: att.computation_key,
                    workspace: comp.workspace.clone(),
                    node: comp.id.clone(),
                    computation_kind: comp.computation.clone(),
                    computation_version: def.version(),
                    scope: comp.scope.clone(),
                    attempt_id: att.attempt_id,
                    value: output_env.clone(),
                    equivalence_contract: equiv_contract.clone(),
                    equivalence_digest: equiv_digest,
                    dependencies: att.dependencies.clone(),
                    last_access_tick: 0,
                });
                None
            }
            M6RetentionDecision::Discard => None,
        }
    }

    fn finish_provisional_success(
        &mut self,
        att: &ActiveAttempt,
        comp: &ComputationNode,
        output_env: &ValueEnvelope,
        equiv_digest: EquivalenceDigest,
        now: Duration,
        actions: &mut Vec<OutboundAction>,
    ) {
        let pub_check = evaluate_publication_authority(PublicationCheckInput {
            epoch_matches: att.origin_epoch == self.config.session_epoch,
            generation_matches: att.origin_generation == self.target_gen(&comp.id),
            key_matches: true,
            attempt_matches: true,
            is_cancelled: att.authority.is_cancelled(),
            is_provisional: true,
            output_valid: true,
            has_conflict: false,
        });
        debug_assert_ne!(pub_check, PublicationDecision::PublishCurrent);

        if att.authority != AttemptAuthority::Active
            || att.origin_epoch != self.config.session_epoch
            || att.origin_generation != self.target_gen(&comp.id)
        {
            return;
        }
        let Some(prov_info) = att.provisional_info.clone() else {
            return;
        };

        let (walked, _) = self.walk_strict_readonly(&comp.id, now);
        let (work_status, failure, block_reasons) = self.extract_non_current_status(
            &comp.id,
            walked.get(&comp.id).unwrap_or(&EMPTY_BLOCKED),
            &walked,
            now,
        );
        if let Some(rt) = self.targets.get_mut(&comp.id) {
            rt.last_provisional = Some(PublishedProvisional {
                provisional_key: att.computation_key,
                attempt_id: att.attempt_id,
                artifact_id: output_env.artifact_id(),
                equivalence_digest: equiv_digest,
                value: output_env.clone(),
            });
        }
        let snap = TargetSnapshot {
            target: GraphNode::Computation(comp.clone()).target_id(),
            read_mode: ReadMode::Preview,
            freshness: Freshness::Provisional,
            work_status,
            session_epoch: self.config.session_epoch,
            generation: att.origin_generation,
            snapshot_revision: self.engine.revision(),
            value: Some(output_env.clone()),
            artifact_id: Some(output_env.artifact_id()),
            equivalence_digest: Some(equiv_digest),
            computation_key: Some(att.computation_key),
            attempt_id: Some(att.attempt_id),
            provisional: Some(prov_info),
            transient_scope: None,
            failure,
            block_reasons,
            reused: false,
            reuse_source: None,
            pruned_edges: Vec::new(),
        };
        self.emit_to_mode_subscribers(
            &comp.id,
            Some(ReadMode::Preview),
            att.origin_generation,
            EventKind::ResultPublished {
                attempt_id: Some(att.attempt_id),
                computation_key: Some(att.computation_key),
                artifact_id: output_env.artifact_id(),
                freshness: Freshness::Provisional,
                reused: false,
            },
            actions,
        );
        self.resolve_preview_requests_with_snapshot(&comp.id, &snap, actions);
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn publish_strict_success(
        &mut self,
        att: &ActiveAttempt,
        comp: &ComputationNode,
        current_gen: Generation,
        output_env: &ValueEnvelope,
        equiv_digest: EquivalenceDigest,
        equiv_contract: &EquivalenceContractDescriptor,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        self.latched_failures
            .remove(&(comp.id.clone(), att.computation_key));
        self.engine.set_binding(
            comp.id.clone(),
            NodeBinding {
                computation_key: att.computation_key,
                artifact_id: output_env.artifact_id(),
                equivalence_digest: equiv_digest,
                equivalence_contract: equiv_contract.clone(),
                dependencies: att.dependencies.clone(),
            },
        );
        self.record_last_good_comp(
            comp,
            output_env,
            equiv_digest,
            equiv_contract.clone(),
            Some(att.computation_key),
        );

        let equiv_to_prev = att.prior_binding.as_ref().is_some_and(|prev| {
            &prev.equivalence_contract == equiv_contract && prev.equivalence_digest == equiv_digest
        });

        if let Some(rt) = self.targets.get_mut(&comp.id) {
            rt.last_output_equivalent = equiv_to_prev;
            rt.last_published = Some(PublishedCurrent {
                generation: current_gen,
                attempt_id: Some(att.attempt_id),
                computation_key: Some(att.computation_key),
                artifact_id: output_env.artifact_id(),
                equivalence_digest: equiv_digest,
                value: output_env.clone(),
                pruned_edges: Vec::new(),
            });
            rt.last_provisional = None;
        }

        let snap = TargetSnapshot {
            target: GraphNode::Computation(comp.clone()).target_id(),
            read_mode: ReadMode::Strict,
            freshness: Freshness::Current,
            work_status: WorkStatus::Completed,
            session_epoch: self.config.session_epoch,
            generation: current_gen,
            snapshot_revision: self.engine.revision(),
            value: Some(output_env.clone()),
            artifact_id: Some(output_env.artifact_id()),
            equivalence_digest: Some(equiv_digest),
            computation_key: Some(att.computation_key),
            attempt_id: Some(att.attempt_id),
            provisional: None,
            transient_scope: None,
            failure: None,
            block_reasons: Vec::new(),
            reused: false,
            reuse_source: None,
            pruned_edges: Vec::new(),
        };

        self.emit_to_subscribers(
            &comp.id,
            current_gen,
            EventKind::ResultPublished {
                attempt_id: Some(att.attempt_id),
                computation_key: Some(att.computation_key),
                artifact_id: output_env.artifact_id(),
                freshness: Freshness::Current,
                reused: false,
            },
            actions,
        );

        self.resolve_requests_for_published_current(&comp.id, current_gen, &snap, actions);

        let mut downstream_to_step = att.dependent_targets.clone();
        if let Some(down) = self.engine.graph().downstream_closure(&comp.id) {
            for d in down {
                if d != comp.id && self.has_active_demand(&d) {
                    downstream_to_step.insert(d);
                }
            }
        }
        for dep_target in downstream_to_step {
            if dep_target != comp.id {
                self.advance_demanded_target(&dep_target, now, inner, actions);
            }
        }
    }

    pub(super) fn fail_requests_on_conflict(
        &mut self,
        node: &NodeId,
        conflict: &crate::catalog::CatalogConflict,
        now: Duration,
        actions: &mut Vec<OutboundAction>,
    ) {
        let err = CoordinatorError::Eval(EvalError::ConflictingEvidence {
            node: node.clone(),
            computation_key: conflict.computation_key,
            existing_artifact: conflict.existing_artifact,
            observed_artifact: conflict.observed_artifact,
        });
        let waiting_ids: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| &r.target == node && r.transient_scope.is_none())
            .map(|r| r.id)
            .collect();
        for req_id in waiting_ids {
            if let Some(req) = self.requests.remove(&req_id) {
                actions.push(OutboundAction::resolve_request(req.slot, Err(err.clone())));
            }
        }
        self.notify_target_state_changed(node, now, actions);
    }

    pub(super) fn current_desired_key_for_node(
        &self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        now: Duration,
    ) -> Option<ComputationKey> {
        let deps = self.current_dependencies(comp, def, now)?;
        Some(compute_computation_key(comp, def, &deps))
    }

    /// Evidence a node would consume now, or `None` while an input is not ready.
    pub(super) fn current_dependencies(
        &self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        now: Duration,
    ) -> Option<BTreeMap<PortName, DependencyEvidence>> {
        let (walked, _) = self.walk_strict_readonly(&comp.id, now);
        let mut deps = BTreeMap::new();
        for (port_name, port_spec) in def.ports() {
            let binding = comp
                .bindings
                .get(port_name)
                .unwrap_or(&PortBinding::IntentionallyAbsent);
            match binding {
                PortBinding::IntentionallyAbsent => {
                    if port_spec.kind == PortKind::Required {
                        return None;
                    }
                    deps.insert(port_name.clone(), DependencyEvidence::IntentionallyAbsent);
                }
                PortBinding::Node(up_id) => match walked.get(up_id) {
                    Some(WalkNode::Available(avail)) => {
                        deps.insert(
                            port_name.clone(),
                            DependencyEvidence::Available {
                                upstream: Some(up_id.clone()),
                                artifact_id: avail.artifact_id,
                                content_digest: avail.value.content_digest(),
                                equivalence_digest: avail.equivalence_digest,
                                equivalence_contract: avail.equivalence_contract.clone(),
                            },
                        );
                    }
                    Some(WalkNode::IntentionallyAbsent) if port_spec.kind == PortKind::Optional => {
                        deps.insert(port_name.clone(), DependencyEvidence::IntentionallyAbsent);
                    }
                    _ => return None,
                },
            }
        }
        Some(deps)
    }

    pub(super) fn advance_demanded_target(
        &mut self,
        target_node: &NodeId,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        let req_ids: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| &r.target == target_node && r.transient_scope.is_none())
            .map(|r| r.id)
            .collect();
        let sub_ids: Vec<SubscriptionId> = self
            .subscriptions
            .values()
            .filter(|s| &s.target == target_node)
            .map(|s| s.id)
            .collect();
        if req_ids.is_empty() && sub_ids.is_empty() {
            return;
        }
        let consumers: Vec<ConsumerRef> = req_ids
            .iter()
            .map(|id| ConsumerRef::Request(*id))
            .chain(sub_ids.iter().map(|id| ConsumerRef::Subscription(*id)))
            .collect();
        let force = self
            .requests
            .values()
            .find(|r| &r.target == target_node && r.transient_scope.is_none())
            .map_or(ForceMode::None, |r| r.force);
        let trigger_manual = self
            .requests
            .values()
            .any(|r| &r.target == target_node && r.transient_scope.is_none() && r.trigger_manual);

        match self.step_target_strict(
            target_node,
            force,
            trigger_manual,
            &consumers,
            now,
            inner,
            actions,
        ) {
            Ok(TargetStepOutcome::Ready(snap)) => {
                self.resolve_requests_for_published_current(
                    target_node,
                    snap.generation,
                    &snap,
                    actions,
                );
            }
            Ok(TargetStepOutcome::Terminal(snap)) => {
                let strict_reqs: Vec<RequestId> = self
                    .requests
                    .values()
                    .filter(|r| {
                        &r.target == target_node
                            && r.transient_scope.is_none()
                            && r.mode == ReadMode::Strict
                    })
                    .map(|r| r.id)
                    .collect();
                for req_id in strict_reqs {
                    if let Some(req) = self.requests.remove(&req_id) {
                        actions.push(OutboundAction::resolve_request(
                            req.slot,
                            Ok((*snap).clone()),
                        ));
                    }
                }
                self.settle_preview_demand(target_node, now, inner, actions);
            }
            Ok(
                TargetStepOutcome::InFlight(_)
                | TargetStepOutcome::WaitingUpstream(_)
                | TargetStepOutcome::Debouncing,
            ) => {}
            Err(err) => {
                for req_id in req_ids {
                    if let Some(req) = self.requests.remove(&req_id) {
                        actions.push(OutboundAction::resolve_request(req.slot, Err(err.clone())));
                    }
                }
            }
        }
    }

    fn maybe_resume_latest_only(
        &mut self,
        node: &NodeId,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        let should_resume = self
            .targets
            .get(node)
            .is_some_and(|rt| rt.latest_only_pending);
        if !should_resume {
            return;
        }
        let still_running = self.attempts.values().any(|a| {
            &a.node_id == node
                && !a.kind.is_provisional()
                && !a.is_speculative
                && a.lifecycle == AttemptLifecycle::Running
        });
        if still_running {
            return;
        }
        if let Some(rt) = self.targets.get_mut(node) {
            rt.latest_only_pending = false;
        }
        if self.has_active_demand(node) {
            self.advance_demanded_target(node, now, inner, actions);
        }
    }

    fn resolve_requests_for_published_current(
        &mut self,
        node: &NodeId,
        generation: Generation,
        snap: &TargetSnapshot,
        actions: &mut Vec<OutboundAction>,
    ) {
        let matching: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| {
                &r.target == node && r.transient_scope.is_none() && r.generation == generation
            })
            .map(|r| r.id)
            .collect();
        for req_id in matching {
            if let Some(req) = self.requests.remove(&req_id) {
                let mut tailored = snap.clone();
                tailored.read_mode = req.mode;
                actions.push(OutboundAction::resolve_request(req.slot, Ok(tailored)));
            }
        }
    }

    fn resolve_preview_requests_with_snapshot(
        &mut self,
        node: &NodeId,
        snap: &TargetSnapshot,
        actions: &mut Vec<OutboundAction>,
    ) {
        let matching: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| {
                &r.target == node && r.transient_scope.is_none() && r.mode == ReadMode::Preview
            })
            .map(|r| r.id)
            .collect();
        for req_id in matching {
            if let Some(req) = self.requests.remove(&req_id) {
                actions.push(OutboundAction::resolve_request(req.slot, Ok(snap.clone())));
            }
        }
    }

    fn resolve_preview_requests_on_failure(
        &mut self,
        att: &ActiveAttempt,
        failure: &FailureInfo,
        now: Duration,
        actions: &mut Vec<OutboundAction>,
    ) {
        let matching: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| {
                r.target == att.node_id
                    && r.transient_scope.is_none()
                    && r.mode == ReadMode::Preview
            })
            .map(|r| r.id)
            .collect();
        for req_id in matching {
            if let Some(req) = self.requests.remove(&req_id) {
                let snap = self
                    .inspect_target_snapshot(&att.node_id, ReadMode::Preview, now)
                    .map(|mut s| {
                        s.work_status = WorkStatus::Failed(failure.clone());
                        s.failure = Some(failure.clone());
                        s
                    });
                actions.push(OutboundAction::resolve_request(req.slot, snap));
            }
        }
    }

    fn resolve_strict_requests_for_target(
        &mut self,
        node: &NodeId,
        now: Duration,
        actions: &mut Vec<OutboundAction>,
    ) {
        let matching: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| {
                &r.target == node && r.transient_scope.is_none() && r.mode == ReadMode::Strict
            })
            .map(|r| r.id)
            .collect();
        if matching.is_empty() {
            return;
        }
        let snap = self.inspect_target_snapshot(node, ReadMode::Strict, now);
        for req_id in matching {
            if let Some(req) = self.requests.remove(&req_id) {
                actions.push(OutboundAction::resolve_request(req.slot, snap.clone()));
            }
        }
    }

    pub(super) fn resolve_requests_for_cancelled_attempt(
        &mut self,
        att: &ActiveAttempt,
        actions: &mut Vec<OutboundAction>,
    ) {
        let matching: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| att.consumers.contains(&ConsumerRef::Request(r.id)))
            .map(|r| r.id)
            .collect();
        for req_id in matching {
            if let Some(req) = self.requests.remove(&req_id) {
                actions.push(OutboundAction::resolve_request(
                    req.slot,
                    Err(CoordinatorError::RequestCancelled { target: req.target }),
                ));
            }
        }
    }

    fn record_last_good_comp(
        &mut self,
        comp: &ComputationNode,
        value: &ValueEnvelope,
        equivalence_digest: EquivalenceDigest,
        equivalence_contract: EquivalenceContractDescriptor,
        computation_key: Option<ComputationKey>,
    ) {
        self.last_good.insert(
            comp.id.clone(),
            LastGoodEvidence {
                workspace: comp.workspace.clone(),
                scope: comp.scope.clone(),
                schema: value.schema().clone(),
                value: value.clone(),
                artifact_id: value.artifact_id(),
                equivalence_digest,
                equivalence_contract,
                source_revision: self.engine.revision(),
                computation_key,
            },
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_retry_for_node(
        &mut self,
        node_id: &NodeId,
        failed_key: ComputationKey,
        retries_used: u32,
        consumers: &[ConsumerRef],
        dep_targets: &BTreeSet<NodeId>,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<Option<AttemptId>, CoordinatorError> {
        let previous = self.latched_failures.remove(&(node_id.clone(), failed_key));
        let step_target = dep_targets
            .iter()
            .next()
            .cloned()
            .unwrap_or_else(|| node_id.clone());
        let res = self.step_target_strict(
            &step_target,
            ForceMode::None,
            true,
            consumers,
            now,
            inner,
            actions,
        );
        match res {
            Ok(TargetStepOutcome::InFlight(att_id)) => {
                if let Some(mut prev) = previous {
                    prev.auto_retries_used = retries_used;
                    self.latched_failures
                        .insert((node_id.clone(), failed_key), prev);
                }
                Ok(Some(att_id))
            }
            Ok(TargetStepOutcome::WaitingUpstream(opt_id)) => {
                if let Some(mut prev) = previous {
                    prev.auto_retries_used = retries_used;
                    self.latched_failures
                        .insert((node_id.clone(), failed_key), prev);
                }
                Ok(opt_id)
            }
            Ok(
                TargetStepOutcome::Ready(_)
                | TargetStepOutcome::Terminal(_)
                | TargetStepOutcome::Debouncing,
            ) => Ok(None),
            Err(err) => {
                if let Some(prev) = previous {
                    self.latched_failures
                        .insert((node_id.clone(), failed_key), prev);
                }
                Err(err)
            }
        }
    }

    pub(super) fn poll_timers_locked(
        &mut self,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> usize {
        let mut fired = 0usize;
        let due_debounce: Vec<NodeId> = self
            .targets
            .iter()
            .filter_map(|(id, rt)| {
                rt.debounce_deadline
                    .filter(|&d| now >= d)
                    .map(|_| id.clone())
            })
            .collect();
        for node_id in due_debounce {
            if let Some(rt) = self.targets.get_mut(&node_id) {
                rt.debounce_deadline = None;
            }
            fired += 1;
            if self.has_active_demand(&node_id) {
                self.advance_demanded_target(&node_id, now, inner, actions);
            }
        }

        let due_retry: Vec<NodeId> = self
            .targets
            .iter()
            .filter_map(|(id, rt)| {
                rt.retry_backoff_deadline
                    .filter(|&d| now >= d)
                    .map(|_| id.clone())
            })
            .collect();
        for node_id in due_retry {
            if let Some(rt) = self.targets.get_mut(&node_id) {
                rt.retry_backoff_deadline = None;
            }
            fired += 1;
            let keys: Vec<(ComputationKey, u32)> = self
                .latched_failures
                .iter()
                .filter(|((n, _), _)| n == &node_id)
                .map(|((_, k), lf)| (*k, lf.auto_retries_used))
                .collect();
            let downstream: BTreeSet<NodeId> = self
                .engine
                .graph()
                .downstream_closure(&node_id)
                .unwrap_or_default()
                .into_iter()
                .collect();
            let mut dep_targets: BTreeSet<NodeId> = self
                .requests
                .values()
                .filter(|r| r.transient_scope.is_none() && downstream.contains(&r.target))
                .map(|r| r.target.clone())
                .chain(
                    self.subscriptions
                        .values()
                        .filter(|s| downstream.contains(&s.target))
                        .map(|s| s.target.clone()),
                )
                .collect();
            dep_targets.insert(node_id.clone());
            let consumers: Vec<ConsumerRef> = self
                .requests
                .values()
                .filter(|r| r.transient_scope.is_none() && downstream.contains(&r.target))
                .map(|r| ConsumerRef::Request(r.id))
                .chain(
                    self.subscriptions
                        .values()
                        .filter(|s| downstream.contains(&s.target))
                        .map(|s| ConsumerRef::Subscription(s.id)),
                )
                .collect();
            for (k, used) in keys {
                let _ = self.dispatch_retry_for_node(
                    &node_id,
                    k,
                    used,
                    &consumers,
                    &dep_targets,
                    now,
                    inner,
                    actions,
                );
            }
        }

        if self.earliest_deadline().is_some() {
            actions.push(OutboundAction::NotifyTimer);
        }
        fired
    }
}

#[derive(Default)]
struct PreviewAccumulator {
    actual_deps: BTreeMap<PortName, DependencyEvidence>,
    invocation_inputs: BTreeMap<PortName, ResolvedPortValue>,
    actual_refs: BTreeMap<PortName, ActualInputRef>,
    desired_inputs: Vec<DesiredInput>,
    oldest_source_rev: Option<Revision>,
    primary_reason: Option<ProvisionalReason>,
    substituted_any: bool,
}

impl PreviewAccumulator {
    fn record_absent(&mut self, port: &PortName, upstream: Option<&NodeId>, rev: Revision) {
        self.actual_deps
            .insert(port.clone(), DependencyEvidence::IntentionallyAbsent);
        self.invocation_inputs
            .insert(port.clone(), ResolvedPortValue::IntentionallyAbsent);
        self.actual_refs.insert(
            port.clone(),
            ActualInputRef {
                port: port.clone(),
                upstream: upstream.cloned(),
                artifact_id: None,
                is_provisional: false,
                source_revision: Some(rev),
            },
        );
    }

    fn record_current_available(
        &mut self,
        port: &PortName,
        up_id: &NodeId,
        avail: &WalkAvailable,
        rev: Revision,
    ) {
        self.actual_deps.insert(
            port.clone(),
            DependencyEvidence::Available {
                upstream: Some(up_id.clone()),
                artifact_id: avail.artifact_id,
                content_digest: avail.value.content_digest(),
                equivalence_digest: avail.equivalence_digest,
                equivalence_contract: avail.equivalence_contract.clone(),
            },
        );
        self.invocation_inputs.insert(
            port.clone(),
            ResolvedPortValue::Available(avail.value.clone()),
        );
        self.actual_refs.insert(
            port.clone(),
            ActualInputRef {
                port: port.clone(),
                upstream: Some(up_id.clone()),
                artifact_id: Some(avail.artifact_id),
                is_provisional: false,
                source_revision: Some(rev),
            },
        );
    }

    fn record_provisional(
        &mut self,
        port: &PortName,
        up_id: &NodeId,
        good: &LastGoodEvidence,
        reason: ProvisionalReason,
        desired: Option<String>,
        failure: Option<FailureInfo>,
    ) {
        self.substituted_any = true;
        self.primary_reason.get_or_insert(reason);
        self.oldest_source_rev = Some(match self.oldest_source_rev {
            Some(old) => old.min(good.source_revision),
            None => good.source_revision,
        });
        self.actual_deps.insert(
            port.clone(),
            DependencyEvidence::Available {
                upstream: Some(up_id.clone()),
                artifact_id: good.artifact_id,
                content_digest: good.value.content_digest(),
                equivalence_digest: good.equivalence_digest,
                equivalence_contract: good.equivalence_contract.clone(),
            },
        );
        self.invocation_inputs.insert(
            port.clone(),
            ResolvedPortValue::Available(good.value.clone()),
        );
        self.actual_refs.insert(
            port.clone(),
            ActualInputRef {
                port: port.clone(),
                upstream: Some(up_id.clone()),
                artifact_id: Some(good.artifact_id),
                is_provisional: true,
                source_revision: Some(good.source_revision),
            },
        );
        self.desired_inputs.push(DesiredInput {
            port: port.clone(),
            upstream: up_id.clone(),
            desired,
            reason,
            failure,
        });
    }
}

const fn is_submitted_external(reason: &BlockReason) -> bool {
    matches!(
        reason,
        BlockReason::ExternalResultRequired { status, .. } if status.is_submitted()
    )
}

fn check_pruned_edge(
    port_name: &PortName,
    up_opt: Option<&NodeId>,
    avail: &WalkAvailable,
    has_prior: bool,
    prior_dep: Option<&DependencyEvidence>,
    upstream_reconsidered: bool,
) -> Option<PrunedEdge> {
    let (contracts_match, equiv_matches, prev_art) = match prior_dep {
        Some(DependencyEvidence::Available {
            artifact_id,
            equivalence_digest,
            equivalence_contract,
            ..
        }) => (
            *equivalence_contract == avail.equivalence_contract,
            *equivalence_digest == avail.equivalence_digest,
            Some(*artifact_id),
        ),
        _ => (false, false, None),
    };
    let ep = evaluate_edge_propagation(EdgePropagationInput {
        has_prior_binding: has_prior,
        upstream_reconsidered,
        upstream_completed: true,
        contracts_match,
        effective_digest_matches: equiv_matches,
    });
    if ep == EdgePropagation::Pruned
        && let (Some(up_id), Some(previous_artifact)) = (up_opt, prev_art)
    {
        return Some(PrunedEdge {
            port: port_name.clone(),
            upstream: up_id.clone(),
            previous_artifact,
            current_artifact: avail.artifact_id,
            equivalence_digest: avail.equivalence_digest,
            equivalence_contract: avail.equivalence_contract.clone(),
        });
    }
    None
}
