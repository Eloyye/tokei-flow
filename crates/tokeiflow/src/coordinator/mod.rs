//! Authoritative interactive computation coordinator with concurrent host workers (M3).
//!
//! [`Coordinator`] owns all authoritative lifecycle transitions behind a single writer lock
//! while permitting host workers ([`crate::ExecutionAdapter`]) to execute concurrently
//! without holding coordinator state across blocking I/O, algorithm execution, or
//! application callbacks (RFC 0001 §5, Q66).

mod external;
mod scheduling;
mod state;
mod types;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use crate::catalog::{Catalog, CatalogInspection, CatalogSlot, DependencyEvidence};
use crate::clock::{Clock, SystemClock};
use crate::computation::{Invocation, PortKind, ResolvedPortValue};
use crate::decision::{RetryCheckInput, RetryDecision, evaluate_retry_eligibility};
use crate::engine::{TargetProvenance, computation_error_to_failure, conflict_block_reasons};
use crate::error::{CoordinatorError, EvalError, IdentityError};
use crate::executor::{ExecutionAdapter, ThreadPoolExecutor};
use crate::explain::{EvalOptions, ForceMode, Plan};
use crate::graph::{DependencyGraph, GraphInspection, GraphNode, PortBinding, TypedNodeRef};
use crate::id::{
    ArtifactId, AttemptId, ComputationKey, Generation, NodeId, PoolId, PortName, PrefetchId,
    RequestId, Revision, SessionEpoch, SubscriptionId, TransientScopeId, WorkspaceId,
};
use crate::input::{FailureInfo, InputSnapshot, InputState, InputStateKind, UnavailabilityReason};
use crate::policy::{CoordinatorConfig, ExecutionPolicy, Priority, ReadMode};
use crate::preview::PreviewCacheInspection;
use crate::profile::ProfileReport;
use crate::snapshot::ProvenanceSnapshot;
use crate::value::{FlowValue, ValueEnvelope};

use state::{
    ActiveRequest, ActiveSubscription, AttemptAuthority, ConsumerRef, CoordinatorInner,
    CoordinatorState, OutboundAction, PreviewEnsureOutcome, RequestSlot, SubscriptionInbox,
    TargetStepOutcome, TimerControl,
};

pub(crate) use external::{ExternalActions, ExternalCandidate};
pub(crate) use state::ExternalState;

pub use types::{
    ActualInputRef, CleanVerification, CoordinatorEvent, DesiredInput, EventKind, Freshness,
    PoolInspection, PrefetchStatus, ProvisionalInfo, ProvisionalReason, RequestOptions,
    SchedulerInspection, StrictReadStatus, TargetSnapshot, TargetSnapshotMetadata, WorkStatus,
};

/// Authoritative interactive computation coordinator (M3–M6).
///
/// Cheaply `Clone`-able (`Arc`-backed) and `Send + Sync` so multiple UI threads,
/// background workers, and async tasks can share one authoritative coordinator.
#[derive(Clone, Debug)]
pub struct Coordinator {
    inner: Arc<CoordinatorInner>,
}

fn build_thread_pool_executors(
    config: &CoordinatorConfig,
) -> (
    Arc<dyn ExecutionAdapter>,
    BTreeMap<PoolId, Arc<dyn ExecutionAdapter>>,
) {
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
    (default_executor, pool_executors)
}

impl Coordinator {
    /// Construct a [`Coordinator`] with default configuration, a safe [`ThreadPoolExecutor`],
    /// and [`SystemClock`].
    pub fn new(graph: DependencyGraph) -> Result<Self, CoordinatorError> {
        Self::with_config(graph, CoordinatorConfig::default())
    }

    /// Construct a [`Coordinator`] with explicit [`CoordinatorConfig`], dedicated built-in
    /// [`ThreadPoolExecutor`]s per configured pool, and [`SystemClock`].
    pub fn with_config(
        graph: DependencyGraph,
        config: CoordinatorConfig,
    ) -> Result<Self, CoordinatorError> {
        config.validate()?;
        let (default_executor, pool_executors) = build_thread_pool_executors(&config);
        Self::with_pool_adapters(
            graph,
            Catalog::new(),
            config,
            default_executor,
            pool_executors,
            Arc::new(SystemClock::new()),
        )
    }

    /// Use dedicated built-in pool executors and [`SystemClock`] with a durable result store.
    #[cfg(feature = "storage")]
    pub fn with_storage(
        graph: DependencyGraph,
        config: CoordinatorConfig,
        storage: crate::Storage,
    ) -> Result<Self, CoordinatorError> {
        config.validate()?;
        let (default_executor, pool_executors) = build_thread_pool_executors(&config);
        Self::with_pool_adapters(
            graph,
            Catalog::with_storage(storage),
            config,
            default_executor,
            pool_executors,
            Arc::new(SystemClock::new()),
        )
    }

    /// Construct a [`Coordinator`] carrying over an existing [`Catalog`] and using custom
    /// host-supplied [`ExecutionAdapter`] and [`Clock`] implementations.
    ///
    /// Per-pool concurrency, queues, priorities, and speculative caps declared in `config`
    /// are still enforced independently by the coordinator even when all pools share `executor`.
    pub fn with_adapters(
        graph: DependencyGraph,
        catalog: Catalog,
        config: CoordinatorConfig,
        executor: Arc<dyn ExecutionAdapter>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, CoordinatorError> {
        Self::with_pool_adapters(graph, catalog, config, executor, BTreeMap::new(), clock)
    }

    /// Construct a [`Coordinator`] with explicit per-pool [`ExecutionAdapter`] overrides (M6, Q43).
    ///
    /// Any configured pool without an explicit entry in `pool_executors` routes to `default_executor`.
    pub fn with_pool_adapters(
        graph: DependencyGraph,
        catalog: Catalog,
        config: CoordinatorConfig,
        default_executor: Arc<dyn ExecutionAdapter>,
        pool_executors: BTreeMap<PoolId, Arc<dyn ExecutionAdapter>>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, CoordinatorError> {
        let resolved = config.resolved_pools();
        for pool_id in pool_executors.keys() {
            if !resolved.contains_key(pool_id) {
                return Err(CoordinatorError::InvalidConfig {
                    message: format!("pool executor provided for undeclared pool '{pool_id}'"),
                });
            }
        }
        let state = CoordinatorState::new(graph, catalog, config)?;
        Ok(Self {
            inner: Arc::new(CoordinatorInner {
                state: Mutex::new(state),
                executor: default_executor,
                pool_executors,
                clock,
                timer_ctrl: Arc::new((
                    Mutex::new(TimerControl {
                        next_deadline: None,
                        stopped: false,
                    }),
                    Condvar::new(),
                )),
                timer_thread: Mutex::new(None),
            }),
        })
    }

    /// Current coordinator [`SessionEpoch`].
    pub fn session_epoch(&self) -> SessionEpoch {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .config
            .session_epoch
    }

    /// Current monotonic input snapshot [`Revision`].
    pub fn revision(&self) -> Revision {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .revision()
    }

    /// Current target [`Generation`] for `node`.
    pub fn generation(&self, node: impl Into<NodeId>) -> Result<Generation, CoordinatorError> {
        let node_id = node.into();
        let guard = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.engine.graph().node(&node_id).is_none() {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: node_id,
            }));
        }
        Ok(guard.target_gen(&node_id))
    }

    /// Clone the underlying validated [`DependencyGraph`].
    pub fn graph(&self) -> DependencyGraph {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .graph()
            .clone()
    }

    /// Clone the current [`InputSnapshot`].
    pub fn snapshot(&self) -> InputSnapshot {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .snapshot()
            .clone()
    }

    /// Clone the current validated in-memory [`Catalog`] (never includes provisional previews).
    pub fn catalog(&self) -> Catalog {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .catalog()
            .clone()
    }

    /// Update an authoritative typed input to [`InputState::Available`].
    pub fn set_input<T: FlowValue>(
        &self,
        node: impl Into<NodeId>,
        value: T,
    ) -> Result<Revision, CoordinatorError> {
        let env = ValueEnvelope::new(value).map_err(EvalError::from)?;
        self.set_input_state(node, InputState::Available(env))
    }

    /// Update an authoritative typed input via [`TypedNodeRef<T>`].
    pub fn set_typed_input<T: FlowValue>(
        &self,
        node: &TypedNodeRef<T>,
        value: T,
    ) -> Result<Revision, CoordinatorError> {
        self.set_input(node.id().clone(), value)
    }

    /// Mark an authoritative input as [`InputState::IntentionallyAbsent`].
    pub fn set_input_absent(&self, node: impl Into<NodeId>) -> Result<Revision, CoordinatorError> {
        self.set_input_state(node, InputState::IntentionallyAbsent)
    }

    /// Mark an authoritative input as [`InputState::Unavailable`].
    pub fn set_input_unavailable(
        &self,
        node: impl Into<NodeId>,
        reason: UnavailabilityReason,
    ) -> Result<Revision, CoordinatorError> {
        self.set_input_state(node, InputState::Unavailable(reason))
    }

    /// Mark an authoritative input as [`InputState::Failed`].
    pub fn set_input_failed(
        &self,
        node: impl Into<NodeId>,
        failure: FailureInfo,
    ) -> Result<Revision, CoordinatorError> {
        self.set_input_state(node, InputState::Failed(failure))
    }

    /// Update an authoritative input to any [`InputState<ValueEnvelope>`].
    pub fn set_input_state(
        &self,
        node: impl Into<NodeId>,
        state: InputState<ValueEnvelope>,
    ) -> Result<Revision, CoordinatorError> {
        let node_id = node.into();
        let now = self.inner.clock.now();
        let (result, actions) = {
            let mut guard = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let res = guard.update_input_locked(&node_id, state, now, &self.inner, &mut actions);
            (res, actions)
        };
        self.inner.flush_actions(actions);
        result
    }

    /// Side-effect-free evaluation [`Plan`] (launches zero work; RFC 0001 §4.2, §6).
    pub fn plan(&self, target: impl Into<NodeId>) -> Result<Plan, CoordinatorError> {
        self.plan_with(target, EvalOptions::incremental())
    }

    /// Side-effect-free evaluation [`Plan`] with explicit [`EvalOptions`].
    pub fn plan_with(
        &self,
        target: impl Into<NodeId>,
        options: EvalOptions,
    ) -> Result<Plan, CoordinatorError> {
        let guard = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard.engine.plan_with(target, options)?)
    }

    /// Side-effect-free instant status inspection of `target` under `mode` (launches zero work).
    pub fn status(
        &self,
        target: impl Into<NodeId>,
        mode: ReadMode,
    ) -> Result<TargetSnapshot, CoordinatorError> {
        let node_id = target.into();
        let now = self.inner.clock.now();
        let guard = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.inspect_target_snapshot(&node_id, mode, now)
    }

    /// Issue a synchronous blocking request for `target` under `mode`.
    pub fn request(
        &self,
        target: impl Into<NodeId>,
        mode: ReadMode,
    ) -> Result<TargetSnapshot, CoordinatorError> {
        let opts = match mode {
            ReadMode::Strict => RequestOptions::strict(),
            ReadMode::Preview => RequestOptions::preview(),
        };
        self.request_with(target, opts)
    }

    /// Issue a synchronous blocking request for `target` with explicit [`RequestOptions`].
    pub fn request_with(
        &self,
        target: impl Into<NodeId>,
        options: RequestOptions,
    ) -> Result<TargetSnapshot, CoordinatorError> {
        self.request_async_with(target, options)?.wait()
    }

    /// Issue a non-blocking / asynchronous request returning an awaitable [`RequestHandle`].
    pub fn request_async(
        &self,
        target: impl Into<NodeId>,
        mode: ReadMode,
    ) -> Result<RequestHandle, CoordinatorError> {
        let opts = match mode {
            ReadMode::Strict => RequestOptions::strict(),
            ReadMode::Preview => RequestOptions::preview(),
        };
        self.request_async_with(target, opts)
    }

    /// Issue a non-blocking / asynchronous request with explicit [`RequestOptions`].
    pub fn request_async_with(
        &self,
        target: impl Into<NodeId>,
        options: RequestOptions,
    ) -> Result<RequestHandle, CoordinatorError> {
        let node_id = target.into();
        let now = self.inner.clock.now();
        let (result, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let res = self.begin_request_locked(&mut st, &node_id, options, now, &mut actions);
            (res, actions)
        };
        self.inner.flush_actions(actions);
        result
    }

    fn begin_request_locked(
        &self,
        st: &mut CoordinatorState,
        node_id: &NodeId,
        options: RequestOptions,
        now: Duration,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<RequestHandle, CoordinatorError> {
        if st.shutdown {
            return Err(CoordinatorError::Shutdown);
        }
        if st.engine.graph().node(node_id).is_none() {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: node_id.clone(),
            }));
        }

        st.next_request_id = st.next_request_id.saturating_add(1);
        let req_id = RequestId(st.next_request_id);
        let slot = RequestSlot::new();

        // Forcing never repeats external work, so it must not retire its published result either.
        if options.force != ForceMode::None && !st.is_external_node(node_id) {
            st.advance_target_generation(node_id, actions);
        }
        let generation = st.target_gen(node_id);
        let consumer = ConsumerRef::Request(req_id);

        st.requests.insert(
            req_id,
            ActiveRequest {
                id: req_id,
                target: node_id.clone(),
                mode: options.mode,
                generation,
                force: options.force,
                forced: BTreeSet::new(),
                trigger_manual: options.trigger_manual,
                priority: options.priority,
                transient_scope: None,
                slot: Arc::clone(&slot),
            },
        );

        let step_res = match options.mode {
            ReadMode::Strict => self.dispatch_strict_request_locked(
                st, node_id, req_id, options, &consumer, &slot, now, actions,
            ),
            ReadMode::Preview => self.dispatch_preview_request_locked(
                st, node_id, req_id, options, &consumer, &slot, now, actions,
            ),
        };
        if let Err(err) = step_res {
            st.requests.remove(&req_id);
            st.detach_consumer_from_attempts(&consumer, actions);
            return Err(err);
        }

        Ok(RequestHandle {
            id: req_id,
            target: node_id.clone(),
            mode: options.mode,
            slot,
            inner: Arc::clone(&self.inner),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_strict_request_locked(
        &self,
        st: &mut CoordinatorState,
        node_id: &NodeId,
        req_id: RequestId,
        options: RequestOptions,
        consumer: &ConsumerRef,
        slot: &Arc<RequestSlot>,
        now: Duration,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<(), CoordinatorError> {
        match st.step_target_strict(
            node_id,
            options.force,
            options.trigger_manual,
            std::slice::from_ref(consumer),
            now,
            &self.inner,
            actions,
        )? {
            TargetStepOutcome::Ready(snap) | TargetStepOutcome::Terminal(snap) => {
                st.requests.remove(&req_id);
                if let Some(att) = snap.attempt_id {
                    slot.set_attempt_id(att);
                }
                actions.push(OutboundAction::resolve_request(Arc::clone(slot), Ok(*snap)));
            }
            TargetStepOutcome::InFlight(att_id) => slot.set_attempt_id(att_id),
            TargetStepOutcome::WaitingUpstream(opt_att) => {
                if let Some(att_id) = opt_att {
                    slot.set_attempt_id(att_id);
                }
            }
            TargetStepOutcome::Debouncing => {}
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_preview_request_locked(
        &self,
        st: &mut CoordinatorState,
        node_id: &NodeId,
        req_id: RequestId,
        options: RequestOptions,
        consumer: &ConsumerRef,
        slot: &Arc<RequestSlot>,
        now: Duration,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<(), CoordinatorError> {
        let strict_step = st.step_target_strict(
            node_id,
            options.force,
            options.trigger_manual,
            std::slice::from_ref(consumer),
            now,
            &self.inner,
            actions,
        )?;
        if let TargetStepOutcome::Ready(mut snap) = strict_step {
            snap.read_mode = ReadMode::Preview;
            st.requests.remove(&req_id);
            if let Some(att) = snap.attempt_id {
                slot.set_attempt_id(att);
            }
            actions.push(OutboundAction::resolve_request(Arc::clone(slot), Ok(*snap)));
            return Ok(());
        }

        match st.ensure_target_preview(
            node_id,
            std::slice::from_ref(consumer),
            now,
            &self.inner,
            actions,
        )? {
            PreviewEnsureOutcome::Ready(snap) => {
                st.requests.remove(&req_id);
                if let Some(att) = snap.attempt_id {
                    slot.set_attempt_id(att);
                }
                actions.push(OutboundAction::resolve_request(Arc::clone(slot), Ok(*snap)));
            }
            PreviewEnsureOutcome::InFlight(att_id) => slot.set_attempt_id(att_id),
            PreviewEnsureOutcome::NotApplicable => {
                if let TargetStepOutcome::Terminal(_) = strict_step {
                    st.requests.remove(&req_id);
                    let snap = st.inspect_target_snapshot(node_id, ReadMode::Preview, now)?;
                    actions.push(OutboundAction::resolve_request(Arc::clone(slot), Ok(snap)));
                }
            }
        }
        Ok(())
    }

    /// Register a reactive [`Subscription`] on `target` under `mode`.
    ///
    /// Multiple subscriptions can share compatible work while maintaining independent
    /// detachment lifetimes (Q38, A15).
    pub fn subscribe(
        &self,
        target: impl Into<NodeId>,
        mode: ReadMode,
    ) -> Result<Subscription, CoordinatorError> {
        self.subscribe_with(target, mode, None)
    }

    /// Register a reactive [`Subscription`] on `target` under `mode` with an optional
    /// initial [`Priority`] override (M6, Q40).
    pub fn subscribe_with(
        &self,
        target: impl Into<NodeId>,
        mode: ReadMode,
        priority: Option<Priority>,
    ) -> Result<Subscription, CoordinatorError> {
        let node_id = target.into();
        let now = self.inner.clock.now();
        let (sub, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.shutdown {
                return Err(CoordinatorError::Shutdown);
            }
            if st.engine.graph().node(&node_id).is_none() {
                return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                    node: node_id,
                }));
            }

            st.next_subscription_id = st.next_subscription_id.saturating_add(1);
            let sub_id = SubscriptionId(st.next_subscription_id);
            let inbox = SubscriptionInbox::new(st.config.max_event_buffer);
            st.subscriptions.insert(
                sub_id,
                ActiveSubscription {
                    id: sub_id,
                    target: node_id.clone(),
                    mode,
                    priority,
                    inbox: Arc::clone(&inbox),
                },
            );

            let mut actions = Vec::new();
            match st.policy_for(&node_id).execution {
                ExecutionPolicy::Immediate
                | ExecutionPolicy::LatestOnly
                | ExecutionPolicy::OnDemand => {
                    st.drive_subscribed_target(&node_id, now, &self.inner, &mut actions);
                }
                ExecutionPolicy::Debounced { delay } => {
                    let deadline = now.saturating_add(delay);
                    if let Some(rt) = st.targets.get_mut(&node_id) {
                        rt.debounce_deadline = Some(deadline);
                    }
                    actions.push(OutboundAction::NotifyTimer);
                }
                ExecutionPolicy::Manual => {}
            }

            let sub = Subscription {
                id: sub_id,
                target: node_id,
                mode,
                inbox,
                inner: Arc::clone(&self.inner),
            };
            (sub, actions)
        };
        self.inner.flush_actions(actions);
        Ok(sub)
    }

    /// Explicitly trigger execution for a `Manual` (or `OnDemand`) target.
    pub fn trigger(&self, target: impl Into<NodeId>) -> Result<RequestHandle, CoordinatorError> {
        self.request_async_with(target, RequestOptions::strict().trigger_manual(true))
    }

    /// Explicitly force recomputation of `target` (or its reachable subgraph).
    pub fn force_recompute(
        &self,
        target: impl Into<NodeId>,
        force: ForceMode,
    ) -> Result<RequestHandle, CoordinatorError> {
        self.request_async_with(
            target,
            RequestOptions::strict().force(force).trigger_manual(true),
        )
    }

    /// Explicitly retry a failed target (RFC 0001 §5, Q42, A15).
    ///
    /// Clears any latched failure along the reachable closure and starts **at most one**
    /// new attempt; concurrent retries coalesce onto the same active attempt.
    pub fn retry(&self, target: impl Into<NodeId>) -> Result<RequestHandle, CoordinatorError> {
        let node_id = target.into();
        let now = self.inner.clock.now();
        let (result, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.shutdown {
                return Err(CoordinatorError::Shutdown);
            }
            let Some(reachable) = st.engine.graph().reachable_subgraph(&node_id) else {
                return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                    node: node_id,
                }));
            };
            clear_retryable_failures_locked(&mut st, &reachable)?;
            let mut actions = Vec::new();
            let res = self.begin_request_locked(
                &mut st,
                &node_id,
                RequestOptions::strict().trigger_manual(true),
                now,
                &mut actions,
            );
            (res, actions)
        };
        self.inner.flush_actions(actions);
        result
    }

    /// Explicitly evaluate pending debounce and retry-backoff timers against the coordinator clock.
    ///
    /// Returns the number of due timers dispatched. Especially useful with [`crate::ManualClock`]
    /// for deterministic, zero-sleep tests.
    pub fn poll_timers(&self) -> usize {
        let now = self.inner.clock.now();
        let (fired, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.shutdown {
                return 0;
            }
            let mut actions = Vec::new();
            let count = st.poll_timers_locked(now, &self.inner, &mut actions);
            (count, actions)
        };
        self.inner.flush_actions(actions);
        fired
    }

    /// Verify `target` against an independent clean-run evaluation from authoritative inputs
    /// WITHOUT mutating or overwriting catalog or binding evidence (RFC 0001 §6, Q34).
    pub fn verify_clean(
        &self,
        target: impl Into<NodeId>,
    ) -> Result<CleanVerification, CoordinatorError> {
        let node_id = target.into();
        let (graph, snapshot, target_id, current_artifact) = {
            let st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(gn) = st.engine.graph().node(&node_id) else {
                return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                    node: node_id,
                }));
            };
            let current_art = match gn {
                GraphNode::Input(inp) => match st.engine.snapshot().get(&inp.id) {
                    Some(InputState::Available(env)) => Some(env.artifact_id()),
                    _ => None,
                },
                GraphNode::Computation(_) => st
                    .engine
                    .inspect_provenance(node_id.clone())
                    .map(|p| p.artifact_id),
            };
            (
                st.engine.graph().clone(),
                st.engine.snapshot().clone(),
                gn.target_id(),
                current_art,
            )
        };

        let clean = evaluate_clean_isolated(&graph, &snapshot, &node_id);
        let (clean_outcome, clean_artifact, matches, mismatch_detail) = match clean {
            CleanNodeEval::Available(env) => {
                let art = env.artifact_id();
                let eq = current_artifact == Some(art);
                let detail = (!eq).then(|| {
                    format!(
                        "current artifact {current_artifact:?} disagrees with clean artifact {art}"
                    )
                });
                ("available".to_owned(), Some(art), eq, detail)
            }
            CleanNodeEval::Failed(failure) => {
                let eq = current_artifact.is_none();
                let detail = (!eq).then(|| {
                    format!(
                        "current binding exists ({current_artifact:?}) while clean evaluation failed: {failure}"
                    )
                });
                ("failed".to_owned(), None, eq, detail)
            }
            CleanNodeEval::RequiresExternal(node) => (
                "requires_external".to_owned(),
                None,
                current_artifact.is_none(),
                Some(format!(
                    "external computation '{node}' cannot be repeated by a clean evaluation"
                )),
            ),
            CleanNodeEval::Blocked => {
                let eq = current_artifact.is_none();
                let detail = (!eq).then(|| {
                    format!(
                        "current binding exists ({current_artifact:?}) while clean evaluation is blocked"
                    )
                });
                ("blocked".to_owned(), None, eq, detail)
            }
        };

        Ok(CleanVerification {
            target: target_id,
            snapshot_revision: snapshot.revision(),
            matches,
            current_artifact,
            clean_artifact,
            clean_outcome,
            mismatch_detail,
        })
    }

    /// Record externally supplied or restored validated evidence into the catalog (M0-Q2).
    pub fn record_external_evidence(
        &self,
        node: impl Into<NodeId>,
        computation_key: ComputationKey,
        value: ValueEnvelope,
        dependencies: BTreeMap<PortName, DependencyEvidence>,
    ) -> Result<ArtifactId, CoordinatorError> {
        let node_id = node.into();
        let mut st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let res = st.engine.record_external_evidence(
            node_id.clone(),
            computation_key,
            value,
            dependencies,
        );
        if res.is_err() {
            st.last_good.remove(&node_id);
            st.previews.invalidate_involving(&node_id);
        }
        Ok(res?)
    }

    /// Targeted invalidation of cached entries, previews, and active binding for `node`.
    pub fn invalidate_node(&self, node: impl Into<NodeId>) -> Result<usize, CoordinatorError> {
        let node_id = node.into();
        let (removed, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let removed = st.engine.invalidate_node(node_id.clone())?;
            st.last_good.remove(&node_id);
            st.previews.invalidate_involving(&node_id);
            st.latched_failures.retain(|(n, _), _| n != &node_id);
            let mut actions = Vec::new();
            let affected = st
                .engine
                .graph()
                .downstream_closure(&node_id)
                .unwrap_or_default();
            for n in affected {
                st.advance_target_generation(&n, &mut actions);
            }
            (removed, actions)
        };
        self.inner.flush_actions(actions);
        Ok(removed)
    }

    /// Remove a specific [`ComputationKey`] (validated or conflicted) from the catalog.
    pub fn invalidate_key(&self, key: &ComputationKey) -> bool {
        let mut st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.latched_failures.retain(|(_, k), _| k != key);
        st.engine.invalidate_key(key)
    }

    /// Clear all in-memory catalog entries, preview cache entries, and latched failures
    /// (authoritative inputs are preserved).
    pub fn clear_catalog(&self) {
        let actions = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st.engine.clear_catalog();
            st.previews.clear();
            st.latched_failures.clear();
            let input_ids: BTreeSet<NodeId> = st
                .engine
                .graph()
                .input_nodes()
                .map(|i| i.id.clone())
                .collect();
            st.last_good.retain(|id, _| input_ids.contains(id));
            let mut actions = Vec::new();
            let comp_ids: Vec<NodeId> = st
                .engine
                .graph()
                .nodes()
                .filter_map(|n| match n {
                    GraphNode::Computation(c) => Some(c.id.clone()),
                    GraphNode::Input(_) => None,
                })
                .collect();
            for id in comp_ids {
                st.advance_target_generation(&id, &mut actions);
            }
            actions
        };
        self.inner.flush_actions(actions);
    }

    /// Clear only the bounded provisional preview cache.
    pub fn clear_previews(&self) {
        let mut st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.previews.clear();
        for rt in st.targets.values_mut() {
            rt.last_provisional = None;
        }
    }

    /// Structured inspection snapshot of the underlying dependency graph.
    pub fn inspect_graph(&self) -> GraphInspection {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .inspect_graph()
    }

    /// Structured inspection snapshot of the validated in-memory catalog.
    pub fn inspect_catalog(&self) -> CatalogInspection {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .inspect_catalog()
    }

    /// Structured inspection snapshot of the separate bounded provisional preview cache.
    pub fn inspect_previews(&self) -> PreviewCacheInspection {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .previews
            .inspect()
    }

    /// Inspect current validated provenance of a computation node (never returns stale bindings).
    pub fn inspect_provenance(&self, node: impl Into<NodeId>) -> Option<TargetProvenance> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .inspect_provenance(node)
    }

    /// Record the identity of every input, parameter and current result under `name`.
    ///
    /// Covers committed state only. Previews, transient overrides and running attempts are left
    /// out. See [`crate::Engine::capture_snapshot`].
    pub fn capture_snapshot(
        &self,
        name: impl Into<String>,
    ) -> Result<ProvenanceSnapshot, IdentityError> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .capture_snapshot(name)
    }

    /// Start counting and timing computations, discarding any earlier counts.
    ///
    /// Uses the coordinator's own [`Clock`]. Attempts already admitted are not counted.
    pub fn start_profiling(&self) {
        let mut st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for attempt in st.attempts.values_mut() {
            attempt.timing = None;
        }
        st.engine
            .start_profiling_with_clock(Arc::clone(&self.inner.clock));
    }

    /// Activity since profiling started, or `None` when profiling is off.
    pub fn profile(&self) -> Option<ProfileReport> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .profile()
    }

    /// Stop profiling and return the final report, or `None` when profiling was off.
    pub fn stop_profiling(&self) -> Option<ProfileReport> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .stop_profiling()
    }

    /// Structured inspection snapshot of the M6 pool scheduler, fairness, transient scopes,
    /// and speculative prefetch budgets (Q40, Q41, Q43).
    pub fn inspect_scheduler(&self) -> SchedulerInspection {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .inspect_scheduler()
    }

    /// Number of currently open isolated [`TransientScope`]s.
    pub fn active_transient_scope_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .transient_scopes
            .values()
            .filter(|s| !s.closed)
            .count()
    }

    /// Dynamically set (raise or lower) the demand [`Priority`] of `target` (M6, Q40).
    ///
    /// Immediately re-evaluates queued work across pools so higher-priority targets and
    /// their queued upstream dependencies inherit the updated urgency.
    pub fn set_target_priority(
        &self,
        target: impl Into<NodeId>,
        priority: Priority,
    ) -> Result<(), CoordinatorError> {
        let node_id = target.into();
        let actions = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.shutdown {
                return Err(CoordinatorError::Shutdown);
            }
            if st.engine.graph().node(&node_id).is_none() {
                return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                    node: node_id,
                }));
            }
            st.target_priorities.insert(node_id, priority);
            let mut actions = Vec::new();
            st.pump_all_pools(&mut actions);
            actions
        };
        self.inner.flush_actions(actions);
        Ok(())
    }

    /// Clear any dynamic priority override on `target`, reverting to its configured
    /// [`crate::NodePolicy::priority`].
    pub fn clear_target_priority(
        &self,
        target: impl Into<NodeId>,
    ) -> Result<Option<Priority>, CoordinatorError> {
        let node_id = target.into();
        let (prev, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if st.shutdown {
                return Err(CoordinatorError::Shutdown);
            }
            if st.engine.graph().node(&node_id).is_none() {
                return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                    node: node_id,
                }));
            }
            let prev = st.target_priorities.remove(&node_id);
            let mut actions = Vec::new();
            st.pump_all_pools(&mut actions);
            (prev, actions)
        };
        self.inner.flush_actions(actions);
        Ok(prev)
    }

    /// Return the effective demand [`Priority`] of `target` (dynamic override if set,
    /// otherwise its [`crate::NodePolicy::priority`]).
    pub fn target_priority(&self, target: impl Into<NodeId>) -> Result<Priority, CoordinatorError> {
        let node_id = target.into();
        let st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if st.engine.graph().node(&node_id).is_none() {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: node_id,
            }));
        }
        Ok(st.effective_target_priority(&node_id))
    }

    /// Open a new isolated [`TransientScope`] for temporary input overrides / scrubbing
    /// previews (M6, Q37, A17).
    ///
    /// Overrides and transient preview outputs NEVER mutate committed snapshots, committed
    /// bindings, the authoritative [`Catalog`], or persistent storage until [`TransientScope::commit`]
    /// is explicitly called by the host. Dropping the handle automatically discards it.
    pub fn begin_transient_scope(&self) -> Result<TransientScope, CoordinatorError> {
        let scope_id = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st.begin_transient_scope_locked()?
        };
        Ok(TransientScope {
            id: scope_id,
            inner: Arc::clone(&self.inner),
        })
    }

    /// Request bounded speculative background prefetch for `target` (M6, Q41, A17).
    ///
    /// Respects opt-in [`crate::NodePolicy::allow_speculative`], denies `Manual` and
    /// non-memory-cached nodes, never writes to persistent storage while purely speculative,
    /// stays strictly below interactive demand, and coalesces/promotes transparently when
    /// real demand arrives.
    pub fn prefetch(&self, target: impl Into<NodeId>) -> Result<PrefetchReceipt, CoordinatorError> {
        let node_id = target.into();
        let now = self.inner.clock.now();
        let (receipt, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let (id, initial_status, attempt_id) =
                st.prefetch_target_locked(&node_id, now, &self.inner, &mut actions)?;
            let receipt = PrefetchReceipt {
                id,
                target: node_id,
                initial_status,
                attempt_id,
                inner: Arc::clone(&self.inner),
            };
            (receipt, actions)
        };
        self.inner.flush_actions(actions);
        Ok(receipt)
    }

    /// Declaratively replace the active speculative prefetch window (M6, Q41).
    ///
    /// Cancels active speculative prefetches outside `targets` (leaving promoted/real demand
    /// untouched), preserves overlapping active prefetches without thrashing, and admits
    /// newly added window targets within speculative budgets.
    pub fn set_prefetch_window<I, T>(
        &self,
        targets: I,
    ) -> Result<Vec<PrefetchReceipt>, CoordinatorError>
    where
        I: IntoIterator<Item = T>,
        T: Into<NodeId>,
    {
        let target_ids: Vec<NodeId> = targets.into_iter().map(Into::into).collect();
        let now = self.inner.clock.now();
        let (receipts, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let raw = st.set_prefetch_window_locked(&target_ids, now, &self.inner, &mut actions)?;
            let receipts = raw
                .into_iter()
                .map(|(id, target, initial_status, attempt_id)| PrefetchReceipt {
                    id,
                    target,
                    initial_status,
                    attempt_id,
                    inner: Arc::clone(&self.inner),
                })
                .collect();
            (receipts, actions)
        };
        self.inner.flush_actions(actions);
        Ok(receipts)
    }

    /// Cancel all active purely-speculative prefetches associated with `target`
    /// (leaves promoted and interactive demand untouched).
    pub fn cancel_speculative_for(&self, target: impl Into<NodeId>) -> usize {
        let node_id = target.into();
        let (count, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let count = st.cancel_speculative_for_target_locked(&node_id, &mut actions);
            (count, actions)
        };
        self.inner.flush_actions(actions);
        count
    }

    /// Cancel all active purely-speculative prefetches across all targets
    /// (leaves promoted and interactive demand untouched).
    pub fn cancel_all_speculative(&self) -> usize {
        let (count, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let count = st.cancel_all_speculative_locked(&mut actions);
            (count, actions)
        };
        self.inner.flush_actions(actions);
        count
    }

    /// Number of currently active (queued + running) attempts.
    pub fn active_attempt_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .attempts
            .len()
    }

    /// Number of active reactive subscriptions.
    pub fn subscription_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .subscriptions
            .len()
    }

    /// Gracefully shut down the coordinator, cancelling in-flight attempts, closing
    /// subscriptions, stopping timers, and shutting down all host pool executors.
    pub fn shutdown(&self) {
        let actions = self.mark_shutdown_locked();
        self.inner.flush_actions(actions);
        self.inner.stop_timer_thread();
        self.inner.shutdown_executors();
    }

    /// Signal shutdown without joining background worker or timer threads.
    ///
    /// Intended for host-language finalizers (such as Python `Drop` while holding the GIL)
    /// that must not block waiting on threads that may need to acquire the same host lock.
    pub fn shutdown_nonblocking(&self) {
        let actions = self.mark_shutdown_locked();
        self.inner.flush_actions(actions);
        self.inner.detach_timer_thread();
        self.inner.detach_shutdown_executors();
    }

    fn mark_shutdown_locked(&self) -> Vec<OutboundAction> {
        let mut st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if st.shutdown {
            return Vec::new();
        }
        st.shutdown = true;
        let mut actions = Vec::new();
        for att in st.attempts.values_mut() {
            att.authority = AttemptAuthority::Cancelled;
            actions.push(OutboundAction::CancelToken(att.cancellation.clone()));
        }
        for pool in st.pools.values_mut() {
            pool.ready_queue.clear();
        }
        st.speculative_queued_count = 0;
        st.in_flight_by_key.clear();
        for scope in st.transient_scopes.values_mut() {
            scope.closed = true;
            scope.overrides.clear();
            scope.last_results.clear();
            scope.latest_only_pending.clear();
        }
        st.transient_scopes.clear();
        for pf in st.prefetches.values_mut() {
            if !pf.status.is_terminal() {
                pf.status = PrefetchStatus::Cancelled;
            }
        }
        for (_, req) in std::mem::take(&mut st.requests) {
            actions.push(OutboundAction::resolve_request(
                req.slot,
                Err(CoordinatorError::Shutdown),
            ));
        }
        for (_, sub) in std::mem::take(&mut st.subscriptions) {
            actions.push(OutboundAction::CloseInbox(sub.inbox));
        }
        actions
    }
}

fn clear_retryable_failures_locked(
    st: &mut CoordinatorState,
    reachable: &[NodeId],
) -> Result<(), CoordinatorError> {
    let mut to_clear = Vec::new();
    for r_node in reachable {
        let matching_keys: Vec<ComputationKey> = st
            .latched_failures
            .keys()
            .filter(|(n, _)| n == r_node)
            .map(|(_, k)| *k)
            .collect();
        for key in matching_keys {
            let ws = st
                .engine
                .graph()
                .node(r_node)
                .map_or_else(WorkspaceId::default, |g| g.workspace().clone());
            let is_conflicted = matches!(
                st.engine.catalog().get(&key),
                Some(CatalogSlot::Conflicted(_))
            );
            let active_exists = st.in_flight_by_key.contains_key(&(ws, key, false));
            match evaluate_retry_eligibility(RetryCheckInput {
                explicit_caller_retry: true,
                failure_is_retryable: false,
                auto_retries_remaining: false,
                active_attempt_exists: active_exists,
                is_conflicted,
                has_demand: true,
            }) {
                RetryDecision::StartNewAttempt => to_clear.push((r_node.clone(), key)),
                RetryDecision::CoalesceWithActive | RetryDecision::KeepFailed => {}
                RetryDecision::BlockedByConflict => {
                    let slot = st.engine.catalog().get(&key);
                    return Err(CoordinatorError::Eval(EvalError::Blocked {
                        node: r_node.clone(),
                        reasons: conflict_block_reasons(slot, key),
                    }));
                }
            }
        }
    }
    for item in to_clear {
        st.latched_failures.remove(&item);
    }
    Ok(())
}

/// Handle for an in-flight synchronous or asynchronous coordinator request.
///
/// Implements [`std::future::Future`] so it works natively with any Rust async runtime,
/// as well as blocking [`Self::wait`] / [`Self::wait_timeout`] and cooperative [`Self::cancel`].
/// Dropping an unfinished handle automatically detaches/cancels its consumer registration (A16).
#[derive(Debug)]
pub struct RequestHandle {
    id: RequestId,
    target: NodeId,
    mode: ReadMode,
    slot: Arc<RequestSlot>,
    inner: Arc<CoordinatorInner>,
}

impl RequestHandle {
    /// Unique request identifier.
    pub const fn id(&self) -> RequestId {
        self.id
    }

    /// Requested target node identifier.
    pub fn target(&self) -> &NodeId {
        &self.target
    }

    /// Requested [`ReadMode`].
    pub const fn read_mode(&self) -> ReadMode {
        self.mode
    }

    /// Associated [`AttemptId`], if an execution attempt was admitted or coalesced.
    pub fn attempt_id(&self) -> Option<AttemptId> {
        self.slot
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .attempt_id
    }

    /// Returns `true` once the request has resolved (succeeded, failed, or cancelled).
    pub fn is_done(&self) -> bool {
        self.slot
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .result
            .is_some()
    }

    /// Block the calling thread until this request resolves.
    pub fn wait(&self) -> Result<TargetSnapshot, CoordinatorError> {
        let mut guard = self
            .slot
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if let Some(ref res) = guard.result {
                return res.clone();
            }
            guard = self
                .slot
                .cv
                .wait(guard)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Block the calling thread until this request resolves or `timeout` elapses.
    pub fn wait_timeout(&self, timeout: Duration) -> Result<TargetSnapshot, CoordinatorError> {
        let deadline = Instant::now() + timeout;
        let mut guard = self
            .slot
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if let Some(ref res) = guard.result {
                return res.clone();
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return Err(CoordinatorError::RequestTimedOut {
                    target: self.target.clone(),
                });
            };
            let (next, wait_res) = self
                .slot
                .cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = next;
            if wait_res.timed_out() && guard.result.is_none() {
                return Err(CoordinatorError::RequestTimedOut {
                    target: self.target.clone(),
                });
            }
        }
    }

    /// Register a callback invoked once the request resolves (or immediately if already done).
    pub fn add_done_callback(&self, callback: impl FnOnce() + Send + 'static) {
        let invoke_now = {
            let mut guard = self
                .slot
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.result.is_some() {
                true
            } else {
                guard.done_callbacks.push(Box::new(callback));
                return;
            }
        };
        if invoke_now {
            callback();
        }
    }

    /// Dynamically update the scheduling [`Priority`] of this in-flight request (M6, Q40).
    ///
    /// Returns `true` if the request was still active and its priority was updated.
    pub fn set_priority(&self, priority: Priority) -> bool {
        let (updated, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            if let Some(req) = st.requests.get_mut(&self.id) {
                req.priority = Some(priority);
                st.pump_all_pools(&mut actions);
                (true, actions)
            } else {
                (false, actions)
            }
        };
        self.inner.flush_actions(actions);
        updated
    }

    /// Cancel/detach this request.
    ///
    /// Leaves other consumers sharing the same attempt active; applies the target's
    /// [`crate::SupersessionPolicy`] only if this was the last active consumer (A15).
    pub fn cancel(&self) -> bool {
        let (cancelled, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            if let Some(req) = st.requests.remove(&self.id) {
                st.detach_consumer_from_attempts(&ConsumerRef::Request(self.id), &mut actions);
                actions.push(OutboundAction::resolve_request(
                    req.slot,
                    Err(CoordinatorError::RequestCancelled { target: req.target }),
                ));
                (true, actions)
            } else {
                (false, actions)
            }
        };
        self.inner.flush_actions(actions);
        cancelled
    }
}

impl Future for RequestHandle {
    type Output = Result<TargetSnapshot, CoordinatorError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut guard = self
            .slot
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(ref res) = guard.result {
            return Poll::Ready(res.clone());
        }
        guard.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for RequestHandle {
    fn drop(&mut self) {
        if !self.is_done() {
            let _ = self.cancel();
        }
    }
}

/// Reactive subscription handle for a single target (RFC 0001 §5, §6, Q35, Q38).
///
/// Detaches automatically on [`Drop`], leaving other subscribers untouched (A15, A16).
#[derive(Debug)]
pub struct Subscription {
    id: SubscriptionId,
    target: NodeId,
    mode: ReadMode,
    inbox: Arc<SubscriptionInbox>,
    inner: Arc<CoordinatorInner>,
}

impl Subscription {
    /// Unique subscription identifier.
    pub const fn id(&self) -> SubscriptionId {
        self.id
    }

    /// Subscribed target node identifier.
    pub fn target(&self) -> &NodeId {
        &self.target
    }

    /// Configured [`ReadMode`] for this subscription.
    pub const fn read_mode(&self) -> ReadMode {
        self.mode
    }

    /// Dynamically update the scheduling [`Priority`] of this subscription (M6, Q40).
    pub fn set_priority(&self, priority: Priority) {
        let actions = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            if let Some(sub) = st.subscriptions.get_mut(&self.id) {
                sub.priority = Some(priority);
                st.pump_all_pools(&mut actions);
            }
            actions
        };
        self.inner.flush_actions(actions);
    }

    /// Instant, side-effect-free snapshot of the target's current state (also used for recovery
    /// after bounded event lag; Q44).
    pub fn snapshot(&self) -> Result<TargetSnapshot, CoordinatorError> {
        let now = self.inner.clock.now();
        let guard = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.inspect_target_snapshot(&self.target, self.mode, now)
    }

    /// Non-blocking poll for the next buffered [`CoordinatorEvent`].
    pub fn try_recv(&self) -> Option<CoordinatorEvent> {
        let mut guard = self
            .inbox
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        SubscriptionInbox::pop_or_lagged(&mut guard)
    }

    /// Block until the next [`CoordinatorEvent`] arrives, or return `None` once detached/closed.
    pub fn recv(&self) -> Option<CoordinatorEvent> {
        let mut guard = self
            .inbox
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if let Some(ev) = SubscriptionInbox::pop_or_lagged(&mut guard) {
                return Some(ev);
            }
            if guard.closed {
                return None;
            }
            guard = self
                .inbox
                .cv
                .wait(guard)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Block until the next [`CoordinatorEvent`] arrives, detached/closed, or `timeout` elapses.
    pub fn recv_timeout(&self, timeout: Duration) -> Option<CoordinatorEvent> {
        let deadline = Instant::now() + timeout;
        let mut guard = self
            .inbox
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if let Some(ev) = SubscriptionInbox::pop_or_lagged(&mut guard) {
                return Some(ev);
            }
            if guard.closed {
                return None;
            }
            let remaining = deadline.checked_duration_since(Instant::now())?;
            let (next, wait_res) = self
                .inbox
                .cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = next;
            if wait_res.timed_out() && guard.events.is_empty() && guard.lagged == 0 {
                return None;
            }
        }
    }

    /// Return an async [`Future`] resolving to the next [`CoordinatorEvent`] (or `None` when closed).
    pub fn next_event(&self) -> NextEventFuture {
        NextEventFuture {
            inbox: Arc::clone(&self.inbox),
        }
    }

    /// Register a callback invoked once an event is queued or the subscription closes.
    pub fn add_event_callback(&self, callback: impl FnOnce() + Send + 'static) {
        let ready = {
            let mut guard = self
                .inbox
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !guard.events.is_empty() || guard.lagged > 0 || guard.closed {
                true
            } else {
                guard.event_callbacks.push(Box::new(callback));
                return;
            }
        };
        if ready {
            callback();
        }
    }

    /// Returns `true` once the subscription has been detached or the coordinator shut down
    /// and no further events remain buffered.
    pub fn is_closed(&self) -> bool {
        let guard = self
            .inbox
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.closed && guard.events.is_empty() && guard.lagged == 0
    }

    /// Detach this subscription without affecting other consumers sharing the same work.
    pub fn detach(&self) {
        let actions = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            if let Some(sub) = st.subscriptions.remove(&self.id) {
                st.detach_consumer_from_attempts(&ConsumerRef::Subscription(self.id), &mut actions);
                actions.push(OutboundAction::CloseInbox(sub.inbox));
            }
            actions
        };
        self.inner.flush_actions(actions);
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.detach();
    }
}

/// Async [`Future`] yielding the next [`CoordinatorEvent`] from a [`Subscription`].
#[derive(Debug)]
pub struct NextEventFuture {
    inbox: Arc<SubscriptionInbox>,
}

impl Future for NextEventFuture {
    type Output = Option<CoordinatorEvent>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut guard = self
            .inbox
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(ev) = SubscriptionInbox::pop_or_lagged(&mut guard) {
            return Poll::Ready(Some(ev));
        }
        if guard.closed {
            return Poll::Ready(None);
        }
        guard.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// Isolated transient preview scope layering temporary input overrides over committed state
/// (M6, Q37, A17).
///
/// Overrides and transient preview outputs NEVER mutate committed snapshots, committed
/// bindings, the authoritative [`Catalog`], or persistent storage. The host explicitly owns
/// [`Self::commit`] vs [`Self::discard`]; dropping an open scope automatically discards it.
#[derive(Debug)]
pub struct TransientScope {
    id: TransientScopeId,
    inner: Arc<CoordinatorInner>,
}

impl TransientScope {
    /// Unique identifier for this transient preview scope.
    pub const fn id(&self) -> TransientScopeId {
        self.id
    }

    /// Current scope-local monotonic revision (advances on each transient override change).
    pub fn revision(&self) -> Result<Revision, CoordinatorError> {
        let st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if st.shutdown {
            return Err(CoordinatorError::Shutdown);
        }
        let Some(scope) = st.transient_scopes.get(&self.id).filter(|s| !s.closed) else {
            return Err(CoordinatorError::TransientScopeClosed { scope_id: self.id });
        };
        Ok(scope.revision)
    }

    /// Returns `true` if this scope has been committed, discarded, or closed by shutdown.
    pub fn is_closed(&self) -> bool {
        let st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.shutdown || st.transient_scopes.get(&self.id).is_none_or(|s| s.closed)
    }

    /// Inspect currently layered input overrides in this scope.
    pub fn overrides(&self) -> Result<BTreeMap<NodeId, InputStateKind>, CoordinatorError> {
        let st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.transient_overrides_locked(self.id)
    }

    /// Layer a temporary typed input override onto this transient scope without mutating
    /// committed inputs.
    pub fn set_input<T: FlowValue>(
        &self,
        node: impl Into<NodeId>,
        value: T,
    ) -> Result<Revision, CoordinatorError> {
        let env = ValueEnvelope::new(value).map_err(EvalError::from)?;
        self.set_input_state(node, InputState::Available(env))
    }

    /// Layer a temporary typed input override via [`TypedNodeRef<T>`].
    pub fn set_typed_input<T: FlowValue>(
        &self,
        node: &TypedNodeRef<T>,
        value: T,
    ) -> Result<Revision, CoordinatorError> {
        self.set_input(node.id().clone(), value)
    }

    /// Layer [`InputState::IntentionallyAbsent`] onto this transient scope.
    pub fn set_input_absent(&self, node: impl Into<NodeId>) -> Result<Revision, CoordinatorError> {
        self.set_input_state(node, InputState::IntentionallyAbsent)
    }

    /// Layer [`InputState::Unavailable`] onto this transient scope.
    pub fn set_input_unavailable(
        &self,
        node: impl Into<NodeId>,
        reason: UnavailabilityReason,
    ) -> Result<Revision, CoordinatorError> {
        self.set_input_state(node, InputState::Unavailable(reason))
    }

    /// Layer [`InputState::Failed`] onto this transient scope.
    pub fn set_input_failed(
        &self,
        node: impl Into<NodeId>,
        failure: FailureInfo,
    ) -> Result<Revision, CoordinatorError> {
        self.set_input_state(node, InputState::Failed(failure))
    }

    /// Layer any [`InputState<ValueEnvelope>`] override onto this transient scope.
    pub fn set_input_state(
        &self,
        node: impl Into<NodeId>,
        state: InputState<ValueEnvelope>,
    ) -> Result<Revision, CoordinatorError> {
        let node_id = node.into();
        let (result, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let res = st.transient_set_input_locked(self.id, &node_id, state, &mut actions);
            (res, actions)
        };
        self.inner.flush_actions(actions);
        result
    }

    /// Remove a temporary override from this scope, reverting `node` to its committed value.
    pub fn clear_override(&self, node: impl Into<NodeId>) -> Result<Revision, CoordinatorError> {
        let node_id = node.into();
        let (result, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let res = st.transient_clear_override_locked(self.id, &node_id, &mut actions);
            (res, actions)
        };
        self.inner.flush_actions(actions);
        result
    }

    /// Side-effect-free instant status inspection of `target` within this transient scope.
    pub fn status(
        &self,
        target: impl Into<NodeId>,
        mode: ReadMode,
    ) -> Result<TargetSnapshot, CoordinatorError> {
        let node_id = target.into();
        let now = self.inner.clock.now();
        let st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.transient_status_locked(self.id, &node_id, mode, now)
    }

    /// Issue a synchronous blocking request against this transient scope.
    ///
    /// Any output depending on a transient override is returned with
    /// [`Freshness::Provisional`], [`ProvisionalReason::TransientOverride`], and
    /// `transient_scope = Some(self.id())`, and NEVER writes to authoritative [`Catalog`]
    /// or persistent storage.
    pub fn request(
        &self,
        target: impl Into<NodeId>,
        mode: ReadMode,
    ) -> Result<TargetSnapshot, CoordinatorError> {
        let opts = match mode {
            ReadMode::Strict => RequestOptions::strict(),
            ReadMode::Preview => RequestOptions::preview(),
        };
        self.request_with(target, opts)
    }

    /// Issue a synchronous blocking request against this transient scope with explicit options.
    pub fn request_with(
        &self,
        target: impl Into<NodeId>,
        options: RequestOptions,
    ) -> Result<TargetSnapshot, CoordinatorError> {
        self.request_async_with(target, options)?.wait()
    }

    /// Issue an asynchronous request against this transient scope.
    pub fn request_async(
        &self,
        target: impl Into<NodeId>,
        mode: ReadMode,
    ) -> Result<RequestHandle, CoordinatorError> {
        let opts = match mode {
            ReadMode::Strict => RequestOptions::strict(),
            ReadMode::Preview => RequestOptions::preview(),
        };
        self.request_async_with(target, opts)
    }

    /// Issue an asynchronous request against this transient scope with explicit options.
    pub fn request_async_with(
        &self,
        target: impl Into<NodeId>,
        options: RequestOptions,
    ) -> Result<RequestHandle, CoordinatorError> {
        let node_id = target.into();
        let now = self.inner.clock.now();
        let (result, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let res = st.transient_begin_request_locked(
                self.id,
                &node_id,
                options,
                now,
                &self.inner,
                &mut actions,
            );
            (res, actions)
        };
        self.inner.flush_actions(actions);
        let (req_id, slot) = result?;
        Ok(RequestHandle {
            id: req_id,
            target: node_id,
            mode: options.mode,
            slot,
            inner: Arc::clone(&self.inner),
        })
    }

    /// Atomically promote all layered overrides in this scope into the committed coordinator
    /// input snapshot, closing the scope and notifying affected subscribers (Q37).
    pub fn commit(&self) -> Result<Revision, CoordinatorError> {
        let now = self.inner.clock.now();
        let (result, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let res = st.transient_commit_locked(self.id, now, &self.inner, &mut actions);
            (res, actions)
        };
        self.inner.flush_actions(actions);
        result
    }

    /// Discard all layered overrides and cancel any in-flight transient attempts in this scope,
    /// leaving committed inputs, catalog, and persistent storage completely untouched (Q37).
    pub fn discard(&self) {
        let actions = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            st.transient_discard_locked(self.id, &mut actions);
            actions
        };
        self.inner.flush_actions(actions);
    }
}

impl Drop for TransientScope {
    fn drop(&mut self) {
        self.discard();
    }
}

/// Receipt tracking a bounded speculative prefetch request (M6, Q41, A17).
///
/// Dropping a receipt does **not** cancel its prefetch, allowing fire-and-forget warming
/// and declarative window updates via [`Coordinator::set_prefetch_window`].
#[derive(Clone, Debug)]
pub struct PrefetchReceipt {
    id: PrefetchId,
    target: NodeId,
    initial_status: PrefetchStatus,
    attempt_id: Option<AttemptId>,
    inner: Arc<CoordinatorInner>,
}

impl PrefetchReceipt {
    /// Unique identifier for this prefetch receipt.
    pub const fn id(&self) -> PrefetchId {
        self.id
    }

    /// Target node requested for speculative prefetch.
    pub fn target(&self) -> &NodeId {
        &self.target
    }

    /// Initial [`PrefetchStatus`] observed at admission time.
    pub const fn initial_status(&self) -> PrefetchStatus {
        self.initial_status
    }

    /// Live [`PrefetchStatus`] of this prefetch (admitted, coalesced, promoted, completed,
    /// cancelled, or skipped).
    pub fn status(&self) -> PrefetchStatus {
        let st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.prefetches
            .get(&self.id)
            .map_or(self.initial_status, |pf| pf.status)
    }

    /// Associated [`AttemptId`], if speculative execution was admitted or coalesced.
    pub fn attempt_id(&self) -> Option<AttemptId> {
        let st = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.prefetches
            .get(&self.id)
            .map_or(self.attempt_id, |pf| pf.attempt_id)
    }

    /// Cancel this speculative prefetch if still active (leaves promoted demand untouched).
    ///
    /// Returns `true` if the prefetch was still active and transitioned to cancelled.
    pub fn cancel(&self) -> bool {
        let (cancelled, actions) = {
            let mut st = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut actions = Vec::new();
            let cancelled = st.cancel_prefetch_locked(self.id, &mut actions);
            (cancelled, actions)
        };
        self.inner.flush_actions(actions);
        cancelled
    }
}

// ============================================================================
// Isolated clean-run evaluator for Coordinator::verify_clean (RFC 0001 §6)
// ============================================================================

#[derive(Clone)]
enum CleanNodeEval {
    Available(ValueEnvelope),
    Failed(FailureInfo),
    /// An external result is needed. Clean evaluation must never pay to repeat it (M7).
    RequiresExternal(NodeId),
    Blocked,
}

fn evaluate_clean_isolated(
    graph: &DependencyGraph,
    snapshot: &InputSnapshot,
    node_id: &NodeId,
) -> CleanNodeEval {
    let Some(order) = graph.reachable_subgraph(node_id) else {
        return CleanNodeEval::Blocked;
    };
    let mut memo: BTreeMap<NodeId, CleanNodeEval> = BTreeMap::new();
    for id in order {
        let Some(gn) = graph.node(&id) else {
            memo.insert(id, CleanNodeEval::Blocked);
            continue;
        };
        let result = match gn {
            GraphNode::Input(inp) => match snapshot.get(&inp.id) {
                Some(InputState::Available(env)) => CleanNodeEval::Available(env.clone()),
                Some(InputState::Failed(f)) => CleanNodeEval::Failed(f.clone()),
                _ => CleanNodeEval::Blocked,
            },
            GraphNode::Computation(comp) => evaluate_clean_comp(graph, snapshot, gn, comp, &memo),
        };
        memo.insert(id, result);
    }
    memo.remove(node_id).unwrap_or(CleanNodeEval::Blocked)
}

fn evaluate_clean_comp(
    graph: &DependencyGraph,
    snapshot: &InputSnapshot,
    gn: &GraphNode,
    comp: &crate::graph::ComputationNode,
    memo: &BTreeMap<NodeId, CleanNodeEval>,
) -> CleanNodeEval {
    let Some(def) = graph.definition(&comp.computation) else {
        return CleanNodeEval::Blocked;
    };
    let mut inputs = BTreeMap::new();
    let mut failed: Option<FailureInfo> = None;
    let mut external = None;
    let mut blocked = false;

    for (port_name, port_spec) in def.ports() {
        let binding = comp
            .bindings
            .get(port_name)
            .unwrap_or(&PortBinding::IntentionallyAbsent);
        match binding {
            PortBinding::IntentionallyAbsent => {
                if port_spec.kind == PortKind::Required {
                    blocked = true;
                } else {
                    inputs.insert(port_name.clone(), ResolvedPortValue::IntentionallyAbsent);
                }
            }
            PortBinding::Node(up_id) => {
                if let Some(GraphNode::Input(_)) = graph.node(up_id)
                    && matches!(snapshot.get(up_id), Some(InputState::IntentionallyAbsent))
                {
                    if port_spec.kind == PortKind::Optional {
                        inputs.insert(port_name.clone(), ResolvedPortValue::IntentionallyAbsent);
                    } else {
                        blocked = true;
                    }
                    continue;
                }
                match memo.get(up_id).cloned().unwrap_or(CleanNodeEval::Blocked) {
                    CleanNodeEval::Available(env) => {
                        inputs.insert(port_name.clone(), ResolvedPortValue::Available(env));
                    }
                    CleanNodeEval::Failed(f) => {
                        failed.get_or_insert(f);
                        blocked = true;
                    }
                    CleanNodeEval::RequiresExternal(node) => {
                        external.get_or_insert(node);
                        blocked = true;
                    }
                    CleanNodeEval::Blocked => blocked = true,
                }
            }
        }
    }

    if blocked {
        return match (failed, external) {
            (Some(failure), _) => CleanNodeEval::Failed(failure),
            (None, Some(node)) => CleanNodeEval::RequiresExternal(node),
            (None, None) => CleanNodeEval::Blocked,
        };
    }
    if def.is_external() {
        return CleanNodeEval::RequiresExternal(comp.id.clone());
    }
    let target_id = gn.target_id();
    let inv = Invocation::new(&target_id, &comp.scope, &comp.parameters, &inputs);
    match def.invoke(&inv) {
        Ok(env) if env.schema() == def.output_schema() => CleanNodeEval::Available(env),
        Ok(_) => CleanNodeEval::Blocked,
        Err(err) => CleanNodeEval::Failed(computation_error_to_failure(&err)),
    }
}
