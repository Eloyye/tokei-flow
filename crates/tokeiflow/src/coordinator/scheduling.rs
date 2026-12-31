//! M6 advanced interactive scheduling: configurable pools, dynamic priorities
//! with starvation-free fairness, isolated transient preview scopes, and
//! bounded speculative prefetch (Q37, Q40, Q41, Q43, A17).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use crate::catalog::{CatalogSlot, DependencyEvidence};
use crate::computation::{ComputationDefinition, PortKind, ResolvedPortValue, Scope};
use crate::decision::{
    AggregateReadiness, PoolSchedulingState, PrefetchAuthDecision, PrefetchAuthInput,
    PreviewEligibility, PreviewEligibilityInput, QueueCandidate, ReuseCheckOutcome,
    evaluate_cache_reuse, evaluate_prefetch_authorization, evaluate_preview_eligibility,
    select_next_queued_index, select_speculative_eviction_index,
};
use crate::engine::{
    build_reuse_check_input, computation_error_to_failure, compute_computation_key,
    compute_provisional_key, conflict_block_reasons, should_force_node, validate_output,
};
use crate::error::{CoordinatorError, EvalError};
use crate::executor::ExecutionOutcome;
use crate::graph::{ComputationNode, GraphNode, PortBinding};
use crate::id::{
    AttemptId, ComputationKey, Generation, NodeId, PoolId, PortName, PrefetchId, RequestId,
    Revision, TransientScopeId,
};
use crate::input::{FailureInfo, InputState, InputStateKind};
use crate::policy::{ExecutionPolicy, PreviewPolicy, Priority, ReadMode};
use crate::value::{EquivalenceContract, ValueEnvelope};

use super::state::{
    ActiveAttempt, ActivePrefetch, ActiveRequest, AttemptAuthority, AttemptKind, AttemptLifecycle,
    ConsumerRef, CoordinatorInner, CoordinatorState, EMPTY_BLOCKED, LastGoodEvidence,
    OutboundAction, PublishedTransient, RequestSlot, TransientScopeState, WalkAvailable, WalkNode,
};
use super::types::{
    ActualInputRef, DesiredInput, EventKind, Freshness, PoolInspection, PrefetchStatus,
    ProvisionalInfo, ProvisionalReason, RequestOptions, SchedulerInspection, StrictReadStatus,
    TargetSnapshot, WorkStatus,
};

pub(super) type PrefetchWindowEntry = (PrefetchId, NodeId, PrefetchStatus, Option<AttemptId>);

struct TransientNodePlan {
    overridden: bool,
    provisional_key: ComputationKey,
    semantic_key: ComputationKey,
    dependencies: BTreeMap<PortName, DependencyEvidence>,
    invocation_inputs: BTreeMap<PortName, ResolvedPortValue>,
    info: ProvisionalInfo,
}

enum TransientStepOutcome {
    Ready(Box<TargetSnapshot>),
    InFlight(AttemptId),
    WaitingUpstream(Option<AttemptId>),
    Terminal(Box<TargetSnapshot>),
}

impl CoordinatorState {
    // ========================================================================
    // Named Pools, Dynamic Priorities & Starvation-Free Queue Pumping (Q40, Q43)
    // ========================================================================

    pub(super) fn pool_id_for(&self, node: &NodeId) -> PoolId {
        self.policy_for(node).pool
    }

    pub(super) fn effective_target_priority(&self, node: &NodeId) -> Priority {
        self.target_priorities
            .get(node)
            .copied()
            .unwrap_or_else(|| self.policy_for(node).priority)
    }

    pub(super) fn effective_priority_for_consumers(
        &self,
        node_id: &NodeId,
        consumers: &BTreeSet<ConsumerRef>,
    ) -> Priority {
        let mut best: Option<Priority> = self.target_priorities.get(node_id).copied();
        for consumer in consumers {
            let p = match consumer {
                ConsumerRef::Request(rid) => self.requests.get(rid).map(|r| {
                    r.priority
                        .unwrap_or_else(|| self.effective_target_priority(&r.target))
                }),
                ConsumerRef::Subscription(sid) => self.subscriptions.get(sid).map(|s| {
                    s.priority
                        .unwrap_or_else(|| self.effective_target_priority(&s.target))
                }),
                ConsumerRef::Speculative(_) => None,
            };
            if let Some(prio) = p {
                best = Some(best.map_or(prio, |cur| cur.max(prio)));
            }
        }
        best.unwrap_or(Priority::Background)
    }

    pub(super) fn effective_attempt_priority(&self, att: &ActiveAttempt) -> Priority {
        if att.is_speculative {
            Priority::Background
        } else {
            self.effective_priority_for_consumers(&att.node_id, &att.consumers)
        }
    }

    pub(super) fn pool_will_queue(&self, pool_id: &PoolId, is_speculative: bool) -> bool {
        let Some(pool) = self.pools.get(pool_id) else {
            return true;
        };
        if self.defer_pool_pump
            || pool.running_count >= pool.config.max_concurrency
            || !pool.ready_queue.is_empty()
        {
            return true;
        }
        if !is_speculative {
            return false;
        }
        pool.speculative_running_count >= pool.config.max_speculative_concurrency
            || self.speculative_running_count >= self.config.max_speculative_in_flight
    }

    pub(super) fn ensure_pool_queue_room(
        &mut self,
        pool_id: &PoolId,
        node_id: &NodeId,
        origin_generation: Generation,
        is_speculative: bool,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<(), CoordinatorError> {
        let (capacity, queued, has_free_worker) =
            self.pools.get(pool_id).map_or((0, 0, false), |p| {
                (
                    p.config.max_queue_size,
                    p.ready_queue.len(),
                    p.running_count < p.config.max_concurrency,
                )
            });
        if is_speculative {
            if queued >= capacity
                || self.speculative_queued_count >= self.config.max_speculative_queued
            {
                return Err(CoordinatorError::QueueSaturated { capacity, queued });
            }
            return Ok(());
        }
        if queued >= capacity {
            if self.defer_pool_pump && has_free_worker {
                return Ok(());
            }
            if self.evict_speculative_from_pool(pool_id) {
                return Ok(());
            }
            self.emit_to_subscribers(
                node_id,
                origin_generation,
                EventKind::QueueSaturated { capacity, queued },
                actions,
            );
            return Err(CoordinatorError::QueueSaturated { capacity, queued });
        }
        Ok(())
    }

    fn evict_speculative_from_pool(&mut self, pool_id: &PoolId) -> bool {
        let candidates = self.build_pool_candidates(pool_id);
        let Some(victim_idx) = select_speculative_eviction_index(&candidates) else {
            return false;
        };
        let evicted = {
            let Some(pool) = self.pools.get_mut(pool_id) else {
                return false;
            };
            if victim_idx >= pool.ready_queue.len() {
                return false;
            }
            pool.speculative_evicted = pool.speculative_evicted.saturating_add(1);
            pool.ready_queue.remove(victim_idx)
        };
        if let Some(att) = self.attempts.remove(&evicted.attempt_id) {
            if att.is_speculative {
                self.speculative_queued_count = self.speculative_queued_count.saturating_sub(1);
            }
            let key_tuple = (
                att.workspace.clone(),
                att.computation_key,
                att.kind.is_provisional(),
            );
            if self.in_flight_by_key.get(&key_tuple) == Some(&evicted.attempt_id) {
                self.in_flight_by_key.remove(&key_tuple);
            }
        }
        self.mark_prefetches_cancelled_for_attempt(evicted.attempt_id);
        true
    }

    fn build_pool_candidates(&self, pool_id: &PoolId) -> Vec<QueueCandidate> {
        let Some(pool) = self.pools.get(pool_id) else {
            return Vec::new();
        };
        pool.ready_queue
            .iter()
            .map(|q| {
                let (is_speculative, priority) = self
                    .attempts
                    .get(&q.attempt_id)
                    .map_or((true, Priority::Background), |att| {
                        (att.is_speculative, self.effective_attempt_priority(att))
                    });
                QueueCandidate {
                    is_speculative,
                    priority,
                    enqueue_seq: q.enqueue_seq,
                    waited_dispatches: pool.dispatch_seq.saturating_sub(q.enqueued_at_dispatch),
                }
            })
            .collect()
    }

    fn prune_cancelled_from_pool(&mut self, pool_id: &PoolId) {
        let dead_ids: Vec<AttemptId> = self
            .pools
            .get(pool_id)
            .map(|pool| {
                pool.ready_queue
                    .iter()
                    .filter(|q| {
                        self.attempts
                            .get(&q.attempt_id)
                            .is_none_or(|a| a.authority.is_cancelled())
                    })
                    .map(|q| q.attempt_id)
                    .collect()
            })
            .unwrap_or_default();
        if dead_ids.is_empty() {
            return;
        }
        let dead_set: BTreeSet<AttemptId> = dead_ids.iter().copied().collect();
        if let Some(pool) = self.pools.get_mut(pool_id) {
            pool.ready_queue
                .retain(|q| !dead_set.contains(&q.attempt_id));
        }
        for id in dead_ids {
            if let Some(att) = self.attempts.remove(&id) {
                if att.is_speculative {
                    self.speculative_queued_count = self.speculative_queued_count.saturating_sub(1);
                }
                let key_tuple = (
                    att.workspace.clone(),
                    att.computation_key,
                    att.kind.is_provisional(),
                );
                if self.in_flight_by_key.get(&key_tuple) == Some(&id) {
                    self.in_flight_by_key.remove(&key_tuple);
                }
                self.mark_prefetches_cancelled_for_attempt(id);
            }
        }
    }

    pub(super) fn pump_pool_queue(&mut self, pool_id: &PoolId, actions: &mut Vec<OutboundAction>) {
        loop {
            self.prune_cancelled_from_pool(pool_id);
            let Some((running, max_conc, spec_running, max_spec_conc, aging_quantum, is_empty)) =
                self.pools.get(pool_id).map(|p| {
                    (
                        p.running_count,
                        p.config.max_concurrency,
                        p.speculative_running_count,
                        p.config.max_speculative_concurrency,
                        p.config.fairness_aging_steps,
                        p.ready_queue.is_empty(),
                    )
                })
            else {
                break;
            };
            if running >= max_conc || is_empty {
                break;
            }
            let candidates = self.build_pool_candidates(pool_id);
            let spec_slot_available = spec_running < max_spec_conc
                && self.speculative_running_count < self.config.max_speculative_in_flight;
            let Some(chosen_idx) = select_next_queued_index(
                &candidates,
                PoolSchedulingState {
                    aging_quantum,
                    speculative_slot_available: spec_slot_available,
                },
            ) else {
                break;
            };

            let mut queued = {
                let Some(pool) = self.pools.get_mut(pool_id) else {
                    break;
                };
                pool.ready_queue.remove(chosen_idx)
            };
            let Some(priority) = self
                .attempts
                .get(&queued.attempt_id)
                .map(|a| self.effective_attempt_priority(a))
            else {
                continue;
            };
            let now = self.engine.profile_now();
            let is_speculative = {
                let Some(att) = self.attempts.get_mut(&queued.attempt_id) else {
                    continue;
                };
                att.lifecycle = AttemptLifecycle::Running;
                if let (Some(timing), Some(now)) = (&mut att.timing, now) {
                    timing.start(now);
                }
                att.is_speculative
            };
            queued
                .job
                .update_dispatch_metadata(priority, is_speculative);
            if let Some(pool) = self.pools.get_mut(pool_id) {
                pool.running_count = pool.running_count.saturating_add(1);
                pool.dispatch_seq = pool.dispatch_seq.saturating_add(1);
                if is_speculative {
                    pool.speculative_running_count =
                        pool.speculative_running_count.saturating_add(1);
                }
            }
            if is_speculative {
                self.speculative_queued_count = self.speculative_queued_count.saturating_sub(1);
                self.speculative_running_count = self.speculative_running_count.saturating_add(1);
            }
            actions.push(OutboundAction::Submit {
                pool: pool_id.clone(),
                attempt_id: queued.attempt_id,
                job: Box::new(queued.job),
            });
        }
    }

    pub(super) fn pump_all_pools(&mut self, actions: &mut Vec<OutboundAction>) {
        let pool_ids: Vec<PoolId> = self.pools.keys().cloned().collect();
        for pool_id in pool_ids {
            self.pump_pool_queue(&pool_id, actions);
        }
    }

    pub(super) fn inspect_scheduler(&self) -> SchedulerInspection {
        let pools = self
            .pools
            .iter()
            .map(|(pool_id, runtime)| {
                let speculative_queued = runtime
                    .ready_queue
                    .iter()
                    .filter(|q| {
                        self.attempts
                            .get(&q.attempt_id)
                            .is_some_and(|a| a.is_speculative && !a.authority.is_cancelled())
                    })
                    .count();
                PoolInspection {
                    pool: pool_id.clone(),
                    max_concurrency: runtime.config.max_concurrency,
                    max_queue_size: runtime.config.max_queue_size,
                    max_speculative_concurrency: runtime.config.max_speculative_concurrency,
                    fairness_aging_steps: runtime.config.fairness_aging_steps,
                    running: runtime.running_count,
                    queued: runtime.ready_queue.len(),
                    speculative_running: runtime.speculative_running_count,
                    speculative_queued,
                    total_dispatched: runtime.dispatch_seq,
                    speculative_evicted: runtime.speculative_evicted,
                }
            })
            .collect();
        SchedulerInspection {
            pools,
            max_speculative_in_flight: self.config.max_speculative_in_flight,
            max_speculative_queued: self.config.max_speculative_queued,
            speculative_in_flight: self.speculative_running_count,
            speculative_queued: self.speculative_queued_count,
            active_transient_scopes: self.transient_scopes.values().filter(|s| !s.closed).count(),
            dynamic_priorities: self.target_priorities.clone(),
        }
    }

    // ========================================================================
    // Bounded Speculative Prefetch & Promotion (Q41, A17)
    // ========================================================================

    pub(super) fn mark_prefetches_cancelled_for_attempt(&mut self, attempt_id: AttemptId) {
        for pf in self.prefetches.values_mut() {
            if pf.attempt_id == Some(attempt_id) && !pf.status.is_terminal() {
                pf.status = PrefetchStatus::Cancelled;
            }
        }
    }

    pub(super) fn promote_speculative_attempt(
        &mut self,
        att_id: AttemptId,
        comp: &ComputationNode,
        consumers: &[ConsumerRef],
        requesting_target: &NodeId,
        actions: &mut Vec<OutboundAction>,
    ) {
        let node_gen = self.target_gen(&comp.id);
        let supersession = self.policy_for(&comp.id).supersession;
        let sub_consumers: Vec<ConsumerRef> = self
            .subscriptions
            .values()
            .filter(|s| s.target == comp.id)
            .map(|s| ConsumerRef::Subscription(s.id))
            .collect();

        let Some((pool_id, lifecycle, key, spec_ids)) = self.attempts.get_mut(&att_id).map(|att| {
            att.is_speculative = false;
            att.origin_generation = node_gen;
            att.supersession = supersession;
            let mut detached_specs = Vec::new();
            att.consumers.retain(|c| match c {
                ConsumerRef::Speculative(pid) => {
                    detached_specs.push(*pid);
                    false
                }
                _ => true,
            });
            for c in consumers {
                att.consumers.insert(c.clone());
            }
            for sc in sub_consumers {
                att.consumers.insert(sc);
            }
            att.dependent_targets.insert(requesting_target.clone());
            (
                att.pool.clone(),
                att.lifecycle,
                att.computation_key,
                detached_specs,
            )
        }) else {
            return;
        };

        for pid in spec_ids {
            if let Some(pf) = self.prefetches.get_mut(&pid)
                && !pf.status.is_terminal()
            {
                pf.status = PrefetchStatus::Promoted;
            }
        }

        match lifecycle {
            AttemptLifecycle::Running => {
                if let Some(pool) = self.pools.get_mut(&pool_id) {
                    pool.speculative_running_count =
                        pool.speculative_running_count.saturating_sub(1);
                }
                self.speculative_running_count = self.speculative_running_count.saturating_sub(1);
                self.pump_all_pools(actions);
            }
            AttemptLifecycle::Queued => {
                self.speculative_queued_count = self.speculative_queued_count.saturating_sub(1);
                self.pump_pool_queue(&pool_id, actions);
            }
        }

        self.emit_to_subscribers(
            &comp.id,
            node_gen,
            EventKind::WorkStarted {
                attempt_id: att_id,
                computation_key: key,
                is_provisional: false,
            },
            actions,
        );
    }

    pub(super) fn prefetch_target_locked(
        &mut self,
        target_node: &NodeId,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<(PrefetchId, PrefetchStatus, Option<AttemptId>), CoordinatorError> {
        if self.shutdown {
            return Err(CoordinatorError::Shutdown);
        }
        let Some(reachable) = self.engine.graph().reachable_subgraph(target_node) else {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: target_node.clone(),
            }));
        };

        self.next_prefetch_id = self.next_prefetch_id.saturating_add(1);
        let prefetch_id = PrefetchId(self.next_prefetch_id);
        let (status, attempt_id) = self.step_speculative_subgraph(
            prefetch_id,
            target_node,
            &reachable,
            now,
            inner,
            actions,
        );
        self.prefetches.insert(
            prefetch_id,
            ActivePrefetch {
                id: prefetch_id,
                target: target_node.clone(),
                status,
                attempt_id,
            },
        );
        Ok((prefetch_id, status, attempt_id))
    }

    fn step_speculative_subgraph(
        &mut self,
        prefetch_id: PrefetchId,
        target_node: &NodeId,
        reachable: &[NodeId],
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> (PrefetchStatus, Option<AttemptId>) {
        let mut walked = BTreeMap::new();
        for node_id in reachable {
            let Some(graph_node) = self.engine.graph().node(node_id).cloned() else {
                continue;
            };
            match graph_node {
                GraphNode::Input(inp) => {
                    walked.insert(node_id.clone(), self.resolve_input_walk(&inp));
                }
                GraphNode::Computation(comp) => {
                    let Some(def) = self.engine.graph().definition(&comp.computation).cloned()
                    else {
                        return (
                            PrefetchStatus::Skipped(PrefetchAuthDecision::DeniedNotReady),
                            None,
                        );
                    };
                    match self.step_speculative_node(
                        prefetch_id,
                        &comp,
                        &def,
                        target_node,
                        &walked,
                        now,
                        inner,
                        actions,
                    ) {
                        SpecNodeStep::Available(avail) => {
                            walked.insert(node_id.clone(), WalkNode::Available(avail));
                        }
                        SpecNodeStep::Scheduled(status, att_id) => {
                            return (status, att_id);
                        }
                    }
                }
            }
        }
        (PrefetchStatus::AlreadyCached, None)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn step_speculative_node(
        &mut self,
        prefetch_id: PrefetchId,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        target_node: &NodeId,
        walked: &BTreeMap<NodeId, WalkNode>,
        _now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> SpecNodeStep {
        let summary = self.inspect_comp_ports(comp, def, walked, self.engine.binding(&comp.id));
        if summary.readiness != AggregateReadiness::Ready {
            let decision = evaluate_prefetch_authorization(PrefetchAuthInput {
                allow_speculative: false,
                requires_external: def.is_external(),
                is_manual_policy: false,
                memory_cache_enabled: false,
                pool_speculative_allowed: false,
                inputs_ready: false,
                is_conflicted: false,
                has_latched_failure: false,
                already_cached: false,
                already_in_flight: false,
                speculative_budget_available: false,
            });
            return SpecNodeStep::Scheduled(PrefetchStatus::Skipped(decision), None);
        }

        let key = compute_computation_key(comp, def, &summary.dependencies);
        let lookup = self.engine.lookup(key, def);
        let slot = lookup.slot;
        let reuse_in =
            build_reuse_check_input(def, comp, key, &summary.dependencies, slot.as_ref(), false);
        let reuse_verdict = evaluate_cache_reuse(reuse_in);
        let is_conflicted = reuse_verdict == ReuseCheckOutcome::BlockedByConflict;
        let already_cached = reuse_verdict == ReuseCheckOutcome::Reuse
            || (slot.is_none() && self.published_value(comp, def, key).is_some());

        let existing_att = self
            .in_flight_by_key
            .get(&(comp.workspace.clone(), key, false))
            .copied()
            .filter(|id| {
                self.attempts
                    .get(id)
                    .is_some_and(|a| a.authority == AttemptAuthority::Active)
            });

        let policy = self.policy_for(&comp.id);
        let pool_id = policy.pool.clone();
        let pool_spec_cap = self
            .pools
            .get(&pool_id)
            .map_or(0, |p| p.config.max_speculative_concurrency);
        let pool_speculative_allowed =
            pool_spec_cap > 0 && self.config.max_speculative_in_flight > 0;
        let will_queue = self.pool_will_queue(&pool_id, true);
        let speculative_budget_available = !will_queue
            || self.pools.get(&pool_id).is_some_and(|p| {
                p.ready_queue.len() < p.config.max_queue_size
                    && self.speculative_queued_count < self.config.max_speculative_queued
            });

        let auth = evaluate_prefetch_authorization(PrefetchAuthInput {
            allow_speculative: policy.allow_speculative,
            requires_external: def.is_external(),
            is_manual_policy: policy.execution == ExecutionPolicy::Manual,
            memory_cache_enabled: def.cache_policy().memory(),
            pool_speculative_allowed,
            inputs_ready: true,
            is_conflicted,
            has_latched_failure: self.latched_failures.contains_key(&(comp.id.clone(), key)),
            already_cached,
            already_in_flight: existing_att.is_some(),
            speculative_budget_available,
        });

        match auth {
            PrefetchAuthDecision::AlreadyCached => {
                if let Some(CatalogSlot::Validated(entry)) = slot {
                    return SpecNodeStep::Available(Box::new(WalkAvailable {
                        artifact_id: entry.value.artifact_id(),
                        value: entry.value,
                        equivalence_digest: entry.equivalence_digest,
                        equivalence_contract: entry.equivalence_contract,
                        reused: true,
                        reuse_source: None,
                        reconsidered: false,
                        pruned_edges: Vec::new(),
                        computation_key: Some(key),
                        attempt_id: Some(entry.attempt_id),
                    }));
                }
                if let Some(WalkNode::Available(avail)) = self.published_value(comp, def, key) {
                    return SpecNodeStep::Available(avail);
                }
                SpecNodeStep::Scheduled(PrefetchStatus::AlreadyCached, None)
            }
            PrefetchAuthDecision::CoalesceInFlight => {
                if let Some(att_id) = existing_att {
                    if let Some(att) = self.attempts.get_mut(&att_id)
                        && att.is_speculative
                    {
                        att.consumers.insert(ConsumerRef::Speculative(prefetch_id));
                        att.dependent_targets.insert(target_node.clone());
                    }
                    SpecNodeStep::Scheduled(PrefetchStatus::Coalesced, Some(att_id))
                } else {
                    SpecNodeStep::Scheduled(PrefetchStatus::AlreadyCached, None)
                }
            }
            PrefetchAuthDecision::Admit => {
                let consumer = ConsumerRef::Speculative(prefetch_id);
                let node_gen = self.target_gen(&comp.id);
                match self.admit_attempt_with_class(
                    comp,
                    def,
                    key,
                    AttemptKind::Strict {
                        needs_repair: false,
                    },
                    true,
                    node_gen,
                    summary.dependencies,
                    summary.invocation_inputs,
                    None,
                    None,
                    std::slice::from_ref(&consumer),
                    target_node,
                    inner,
                    actions,
                ) {
                    Ok(att_id) => SpecNodeStep::Scheduled(PrefetchStatus::Admitted, Some(att_id)),
                    Err(_) => SpecNodeStep::Scheduled(
                        PrefetchStatus::Skipped(PrefetchAuthDecision::DroppedBudget),
                        None,
                    ),
                }
            }
            other => SpecNodeStep::Scheduled(PrefetchStatus::Skipped(other), None),
        }
    }

    pub(super) fn cancel_prefetch_locked(
        &mut self,
        prefetch_id: PrefetchId,
        actions: &mut Vec<OutboundAction>,
    ) -> bool {
        let Some(pf) = self.prefetches.get_mut(&prefetch_id) else {
            return false;
        };
        if pf.status.is_terminal() {
            return false;
        }
        pf.status = PrefetchStatus::Cancelled;
        self.detach_consumer_from_attempts(&ConsumerRef::Speculative(prefetch_id), actions);
        true
    }

    pub(super) fn cancel_speculative_for_target_locked(
        &mut self,
        target: &NodeId,
        actions: &mut Vec<OutboundAction>,
    ) -> usize {
        let to_cancel: Vec<PrefetchId> = self
            .prefetches
            .values()
            .filter(|pf| !pf.status.is_terminal() && &pf.target == target)
            .map(|pf| pf.id)
            .collect();
        let mut count = 0usize;
        for pid in to_cancel {
            if self.cancel_prefetch_locked(pid, actions) {
                count += 1;
            }
        }
        // Also cancel any purely speculative attempt directly computing `target`.
        let direct_attempts: Vec<AttemptId> = self
            .attempts
            .values()
            .filter(|a| {
                a.is_speculative
                    && a.authority == AttemptAuthority::Active
                    && (&a.node_id == target || a.dependent_targets.contains(target))
            })
            .map(|a| a.attempt_id)
            .collect();
        for att_id in direct_attempts {
            self.cancel_pure_speculative_attempt(att_id, actions);
        }
        count
    }

    pub(super) fn cancel_all_speculative_locked(
        &mut self,
        actions: &mut Vec<OutboundAction>,
    ) -> usize {
        let to_cancel: Vec<PrefetchId> = self
            .prefetches
            .values()
            .filter(|pf| !pf.status.is_terminal())
            .map(|pf| pf.id)
            .collect();
        let mut count = 0usize;
        for pid in to_cancel {
            if self.cancel_prefetch_locked(pid, actions) {
                count += 1;
            }
        }
        let remaining: Vec<AttemptId> = self
            .attempts
            .values()
            .filter(|a| a.is_speculative && a.authority == AttemptAuthority::Active)
            .map(|a| a.attempt_id)
            .collect();
        for att_id in remaining {
            self.cancel_pure_speculative_attempt(att_id, actions);
        }
        count
    }

    fn cancel_pure_speculative_attempt(
        &mut self,
        attempt_id: AttemptId,
        actions: &mut Vec<OutboundAction>,
    ) {
        let Some((node_id, lifecycle, token, key_tuple)) =
            self.attempts.get_mut(&attempt_id).and_then(|att| {
                if !att.is_speculative || att.authority != AttemptAuthority::Active {
                    return None;
                }
                att.authority = AttemptAuthority::Cancelled;
                Some((
                    att.node_id.clone(),
                    att.lifecycle,
                    att.cancellation.clone(),
                    (att.workspace.clone(), att.computation_key, false),
                ))
            })
        else {
            return;
        };
        if self.in_flight_by_key.get(&key_tuple) == Some(&attempt_id) {
            self.in_flight_by_key.remove(&key_tuple);
        }
        if lifecycle == AttemptLifecycle::Queued {
            self.remove_queued_attempt(attempt_id, &node_id);
        }
        actions.push(OutboundAction::CancelToken(token));
        self.mark_prefetches_cancelled_for_attempt(attempt_id);
    }

    pub(super) fn set_prefetch_window_locked(
        &mut self,
        targets: &[NodeId],
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<Vec<PrefetchWindowEntry>, CoordinatorError> {
        if self.shutdown {
            return Err(CoordinatorError::Shutdown);
        }
        for node_id in targets {
            if self.engine.graph().node(node_id).is_none() {
                return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                    node: node_id.clone(),
                }));
            }
        }
        let target_set: BTreeSet<&NodeId> = targets.iter().collect();
        let outside: Vec<PrefetchId> = self
            .prefetches
            .values()
            .filter(|pf| !pf.status.is_terminal() && !target_set.contains(&pf.target))
            .map(|pf| pf.id)
            .collect();
        for pid in outside {
            let _ = self.cancel_prefetch_locked(pid, actions);
        }

        let mut receipts = Vec::with_capacity(targets.len());
        let mut seen = BTreeSet::new();
        for target in targets {
            if !seen.insert(target.clone()) {
                continue;
            }
            if let Some(existing) = self
                .prefetches
                .values()
                .find(|pf| !pf.status.is_terminal() && &pf.target == target)
                .cloned()
            {
                receipts.push((
                    existing.id,
                    existing.target,
                    existing.status,
                    existing.attempt_id,
                ));
            } else {
                let (pid, status, att_id) =
                    self.prefetch_target_locked(target, now, inner, actions)?;
                receipts.push((pid, target.clone(), status, att_id));
            }
        }
        Ok(receipts)
    }

    pub(super) fn handle_speculative_complete(
        &mut self,
        att: &ActiveAttempt,
        outcome: ExecutionOutcome,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        let ExecutionOutcome::Completed(output_env) = outcome else {
            self.mark_prefetches_cancelled_for_attempt(att.attempt_id);
            return;
        };
        if att.authority != AttemptAuthority::Active
            || att.origin_epoch != self.config.session_epoch
        {
            self.mark_prefetches_cancelled_for_attempt(att.attempt_id);
            return;
        }
        let Some(GraphNode::Computation(comp)) = self.engine.graph().node(&att.node_id).cloned()
        else {
            self.mark_prefetches_cancelled_for_attempt(att.attempt_id);
            return;
        };
        let Some(def) = self.engine.graph().definition(&comp.computation).cloned() else {
            self.mark_prefetches_cancelled_for_attempt(att.attempt_id);
            return;
        };
        let Ok(equiv_digest) = validate_output(&comp.id, &def, &output_env) else {
            self.mark_prefetches_cancelled_for_attempt(att.attempt_id);
            return;
        };
        if self.current_desired_key_for_node(&comp, &def, now) != Some(att.computation_key) {
            self.mark_prefetches_cancelled_for_attempt(att.attempt_id);
            return;
        }

        let equiv_contract = def.equivalence().descriptor();
        let conflict = self.retain_attempt_output(
            att,
            &comp,
            &def,
            &output_env,
            equiv_digest,
            &equiv_contract,
        );
        if conflict.is_some() {
            self.mark_prefetches_cancelled_for_attempt(att.attempt_id);
            return;
        }

        let waiting_prefetches: Vec<(PrefetchId, NodeId)> = att
            .consumers
            .iter()
            .filter_map(|c| match c {
                ConsumerRef::Speculative(pid) => self
                    .prefetches
                    .get(pid)
                    .filter(|pf| !pf.status.is_terminal())
                    .map(|pf| (*pid, pf.target.clone())),
                _ => None,
            })
            .collect();

        for (pid, pf_target) in waiting_prefetches {
            if pf_target == comp.id {
                if let Some(pf) = self.prefetches.get_mut(&pid) {
                    pf.status = PrefetchStatus::Completed;
                }
            } else if let Some(reachable) = self.engine.graph().reachable_subgraph(&pf_target) {
                let (next_status, next_att) = self
                    .step_speculative_subgraph(pid, &pf_target, &reachable, now, inner, actions);
                if let Some(pf) = self.prefetches.get_mut(&pid) {
                    pf.status = if next_status == PrefetchStatus::AlreadyCached {
                        PrefetchStatus::Completed
                    } else {
                        next_status
                    };
                    pf.attempt_id = next_att;
                }
            }
        }
    }

    // ========================================================================
    // Isolated Transient Preview Scopes (Q37, Roadmap M6, A17)
    // ========================================================================

    pub(super) fn begin_transient_scope_locked(
        &mut self,
    ) -> Result<TransientScopeId, CoordinatorError> {
        if self.shutdown {
            return Err(CoordinatorError::Shutdown);
        }
        self.next_transient_scope_id = self.next_transient_scope_id.saturating_add(1);
        let id = TransientScopeId(self.next_transient_scope_id);
        let rev = self.engine.revision();
        self.transient_scopes
            .insert(id, TransientScopeState::new(id, rev));
        Ok(id)
    }

    fn require_open_scope(
        &self,
        scope_id: TransientScopeId,
    ) -> Result<&TransientScopeState, CoordinatorError> {
        if self.shutdown {
            return Err(CoordinatorError::Shutdown);
        }
        let Some(scope) = self.transient_scopes.get(&scope_id) else {
            return Err(CoordinatorError::TransientScopeClosed { scope_id });
        };
        if scope.closed {
            return Err(CoordinatorError::TransientScopeClosed { scope_id });
        }
        Ok(scope)
    }

    fn validate_input_override(
        &self,
        node_id: &NodeId,
        state: &InputState<ValueEnvelope>,
    ) -> Result<(), CoordinatorError> {
        let Some(gn) = self.engine.graph().node(node_id) else {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: node_id.clone(),
            }));
        };
        let GraphNode::Input(inp) = gn else {
            return Err(CoordinatorError::Eval(EvalError::NotAnInputNode {
                node: node_id.clone(),
            }));
        };
        if let InputState::Available(env) = state
            && env.schema() != &inp.schema
        {
            return Err(CoordinatorError::Eval(EvalError::InputSchemaMismatch {
                node: node_id.clone(),
                expected: Box::new(inp.schema.clone()),
                actual: Box::new(env.schema().clone()),
            }));
        }
        Ok(())
    }

    pub(super) fn transient_set_input_locked(
        &mut self,
        scope_id: TransientScopeId,
        node_id: &NodeId,
        state: InputState<ValueEnvelope>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<Revision, CoordinatorError> {
        let _ = self.require_open_scope(scope_id)?;
        self.validate_input_override(node_id, &state)?;
        let affected = self
            .engine
            .graph()
            .downstream_closure(node_id)
            .unwrap_or_default();
        let rev = {
            let Some(scope) = self.transient_scopes.get_mut(&scope_id) else {
                return Err(CoordinatorError::TransientScopeClosed { scope_id });
            };
            scope.overrides.insert(node_id.clone(), state);
            scope.revision = scope.revision.next();
            scope.generation = scope.generation.next();
            for n in &affected {
                scope.last_results.remove(n);
            }
            scope.revision
        };
        self.cancel_transient_scope_downstream(scope_id, &affected, actions);
        Ok(rev)
    }

    pub(super) fn transient_clear_override_locked(
        &mut self,
        scope_id: TransientScopeId,
        node_id: &NodeId,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<Revision, CoordinatorError> {
        let _ = self.require_open_scope(scope_id)?;
        let Some(gn) = self.engine.graph().node(node_id) else {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: node_id.clone(),
            }));
        };
        if !matches!(gn, GraphNode::Input(_)) {
            return Err(CoordinatorError::Eval(EvalError::NotAnInputNode {
                node: node_id.clone(),
            }));
        }
        let affected = self
            .engine
            .graph()
            .downstream_closure(node_id)
            .unwrap_or_default();
        let rev = {
            let Some(scope) = self.transient_scopes.get_mut(&scope_id) else {
                return Err(CoordinatorError::TransientScopeClosed { scope_id });
            };
            scope.overrides.remove(node_id);
            scope.revision = scope.revision.next();
            scope.generation = scope.generation.next();
            for n in &affected {
                scope.last_results.remove(n);
            }
            scope.revision
        };
        self.cancel_transient_scope_downstream(scope_id, &affected, actions);
        Ok(rev)
    }

    pub(super) fn transient_overrides_locked(
        &self,
        scope_id: TransientScopeId,
    ) -> Result<BTreeMap<NodeId, InputStateKind>, CoordinatorError> {
        let scope = self.require_open_scope(scope_id)?;
        Ok(scope
            .overrides
            .iter()
            .map(|(k, v)| (k.clone(), v.kind()))
            .collect())
    }

    pub(super) fn invalidate_open_transient_scopes_for_committed_edit(
        &mut self,
        committed_node: &NodeId,
        affected: &[NodeId],
        actions: &mut Vec<OutboundAction>,
    ) {
        let scope_ids: Vec<TransientScopeId> = self
            .transient_scopes
            .values()
            .filter(|s| !s.closed && !s.overrides.contains_key(committed_node))
            .map(|s| s.id)
            .collect();
        for scope_id in scope_ids {
            if let Some(scope) = self.transient_scopes.get_mut(&scope_id) {
                scope.generation = scope.generation.next();
                for n in affected {
                    scope.last_results.remove(n);
                }
            }
            self.cancel_transient_scope_downstream(scope_id, affected, actions);
        }
    }

    fn cancel_transient_scope_downstream(
        &mut self,
        scope_id: TransientScopeId,
        affected: &[NodeId],
        actions: &mut Vec<OutboundAction>,
    ) {
        let affected_set: BTreeSet<&NodeId> = affected.iter().collect();
        let req_ids: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| r.transient_scope == Some(scope_id) && affected_set.contains(&r.target))
            .map(|r| r.id)
            .collect();
        for req_id in req_ids {
            if let Some(req) = self.requests.remove(&req_id) {
                self.detach_consumer_from_attempts(&ConsumerRef::Request(req_id), actions);
                actions.push(OutboundAction::resolve_request(
                    req.slot,
                    Err(CoordinatorError::RequestCancelled { target: req.target }),
                ));
            }
        }
        let att_ids: Vec<AttemptId> = self
            .attempts
            .values()
            .filter(|a| {
                a.kind == AttemptKind::Transient { scope_id }
                    && a.authority == AttemptAuthority::Active
                    && (affected_set.contains(&a.node_id)
                        || a.dependent_targets.iter().any(|t| affected_set.contains(t)))
            })
            .map(|a| a.attempt_id)
            .collect();
        for att_id in att_ids {
            self.cancel_transient_attempt(att_id, actions);
        }
    }

    fn cancel_transient_attempt(
        &mut self,
        attempt_id: AttemptId,
        actions: &mut Vec<OutboundAction>,
    ) {
        let Some((node_id, lifecycle, token, key_tuple)) =
            self.attempts.get_mut(&attempt_id).and_then(|att| {
                if !att.kind.is_transient() || att.authority != AttemptAuthority::Active {
                    return None;
                }
                att.authority = AttemptAuthority::Cancelled;
                Some((
                    att.node_id.clone(),
                    att.lifecycle,
                    att.cancellation.clone(),
                    (att.workspace.clone(), att.computation_key, true),
                ))
            })
        else {
            return;
        };
        if self.in_flight_by_key.get(&key_tuple) == Some(&attempt_id) {
            self.in_flight_by_key.remove(&key_tuple);
        }
        if lifecycle == AttemptLifecycle::Queued {
            self.remove_queued_attempt(attempt_id, &node_id);
        }
        actions.push(OutboundAction::CancelToken(token));
    }

    fn cancel_all_for_transient_scope(
        &mut self,
        scope_id: TransientScopeId,
        actions: &mut Vec<OutboundAction>,
    ) {
        let req_ids: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| r.transient_scope == Some(scope_id))
            .map(|r| r.id)
            .collect();
        for req_id in req_ids {
            if let Some(req) = self.requests.remove(&req_id) {
                self.detach_consumer_from_attempts(&ConsumerRef::Request(req_id), actions);
                actions.push(OutboundAction::resolve_request(
                    req.slot,
                    Err(CoordinatorError::RequestCancelled { target: req.target }),
                ));
            }
        }
        let att_ids: Vec<AttemptId> = self
            .attempts
            .values()
            .filter(|a| {
                a.kind == AttemptKind::Transient { scope_id }
                    && a.authority == AttemptAuthority::Active
            })
            .map(|a| a.attempt_id)
            .collect();
        for att_id in att_ids {
            self.cancel_transient_attempt(att_id, actions);
        }
    }

    pub(super) fn transient_discard_locked(
        &mut self,
        scope_id: TransientScopeId,
        actions: &mut Vec<OutboundAction>,
    ) {
        let Some(scope) = self.transient_scopes.get_mut(&scope_id) else {
            return;
        };
        if scope.closed {
            return;
        }
        scope.closed = true;
        scope.overrides.clear();
        scope.last_results.clear();
        scope.latest_only_pending.clear();
        self.cancel_all_for_transient_scope(scope_id, actions);
        self.transient_scopes.remove(&scope_id);
    }

    pub(super) fn transient_commit_locked(
        &mut self,
        scope_id: TransientScopeId,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<Revision, CoordinatorError> {
        let _ = self.require_open_scope(scope_id)?;
        let overrides = {
            let Some(scope) = self.transient_scopes.get_mut(&scope_id) else {
                return Err(CoordinatorError::TransientScopeClosed { scope_id });
            };
            scope.closed = true;
            scope.last_results.clear();
            scope.latest_only_pending.clear();
            std::mem::take(&mut scope.overrides)
        };
        self.cancel_all_for_transient_scope(scope_id, actions);
        self.transient_scopes.remove(&scope_id);

        if overrides.is_empty() {
            return Ok(self.engine.revision());
        }

        let mut final_rev = self.engine.revision();
        let mut all_affected = BTreeSet::new();
        let mut edited_inputs = Vec::new();
        for (node_id, state) in overrides {
            let available_env = match &state {
                InputState::Available(env) => Some(env.clone()),
                _ => None,
            };
            final_rev = self.engine.set_input_state(node_id.clone(), state)?;
            if let Some(GraphNode::Input(inp)) = self.engine.graph().node(&node_id)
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
                        source_revision: final_rev,
                        computation_key: None,
                    },
                );
            }
            if let Some(down) = self.engine.graph().downstream_closure(&node_id) {
                for n in &down {
                    all_affected.insert(n.clone());
                }
                edited_inputs.push((node_id, down));
            }
        }

        let affected_ordered: Vec<NodeId> = all_affected.into_iter().collect();
        for affected_node in &affected_ordered {
            self.advance_target_generation(affected_node, actions);
        }
        for (edited_node, down) in &edited_inputs {
            self.invalidate_open_transient_scopes_for_committed_edit(edited_node, down, actions);
        }
        for affected_node in &affected_ordered {
            self.reconcile_subscribed_after_edit(affected_node, now, inner, actions);
        }
        Ok(final_rev)
    }

    pub(super) fn transient_status_locked(
        &self,
        scope_id: TransientScopeId,
        target_node: &NodeId,
        mode: ReadMode,
        now: Duration,
    ) -> Result<TargetSnapshot, CoordinatorError> {
        let scope = self.require_open_scope(scope_id)?;
        let Some(graph_node) = self.engine.graph().node(target_node) else {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: target_node.clone(),
            }));
        };
        let (_, strict_status) = self.walk_strict_readonly(target_node, now);
        let (walked, overridden, plans) =
            self.walk_transient_readonly(scope, target_node, mode, strict_status, now);
        let target_id = graph_node.target_id();
        let any_override = overridden.get(target_node).copied().unwrap_or(false);
        let node_state = walked.get(target_node).unwrap_or(&EMPTY_BLOCKED);

        if let WalkNode::Available(avail) = node_state {
            if !any_override {
                return Ok(self.snapshot_from_available(
                    target_id,
                    mode,
                    scope.generation,
                    scope.revision,
                    avail,
                ));
            }
            let info = plans.get(target_node).map_or_else(
                || ProvisionalInfo {
                    actual_inputs: BTreeMap::new(),
                    desired_inputs: Vec::new(),
                    source_revision: scope.revision,
                    age_revisions: 0,
                    reused_preview: false,
                    reason: ProvisionalReason::TransientOverride,
                    strict_status,
                },
                |p| {
                    let mut i = p.info.clone();
                    i.reused_preview = avail.reused;
                    i
                },
            );
            return Ok(TargetSnapshot {
                target: target_id,
                read_mode: mode,
                freshness: Freshness::Provisional,
                work_status: WorkStatus::Completed,
                session_epoch: self.config.session_epoch,
                generation: scope.generation,
                snapshot_revision: scope.revision,
                value: Some(avail.value.clone()),
                artifact_id: Some(avail.artifact_id),
                equivalence_digest: Some(avail.equivalence_digest),
                computation_key: avail.computation_key,
                attempt_id: avail.attempt_id,
                provisional: Some(info),
                transient_scope: Some(scope_id),
                failure: None,
                block_reasons: Vec::new(),
                reused: avail.reused,
                reuse_source: avail.reuse_source.clone(),
                pruned_edges: Vec::new(),
            });
        }

        let (work_status, failure, block_reasons) =
            self.extract_non_current_status(target_node, node_state, &walked, now);
        let attempt_id = match node_state {
            WalkNode::Running { attempt_id, .. } => Some(*attempt_id),
            _ => None,
        };
        Ok(TargetSnapshot {
            target: target_id,
            read_mode: mode,
            freshness: Freshness::Unavailable,
            work_status,
            session_epoch: self.config.session_epoch,
            generation: scope.generation,
            snapshot_revision: scope.revision,
            value: None,
            artifact_id: None,
            equivalence_digest: None,
            computation_key: None,
            attempt_id,
            provisional: None,
            transient_scope: Some(scope_id),
            failure,
            block_reasons,
            reused: false,
            reuse_source: None,
            pruned_edges: Vec::new(),
        })
    }

    pub(super) fn transient_begin_request_locked(
        &mut self,
        scope_id: TransientScopeId,
        target_node: &NodeId,
        options: RequestOptions,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<(RequestId, Arc<RequestSlot>), CoordinatorError> {
        let generation = self.require_open_scope(scope_id)?.generation;
        if self.engine.graph().node(target_node).is_none() {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: target_node.clone(),
            }));
        }
        self.next_request_id = self.next_request_id.saturating_add(1);
        let req_id = RequestId(self.next_request_id);
        let slot = RequestSlot::new();
        let consumer = ConsumerRef::Request(req_id);

        self.requests.insert(
            req_id,
            ActiveRequest {
                id: req_id,
                target: target_node.clone(),
                mode: options.mode,
                generation,
                force: options.force,
                forced: BTreeSet::new(),
                trigger_manual: options.trigger_manual,
                priority: options.priority,
                transient_scope: Some(scope_id),
                slot: Arc::clone(&slot),
            },
        );

        let step = self.step_transient_target(
            scope_id,
            target_node,
            options,
            std::slice::from_ref(&consumer),
            now,
            inner,
            actions,
        );
        match step {
            Ok(TransientStepOutcome::Ready(snap) | TransientStepOutcome::Terminal(snap)) => {
                self.requests.remove(&req_id);
                if let Some(att) = snap.attempt_id {
                    slot.set_attempt_id(att);
                }
                actions.push(OutboundAction::resolve_request(
                    Arc::clone(&slot),
                    Ok(*snap),
                ));
                Ok((req_id, slot))
            }
            Ok(TransientStepOutcome::InFlight(att_id)) => {
                slot.set_attempt_id(att_id);
                Ok((req_id, slot))
            }
            Ok(TransientStepOutcome::WaitingUpstream(opt_att)) => {
                if let Some(att_id) = opt_att {
                    slot.set_attempt_id(att_id);
                }
                Ok((req_id, slot))
            }
            Err(err) => {
                self.requests.remove(&req_id);
                self.detach_consumer_from_attempts(&consumer, actions);
                Err(err)
            }
        }
    }

    fn walk_transient_readonly(
        &self,
        scope: &TransientScopeState,
        target_node: &NodeId,
        mode: ReadMode,
        strict_status: StrictReadStatus,
        now: Duration,
    ) -> (
        BTreeMap<NodeId, WalkNode>,
        BTreeMap<NodeId, bool>,
        BTreeMap<NodeId, TransientNodePlan>,
    ) {
        let mut walked = BTreeMap::new();
        let mut overridden = BTreeMap::new();
        let mut plans = BTreeMap::new();
        let Some(reachable) = self.engine.graph().reachable_subgraph(target_node) else {
            return (walked, overridden, plans);
        };
        for node_id in &reachable {
            let Some(graph_node) = self.engine.graph().node(node_id) else {
                continue;
            };
            match graph_node {
                GraphNode::Input(inp) => {
                    if let Some(ov) = scope.overrides.get(&inp.id) {
                        walked.insert(node_id.clone(), resolve_input_state_walk(ov));
                        overridden.insert(node_id.clone(), true);
                    } else {
                        walked.insert(node_id.clone(), self.resolve_input_walk(inp));
                        overridden.insert(node_id.clone(), false);
                    }
                }
                GraphNode::Computation(comp) => {
                    let Some(def) = self.engine.graph().definition(&comp.computation) else {
                        walked.insert(
                            node_id.clone(),
                            WalkNode::Blocked {
                                reasons: Vec::new(),
                            },
                        );
                        continue;
                    };
                    let (state, is_ov, plan_opt) = self.resolve_transient_comp_readonly(
                        scope,
                        comp,
                        def,
                        mode,
                        strict_status,
                        &walked,
                        &overridden,
                        now,
                    );
                    overridden.insert(node_id.clone(), is_ov);
                    if let Some(plan) = plan_opt {
                        plans.insert(node_id.clone(), plan);
                    }
                    walked.insert(node_id.clone(), state);
                }
            }
        }
        (walked, overridden, plans)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn resolve_transient_comp_readonly(
        &self,
        scope: &TransientScopeState,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        mode: ReadMode,
        strict_status: StrictReadStatus,
        walked: &BTreeMap<NodeId, WalkNode>,
        overridden: &BTreeMap<NodeId, bool>,
        _now: Duration,
    ) -> (WalkNode, bool, Option<TransientNodePlan>) {
        let Some(plan) = self.plan_transient_comp_inputs(
            scope,
            comp,
            def,
            mode,
            strict_status,
            walked,
            overridden,
        ) else {
            let summary = self.inspect_comp_ports(comp, def, walked, None);
            return (
                WalkNode::Blocked {
                    reasons: summary.block_reasons,
                },
                false,
                None,
            );
        };
        let is_ov = plan.overridden;

        // Read-only lookup in authoritative catalog.
        let cached = self
            .engine
            .cached_slot(plan.semantic_key, def.cache_policy());
        let reuse_in = build_reuse_check_input(
            def,
            comp,
            plan.semantic_key,
            &plan.dependencies,
            cached.as_ref(),
            false,
        );
        match evaluate_cache_reuse(reuse_in) {
            ReuseCheckOutcome::BlockedByConflict => {
                return (
                    WalkNode::Blocked {
                        reasons: conflict_block_reasons(cached.as_ref(), plan.semantic_key),
                    },
                    is_ov,
                    Some(plan),
                );
            }
            ReuseCheckOutcome::Reuse => {
                if let Some(CatalogSlot::Validated(entry)) = cached {
                    return (
                        WalkNode::Available(Box::new(WalkAvailable {
                            artifact_id: entry.value.artifact_id(),
                            value: entry.value,
                            equivalence_digest: entry.equivalence_digest,
                            equivalence_contract: entry.equivalence_contract,
                            reused: true,
                            reuse_source: None,
                            reconsidered: false,
                            pruned_edges: Vec::new(),
                            computation_key: Some(plan.semantic_key),
                            attempt_id: Some(entry.attempt_id),
                        })),
                        is_ov,
                        Some(plan),
                    );
                }
            }
            ReuseCheckOutcome::Miss(_) => {}
        }

        if !is_ov && let Some(current) = self.published_value(comp, def, plan.semantic_key) {
            return (current, false, Some(plan));
        }

        if let Some(pub_t) = scope.last_results.get(&comp.id)
            && pub_t.generation == scope.generation
            && pub_t.provisional_key == plan.provisional_key
        {
            return (
                WalkNode::Available(Box::new(WalkAvailable {
                    artifact_id: pub_t.artifact_id,
                    value: pub_t.value.clone(),
                    equivalence_digest: pub_t.equivalence_digest,
                    equivalence_contract: pub_t.equivalence_contract.clone(),
                    reused: true,
                    reuse_source: None,
                    reconsidered: false,
                    pruned_edges: Vec::new(),
                    computation_key: Some(pub_t.provisional_key),
                    attempt_id: Some(pub_t.attempt_id),
                })),
                is_ov,
                Some(plan),
            );
        }

        if let Some(cached) =
            self.previews
                .peek_compatible(&plan.provisional_key, comp, def, &plan.dependencies)
        {
            return (
                WalkNode::Available(Box::new(WalkAvailable {
                    artifact_id: cached.value.artifact_id(),
                    value: cached.value,
                    equivalence_digest: cached.equivalence_digest,
                    equivalence_contract: cached.equivalence_contract,
                    reused: true,
                    reuse_source: None,
                    reconsidered: true,
                    pruned_edges: Vec::new(),
                    computation_key: Some(cached.provisional_key),
                    attempt_id: Some(cached.attempt_id),
                })),
                true,
                Some(plan),
            );
        }

        if let Some(&att_id) =
            self.in_flight_by_key
                .get(&(comp.workspace.clone(), plan.provisional_key, true))
            && let Some(att) = self.attempts.get(&att_id)
            && att.kind == (AttemptKind::Transient { scope_id: scope.id })
            && !att.authority.is_cancelled()
        {
            return (
                WalkNode::Running {
                    attempt_id: att_id,
                    lifecycle: att.lifecycle,
                    progress: att.progress,
                    progress_message: att.progress_message.clone(),
                },
                is_ov,
                Some(plan),
            );
        }

        if let Some(profile) = def.external_profile() {
            let state = self.external_walk(comp, profile, plan.semantic_key);
            return (state, is_ov, Some(plan));
        }
        (WalkNode::ManualIdle, is_ov, Some(plan))
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn plan_transient_comp_inputs(
        &self,
        scope: &TransientScopeState,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        mode: ReadMode,
        strict_status: StrictReadStatus,
        walked: &BTreeMap<NodeId, WalkNode>,
        overridden: &BTreeMap<NodeId, bool>,
    ) -> Option<TransientNodePlan> {
        let preview_rule = match &self.policy_for(&comp.id).preview {
            PreviewPolicy::Enabled(rule) => Some(rule.clone()),
            PreviewPolicy::Disabled => None,
        };
        let mut dependencies = BTreeMap::new();
        let mut invocation_inputs = BTreeMap::new();
        let mut actual_inputs = BTreeMap::new();
        let mut desired_inputs = Vec::new();
        let mut any_overridden = false;
        let mut substituted_stale = false;
        let mut primary_reason = None;
        let mut oldest_rev = scope.revision;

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
                    dependencies.insert(port_name.clone(), DependencyEvidence::IntentionallyAbsent);
                    invocation_inputs
                        .insert(port_name.clone(), ResolvedPortValue::IntentionallyAbsent);
                    actual_inputs.insert(
                        port_name.clone(),
                        ActualInputRef {
                            port: port_name.clone(),
                            upstream: None,
                            artifact_id: None,
                            is_provisional: false,
                            source_revision: Some(scope.revision),
                        },
                    );
                }
                PortBinding::Node(up_id) => {
                    let up_state = walked.get(up_id).unwrap_or(&EMPTY_BLOCKED);
                    let up_ov = overridden.get(up_id).copied().unwrap_or(false);
                    if up_ov {
                        any_overridden = true;
                    }
                    match up_state {
                        WalkNode::Available(avail) => {
                            dependencies.insert(
                                port_name.clone(),
                                DependencyEvidence::Available {
                                    upstream: Some(up_id.clone()),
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
                            actual_inputs.insert(
                                port_name.clone(),
                                ActualInputRef {
                                    port: port_name.clone(),
                                    upstream: Some(up_id.clone()),
                                    artifact_id: Some(avail.artifact_id),
                                    is_provisional: up_ov,
                                    source_revision: Some(if up_ov {
                                        scope.revision
                                    } else {
                                        self.engine.revision()
                                    }),
                                },
                            );
                        }
                        WalkNode::IntentionallyAbsent if port_spec.kind == PortKind::Optional => {
                            dependencies
                                .insert(port_name.clone(), DependencyEvidence::IntentionallyAbsent);
                            invocation_inputs
                                .insert(port_name.clone(), ResolvedPortValue::IntentionallyAbsent);
                            actual_inputs.insert(
                                port_name.clone(),
                                ActualInputRef {
                                    port: port_name.clone(),
                                    upstream: Some(up_id.clone()),
                                    artifact_id: None,
                                    is_provisional: up_ov,
                                    source_revision: Some(scope.revision),
                                },
                            );
                        }
                        _ => {
                            // If in Preview mode and this port wasn't explicitly overridden to unavailable/failed,
                            // allow M3 PreviewRule substitution from last_good.
                            if mode != ReadMode::Preview || up_ov {
                                return None;
                            }
                            let rule = preview_rule.as_ref()?;
                            let (prov_reason, desired_label, up_fail, state_allowed) =
                                self.classify_stale_upstream(up_id, up_state, rule)?;
                            let prior = self.last_good.get(up_id);
                            let not_conflicted = prior.is_some_and(|p| {
                                p.computation_key.is_none_or(|k| {
                                    !matches!(
                                        self.engine.catalog().get(&k),
                                        Some(CatalogSlot::Conflicted(_))
                                    )
                                })
                            });
                            let verdict = evaluate_preview_eligibility(PreviewEligibilityInput {
                                preview_mode_requested: true,
                                preview_rule_enabled: rule.allow_stale_ports.contains(port_name),
                                upstream_state_eligible: state_allowed,
                                prior_evidence_exists: prior.is_some(),
                                prior_not_conflicted: not_conflicted,
                                workspace_matches: prior
                                    .is_some_and(|p| p.workspace == comp.workspace),
                                scope_matches: !rule.require_matching_scope
                                    || prior.is_some_and(|p| {
                                        self.engine.graph().node(up_id).is_some_and(|gn| match gn {
                                            GraphNode::Input(_) => true,
                                            GraphNode::Computation(up_c) => up_c.scope == p.scope,
                                        })
                                    }),
                                schema_and_contract_matches: prior
                                    .is_some_and(|p| p.schema == port_spec.schema),
                                other_ports_ready: true,
                            });
                            if verdict != PreviewEligibility::EligibleProvisional {
                                return None;
                            }
                            let good = prior?;
                            substituted_stale = true;
                            primary_reason.get_or_insert(prov_reason);
                            oldest_rev = oldest_rev.min(good.source_revision);
                            dependencies.insert(
                                port_name.clone(),
                                DependencyEvidence::Available {
                                    upstream: Some(up_id.clone()),
                                    artifact_id: good.artifact_id,
                                    content_digest: good.value.content_digest(),
                                    equivalence_digest: good.equivalence_digest,
                                    equivalence_contract: good.equivalence_contract.clone(),
                                },
                            );
                            invocation_inputs.insert(
                                port_name.clone(),
                                ResolvedPortValue::Available(good.value.clone()),
                            );
                            actual_inputs.insert(
                                port_name.clone(),
                                ActualInputRef {
                                    port: port_name.clone(),
                                    upstream: Some(up_id.clone()),
                                    artifact_id: Some(good.artifact_id),
                                    is_provisional: true,
                                    source_revision: Some(good.source_revision),
                                },
                            );
                            desired_inputs.push(DesiredInput {
                                port: port_name.clone(),
                                upstream: up_id.clone(),
                                desired: desired_label,
                                reason: prov_reason,
                                failure: up_fail,
                            });
                        }
                    }
                }
            }
        }

        let semantic_key = compute_computation_key(comp, def, &dependencies);
        let provisional_key = compute_provisional_key(comp, def, &dependencies);
        let reason = if any_overridden {
            ProvisionalReason::TransientOverride
        } else {
            primary_reason.unwrap_or(ProvisionalReason::TransientOverride)
        };
        let info = ProvisionalInfo {
            actual_inputs,
            desired_inputs,
            source_revision: oldest_rev,
            age_revisions: self
                .engine
                .revision()
                .get()
                .saturating_sub(oldest_rev.get()),
            reused_preview: false,
            reason,
            strict_status,
        };
        Some(TransientNodePlan {
            overridden: any_overridden || substituted_stale,
            provisional_key,
            semantic_key,
            dependencies,
            invocation_inputs,
            info,
        })
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn step_transient_target(
        &mut self,
        scope_id: TransientScopeId,
        target_node: &NodeId,
        options: RequestOptions,
        consumers: &[ConsumerRef],
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<TransientStepOutcome, CoordinatorError> {
        let (scope_gen, scope_rev, scope_overrides, scope_last) = {
            let scope = self.require_open_scope(scope_id)?;
            (
                scope.generation,
                scope.revision,
                scope.overrides.clone(),
                scope.last_results.clone(),
            )
        };
        let Some(reachable) = self.engine.graph().reachable_subgraph(target_node) else {
            return Err(CoordinatorError::Eval(EvalError::UnknownNode {
                node: target_node.clone(),
            }));
        };
        let (_, strict_status) = self.walk_strict_readonly(target_node, now);

        let mut walked = BTreeMap::new();
        let mut overridden = BTreeMap::new();
        let mut target_plan: Option<TransientNodePlan> = None;
        let mut upstream_att = None;

        for node_id in &reachable {
            let Some(graph_node) = self.engine.graph().node(node_id).cloned() else {
                continue;
            };
            match graph_node {
                GraphNode::Input(inp) => {
                    if let Some(ov) = scope_overrides.get(&inp.id) {
                        walked.insert(node_id.clone(), resolve_input_state_walk(ov));
                        overridden.insert(node_id.clone(), true);
                    } else {
                        walked.insert(node_id.clone(), self.resolve_input_walk(&inp));
                        overridden.insert(node_id.clone(), false);
                    }
                }
                GraphNode::Computation(comp) => {
                    let Some(def) = self.engine.graph().definition(&comp.computation).cloned()
                    else {
                        continue;
                    };
                    let force_this = should_force_node(options.force, &def, &comp.id, target_node);
                    let (walk_res, is_ov, plan_opt) = self.step_transient_comp_node(
                        scope_id,
                        scope_gen,
                        &scope_last,
                        &comp,
                        &def,
                        target_node,
                        options,
                        force_this,
                        strict_status,
                        consumers,
                        &walked,
                        &overridden,
                        inner,
                        actions,
                    )?;
                    if let WalkNode::Running { attempt_id, .. } = &walk_res {
                        upstream_att = Some(*attempt_id);
                    }
                    overridden.insert(node_id.clone(), is_ov);
                    if node_id == target_node {
                        target_plan = plan_opt;
                    }
                    walked.insert(node_id.clone(), walk_res);
                }
            }
        }

        let final_state = walked.get(target_node).unwrap_or(&EMPTY_BLOCKED);
        let target_is_ov = overridden.get(target_node).copied().unwrap_or(false);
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
                if !target_is_ov && !avail.reconsidered {
                    // Unaffected by overrides and satisfied directly from committed evidence.
                    let snap = self.snapshot_from_available(
                        target_id,
                        options.mode,
                        scope_gen,
                        scope_rev,
                        avail,
                    );
                    return Ok(TransientStepOutcome::Ready(Box::new(snap)));
                }
                let info = target_plan.map_or_else(
                    || ProvisionalInfo {
                        actual_inputs: BTreeMap::new(),
                        desired_inputs: Vec::new(),
                        source_revision: scope_rev,
                        age_revisions: 0,
                        reused_preview: false,
                        reason: ProvisionalReason::TransientOverride,
                        strict_status,
                    },
                    |p| {
                        let mut i = p.info;
                        i.reused_preview = avail.reused;
                        i
                    },
                );
                let snap = TargetSnapshot {
                    target: target_id,
                    read_mode: options.mode,
                    freshness: Freshness::Provisional,
                    work_status: WorkStatus::Completed,
                    session_epoch: self.config.session_epoch,
                    generation: scope_gen,
                    snapshot_revision: scope_rev,
                    value: Some(avail.value.clone()),
                    artifact_id: Some(avail.artifact_id),
                    equivalence_digest: Some(avail.equivalence_digest),
                    computation_key: avail.computation_key,
                    attempt_id: avail.attempt_id,
                    provisional: Some(info),
                    transient_scope: Some(scope_id),
                    failure: None,
                    block_reasons: Vec::new(),
                    reused: avail.reused,
                    reuse_source: avail.reuse_source.clone(),
                    pruned_edges: Vec::new(),
                };
                Ok(TransientStepOutcome::Ready(Box::new(snap)))
            }
            WalkNode::Running { attempt_id, .. } => Ok(TransientStepOutcome::InFlight(*attempt_id)),
            WalkNode::Blocked { .. } | WalkNode::Failed { .. } | WalkNode::Unavailable { .. }
                if upstream_att.is_some()
                    && reachable.iter().any(|id| {
                        id != target_node
                            && matches!(walked.get(id), Some(WalkNode::Running { .. }))
                    }) =>
            {
                Ok(TransientStepOutcome::WaitingUpstream(upstream_att))
            }
            _ => {
                let snap =
                    self.transient_status_locked(scope_id, target_node, options.mode, now)?;
                Ok(TransientStepOutcome::Terminal(Box::new(snap)))
            }
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn step_transient_comp_node(
        &mut self,
        scope_id: TransientScopeId,
        scope_gen: Generation,
        scope_last: &BTreeMap<NodeId, PublishedTransient>,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        requesting_target: &NodeId,
        options: RequestOptions,
        force_this: bool,
        strict_status: StrictReadStatus,
        consumers: &[ConsumerRef],
        walked: &BTreeMap<NodeId, WalkNode>,
        overridden: &BTreeMap<NodeId, bool>,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> Result<(WalkNode, bool, Option<TransientNodePlan>), CoordinatorError> {
        // Attach consumers to any running upstream transient attempts.
        let port_summary = self.inspect_comp_ports(comp, def, walked, None);
        for up_att in &port_summary.running_upstream_attempts {
            if let Some(att) = self.attempts.get_mut(up_att) {
                att.dependent_targets.insert(requesting_target.clone());
                for c in consumers {
                    att.consumers.insert(c.clone());
                }
            }
        }

        let Some(scope_ref) = self.transient_scopes.get(&scope_id) else {
            return Err(CoordinatorError::TransientScopeClosed { scope_id });
        };
        let Some(plan) = self.plan_transient_comp_inputs(
            scope_ref,
            comp,
            def,
            options.mode,
            strict_status,
            walked,
            overridden,
        ) else {
            return Ok((
                WalkNode::Blocked {
                    reasons: port_summary.block_reasons,
                },
                false,
                None,
            ));
        };
        let is_ov = plan.overridden;
        let force_this = force_this
            && self.consume_force(
                requesting_target,
                Some(scope_id),
                &comp.id,
                plan.provisional_key,
            );

        // 1. Read-only check against authoritative validated catalog (zero writes!).
        if !force_this {
            let lookup = self.engine.lookup(plan.semantic_key, def);
            let slot = lookup.slot;
            let reuse_in = build_reuse_check_input(
                def,
                comp,
                plan.semantic_key,
                &plan.dependencies,
                slot.as_ref(),
                false,
            );
            match evaluate_cache_reuse(reuse_in) {
                ReuseCheckOutcome::BlockedByConflict => {
                    return Ok((
                        WalkNode::Blocked {
                            reasons: conflict_block_reasons(slot.as_ref(), plan.semantic_key),
                        },
                        is_ov,
                        Some(plan),
                    ));
                }
                ReuseCheckOutcome::Reuse => {
                    if let Some(CatalogSlot::Validated(entry)) = slot {
                        return Ok((
                            WalkNode::Available(Box::new(WalkAvailable {
                                artifact_id: entry.value.artifact_id(),
                                value: entry.value,
                                equivalence_digest: entry.equivalence_digest,
                                equivalence_contract: entry.equivalence_contract,
                                reused: true,
                                reuse_source: None,
                                reconsidered: false,
                                pruned_edges: Vec::new(),
                                computation_key: Some(plan.semantic_key),
                                attempt_id: Some(entry.attempt_id),
                            })),
                            is_ov,
                            Some(plan),
                        ));
                    }
                }
                ReuseCheckOutcome::Miss(_) => {}
            }
            if !is_ov && let Some(current) = self.published_value(comp, def, plan.semantic_key) {
                return Ok((current, false, Some(plan)));
            }
        }

        // 2. Scope-local last result for the same generation (handles CachePolicy::Disabled chains).
        if !force_this
            && let Some(pub_t) = scope_last.get(&comp.id)
            && pub_t.generation == scope_gen
            && pub_t.provisional_key == plan.provisional_key
        {
            return Ok((
                WalkNode::Available(Box::new(WalkAvailable {
                    artifact_id: pub_t.artifact_id,
                    value: pub_t.value.clone(),
                    equivalence_digest: pub_t.equivalence_digest,
                    equivalence_contract: pub_t.equivalence_contract.clone(),
                    reused: true,
                    reuse_source: None,
                    reconsidered: true,
                    pruned_edges: Vec::new(),
                    computation_key: Some(pub_t.provisional_key),
                    attempt_id: Some(pub_t.attempt_id),
                })),
                true,
                Some(plan),
            ));
        }

        // 3. Separate bounded LRU preview cache hit (zero writes to persistent storage!).
        if !force_this
            && let Some(cached) = self.previews.lookup_compatible(
                &plan.provisional_key,
                comp,
                def,
                &plan.dependencies,
            )
        {
            return Ok((
                WalkNode::Available(Box::new(WalkAvailable {
                    artifact_id: cached.value.artifact_id(),
                    value: cached.value,
                    equivalence_digest: cached.equivalence_digest,
                    equivalence_contract: cached.equivalence_contract,
                    reused: true,
                    reuse_source: None,
                    reconsidered: true,
                    pruned_edges: Vec::new(),
                    computation_key: Some(cached.provisional_key),
                    attempt_id: Some(cached.attempt_id),
                })),
                true,
                Some(plan),
            ));
        }

        // 4. Coalesce with an active transient attempt for the same scope and provisional key.
        let key_tuple = (comp.workspace.clone(), plan.provisional_key, true);
        if !force_this
            && let Some(&att_id) = self.in_flight_by_key.get(&key_tuple)
            && let Some(att) = self.attempts.get_mut(&att_id)
            && att.kind == (AttemptKind::Transient { scope_id })
            && att.authority == AttemptAuthority::Active
        {
            for c in consumers {
                att.consumers.insert(c.clone());
            }
            att.dependent_targets.insert(requesting_target.clone());
            let lifecycle = att.lifecycle;
            let progress = att.progress;
            let progress_message = att.progress_message.clone();
            return Ok((
                WalkNode::Running {
                    attempt_id: att_id,
                    lifecycle,
                    progress,
                    progress_message,
                },
                true,
                Some(plan),
            ));
        }

        // A transient edit can never submit external work (A11, A17).
        if let Some(profile) = def.external_profile() {
            let state = self.external_walk(comp, profile, plan.semantic_key);
            return Ok((state, is_ov, Some(plan)));
        }

        // 5. Execution policy gate: respect Manual and LatestOnly (A17)!
        let policy = self.policy_for(&comp.id);
        if policy.execution == ExecutionPolicy::Manual && !force_this && !options.trigger_manual {
            return Ok((WalkNode::ManualIdle, is_ov, Some(plan)));
        }
        if policy.execution == ExecutionPolicy::LatestOnly
            && !force_this
            && let Some(running_att) = self
                .attempts
                .values()
                .find(|a| {
                    a.node_id == comp.id
                        && a.kind == AttemptKind::Transient { scope_id }
                        && a.lifecycle == AttemptLifecycle::Running
                })
                .map(|a| a.attempt_id)
        {
            if let Some(scope) = self.transient_scopes.get_mut(&scope_id) {
                scope.latest_only_pending.insert(comp.id.clone());
            }
            return Ok((
                WalkNode::Running {
                    attempt_id: running_att,
                    lifecycle: AttemptLifecycle::Running,
                    progress: None,
                    progress_message: None,
                },
                true,
                Some(plan),
            ));
        }

        let attempt_id = self.admit_attempt_with_class(
            comp,
            def,
            plan.provisional_key,
            AttemptKind::Transient { scope_id },
            false,
            scope_gen,
            plan.dependencies.clone(),
            plan.invocation_inputs.clone(),
            Some(plan.info.clone()),
            None,
            consumers,
            requesting_target,
            inner,
            actions,
        )?;
        let lifecycle = self
            .attempts
            .get(&attempt_id)
            .map_or(AttemptLifecycle::Queued, |a| a.lifecycle);
        Ok((
            WalkNode::Running {
                attempt_id,
                lifecycle,
                progress: None,
                progress_message: None,
            },
            true,
            Some(plan),
        ))
    }

    pub(super) fn handle_transient_complete(
        &mut self,
        att: &ActiveAttempt,
        scope_id: TransientScopeId,
        outcome: ExecutionOutcome,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        match outcome {
            ExecutionOutcome::Cancelled => {
                self.resolve_requests_for_cancelled_attempt(att, actions);
                self.maybe_resume_transient_latest_only(
                    scope_id,
                    &att.node_id,
                    now,
                    inner,
                    actions,
                );
            }
            ExecutionOutcome::Failed(comp_err) => {
                if att.authority != AttemptAuthority::Active {
                    self.maybe_resume_transient_latest_only(
                        scope_id,
                        &att.node_id,
                        now,
                        inner,
                        actions,
                    );
                    return;
                }
                let failure = computation_error_to_failure(&comp_err);
                self.resolve_transient_requests_on_failure(scope_id, att, &failure, now, actions);
                self.maybe_resume_transient_latest_only(
                    scope_id,
                    &att.node_id,
                    now,
                    inner,
                    actions,
                );
            }
            ExecutionOutcome::Completed(output_env) => {
                self.finish_transient_success(att, scope_id, &output_env, now, inner, actions);
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn finish_transient_success(
        &mut self,
        att: &ActiveAttempt,
        scope_id: TransientScopeId,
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
                let matching: Vec<RequestId> = self
                    .requests
                    .values()
                    .filter(|r| r.transient_scope == Some(scope_id) && r.target == comp.id)
                    .map(|r| r.id)
                    .collect();
                for req_id in matching {
                    if let Some(req) = self.requests.remove(&req_id) {
                        actions.push(OutboundAction::resolve_request(
                            req.slot,
                            Err(CoordinatorError::Eval(eval_err.clone())),
                        ));
                    }
                }
                return;
            }
        };
        let equiv_contract = def.equivalence().descriptor();

        // Guaranteed by `evaluate_m6_retention`: retains ONLY in bounded PreviewCache or Discards.
        // NEVER writes to Catalog or persistent Storage!
        let _ =
            self.retain_attempt_output(att, &comp, &def, output_env, equiv_digest, &equiv_contract);

        let Some((scope_gen, scope_rev, is_open)) = self
            .transient_scopes
            .get(&scope_id)
            .map(|s| (s.generation, s.revision, !s.closed))
        else {
            return;
        };
        if !is_open
            || att.authority != AttemptAuthority::Active
            || att.origin_generation != scope_gen
        {
            self.maybe_resume_transient_latest_only(scope_id, &comp.id, now, inner, actions);
            return;
        }
        let info = att.provisional_info.clone().unwrap_or(ProvisionalInfo {
            actual_inputs: BTreeMap::new(),
            desired_inputs: Vec::new(),
            source_revision: scope_rev,
            age_revisions: 0,
            reused_preview: false,
            reason: ProvisionalReason::TransientOverride,
            strict_status: StrictReadStatus::Idle,
        });
        if let Some(scope) = self.transient_scopes.get_mut(&scope_id) {
            scope.last_results.insert(
                comp.id.clone(),
                PublishedTransient {
                    generation: scope_gen,
                    provisional_key: att.computation_key,
                    attempt_id: att.attempt_id,
                    artifact_id: output_env.artifact_id(),
                    equivalence_digest: equiv_digest,
                    equivalence_contract: equiv_contract,
                    value: output_env.clone(),
                },
            );
        }

        let matching: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| {
                r.transient_scope == Some(scope_id)
                    && r.target == comp.id
                    && r.generation == scope_gen
            })
            .map(|r| r.id)
            .collect();
        for req_id in matching {
            if let Some(req) = self.requests.remove(&req_id) {
                let snap = TargetSnapshot {
                    target: GraphNode::Computation(comp.clone()).target_id(),
                    read_mode: req.mode,
                    freshness: Freshness::Provisional,
                    work_status: WorkStatus::Completed,
                    session_epoch: self.config.session_epoch,
                    generation: scope_gen,
                    snapshot_revision: scope_rev,
                    value: Some(output_env.clone()),
                    artifact_id: Some(output_env.artifact_id()),
                    equivalence_digest: Some(equiv_digest),
                    computation_key: Some(att.computation_key),
                    attempt_id: Some(att.attempt_id),
                    provisional: Some(info.clone()),
                    transient_scope: Some(scope_id),
                    failure: None,
                    block_reasons: Vec::new(),
                    reused: false,
                    reuse_source: None,
                    pruned_edges: Vec::new(),
                };
                actions.push(OutboundAction::resolve_request(req.slot, Ok(snap)));
            }
        }

        // Advance any downstream transient requests in this scope.
        let downstream_targets: Vec<NodeId> = att
            .dependent_targets
            .iter()
            .filter(|t| *t != &comp.id)
            .cloned()
            .collect();
        for dep_target in downstream_targets {
            self.advance_transient_target(scope_id, &dep_target, now, inner, actions);
        }
        self.maybe_resume_transient_latest_only(scope_id, &comp.id, now, inner, actions);
    }

    fn advance_transient_target(
        &mut self,
        scope_id: TransientScopeId,
        target_node: &NodeId,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        let req_ids: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| r.transient_scope == Some(scope_id) && &r.target == target_node)
            .map(|r| r.id)
            .collect();
        if req_ids.is_empty() {
            return;
        }
        let consumers: Vec<ConsumerRef> =
            req_ids.iter().map(|id| ConsumerRef::Request(*id)).collect();
        let first_opts = self
            .requests
            .get(&req_ids[0])
            .map_or_else(RequestOptions::preview, |r| RequestOptions {
                mode: r.mode,
                force: r.force,
                trigger_manual: r.trigger_manual,
                priority: r.priority,
            });

        match self.step_transient_target(
            scope_id,
            target_node,
            first_opts,
            &consumers,
            now,
            inner,
            actions,
        ) {
            Ok(TransientStepOutcome::Ready(snap) | TransientStepOutcome::Terminal(snap)) => {
                for req_id in req_ids {
                    if let Some(req) = self.requests.remove(&req_id) {
                        actions.push(OutboundAction::resolve_request(
                            req.slot,
                            Ok((*snap).clone()),
                        ));
                    }
                }
            }
            Ok(TransientStepOutcome::InFlight(_) | TransientStepOutcome::WaitingUpstream(_)) => {}
            Err(err) => {
                for req_id in req_ids {
                    if let Some(req) = self.requests.remove(&req_id) {
                        actions.push(OutboundAction::resolve_request(req.slot, Err(err.clone())));
                    }
                }
            }
        }
    }

    fn maybe_resume_transient_latest_only(
        &mut self,
        scope_id: TransientScopeId,
        node: &NodeId,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        let pending = self
            .transient_scopes
            .get(&scope_id)
            .is_some_and(|s| !s.closed && s.latest_only_pending.contains(node));
        if !pending {
            return;
        }
        let still_running = self.attempts.values().any(|a| {
            &a.node_id == node
                && a.kind == AttemptKind::Transient { scope_id }
                && a.lifecycle == AttemptLifecycle::Running
        });
        if still_running {
            return;
        }
        if let Some(scope) = self.transient_scopes.get_mut(&scope_id) {
            scope.latest_only_pending.remove(node);
        }
        let pending_targets: BTreeSet<NodeId> = self
            .requests
            .values()
            .filter(|r| r.transient_scope == Some(scope_id))
            .map(|r| r.target.clone())
            .collect();
        self.advance_transient_target(scope_id, node, now, inner, actions);
        for pending_target in pending_targets {
            if &pending_target != node {
                self.advance_transient_target(scope_id, &pending_target, now, inner, actions);
            }
        }
    }

    fn resolve_transient_requests_on_failure(
        &mut self,
        scope_id: TransientScopeId,
        att: &ActiveAttempt,
        failure: &FailureInfo,
        now: Duration,
        actions: &mut Vec<OutboundAction>,
    ) {
        let matching: Vec<RequestId> = self
            .requests
            .values()
            .filter(|r| {
                r.transient_scope == Some(scope_id)
                    && (r.target == att.node_id || att.dependent_targets.contains(&r.target))
            })
            .map(|r| r.id)
            .collect();
        for req_id in matching {
            if let Some(req) = self.requests.remove(&req_id) {
                let snap = self
                    .transient_status_locked(scope_id, &req.target, req.mode, now)
                    .map(|mut s| {
                        s.work_status = WorkStatus::Failed(failure.clone());
                        s.failure = Some(failure.clone());
                        s
                    });
                actions.push(OutboundAction::resolve_request(req.slot, snap));
            }
        }
    }
}

enum SpecNodeStep {
    Available(Box<WalkAvailable>),
    Scheduled(PrefetchStatus, Option<AttemptId>),
}

fn resolve_input_state_walk(state: &InputState<ValueEnvelope>) -> WalkNode {
    match state {
        InputState::Available(env) => {
            let exact = EquivalenceContract::Exact;
            match exact.equivalence_digest(env) {
                Ok(equiv) => WalkNode::Available(Box::new(WalkAvailable {
                    artifact_id: env.artifact_id(),
                    value: env.clone(),
                    equivalence_digest: equiv,
                    equivalence_contract: exact.descriptor(),
                    reused: false,
                    reuse_source: None,
                    reconsidered: true,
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
        InputState::Unavailable(reason) => WalkNode::Unavailable {
            reason: reason.clone(),
        },
        InputState::Failed(failure) => WalkNode::Failed {
            failure: failure.clone(),
        },
    }
}
