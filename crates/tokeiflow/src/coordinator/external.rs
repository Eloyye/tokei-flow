//! Coordinator side of external work (M7): what is needed, whether a result still applies, and
//! publication of verified results. Nothing here can contact a backend.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, MutexGuard, PoisonError};
use std::time::Duration;

use super::Coordinator;
use super::state::{
    ActiveAttempt, AttemptAuthority, AttemptKind, AttemptLifecycle, CoordinatorInner,
    CoordinatorState, EMPTY_BLOCKED, ExternalState, OutboundAction, WalkAvailable, WalkNode,
};
use crate::catalog::{CatalogSlot, DependencyEvidence, EvidenceOrigin};
use crate::computation::ComputationDefinition;
use crate::decision::{
    AggregateReadiness, ExternalDeliveryDecision, ExternalDeliveryInput, PublicationCheckInput,
    PublicationDecision, ReuseCheckOutcome, evaluate_cache_reuse, evaluate_external_delivery,
    evaluate_publication_authority,
};
use crate::engine::{
    build_reuse_check_input, compute_computation_key, needs_provenance_repair, validate_output,
};
use crate::error::{CoordinatorError, EvalError};
use crate::executor::CancellationToken;
use crate::external::{
    ExclusionReason, ExternalDelivery, ExternalWork, ObligationRecord, ProposalExclusion,
};
use crate::graph::{ComputationNode, GraphNode};
use crate::id::{ComputationKey, NodeId, PortName, Revision, TargetId, WorkspaceId};
use crate::policy::SupersessionPolicy;
use crate::value::ValueEnvelope;

/// External work whose inputs are known now.
pub(crate) struct ExternalCandidate {
    pub(crate) work: ExternalWork,
    pub(crate) dependencies: BTreeMap<PortName, DependencyEvidence>,
}

/// External work that a target needs, and related nodes that cannot be proposed yet.
pub(crate) struct ExternalFrontier {
    pub(crate) target: TargetId,
    pub(crate) revision: Revision,
    pub(crate) candidates: Vec<ExternalCandidate>,
    pub(crate) excluded: Vec<ProposalExclusion>,
}

/// Notifications to run after every lock is released.
#[must_use = "subscribers and requests wait for these actions"]
#[derive(Default)]
pub(crate) struct ExternalActions(Vec<OutboundAction>);

enum Lookup {
    Conflicted,
    Hit(Box<WalkAvailable>),
    Missing,
}

impl Coordinator {
    fn lock_state(&self) -> MutexGuard<'_, CoordinatorState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Describe external work without publishing, executing or notifying anything (A11).
    pub(crate) fn external_frontier(
        &self,
        target: &NodeId,
        force: bool,
    ) -> Result<ExternalFrontier, CoordinatorError> {
        self.lock_state().external_frontier(target, force)
    }

    /// External results the current inputs require but this coordinator does not hold.
    pub(crate) fn external_wanted(&self) -> BTreeSet<(WorkspaceId, ComputationKey)> {
        let now = self.inner.clock.now();
        self.lock_state().external_wanted(now)
    }

    /// Whether the submission's target now requires different work and no other node is known to
    /// need this result. This is false while the target's inputs are not ready, and for a target
    /// this coordinator does not contain.
    pub(crate) fn external_superseded(&self, record: &ObligationRecord) -> bool {
        let now = self.inner.clock.now();
        self.lock_state().external_superseded(record, now)
    }

    /// Verify and retain a provider result, and publish it where it is required now.
    pub(crate) fn accept_external(
        &self,
        record: &ObligationRecord,
        output: &ValueEnvelope,
        actions: &mut ExternalActions,
    ) -> ExternalDelivery {
        let now = self.inner.clock.now();
        self.lock_state()
            .accept_external(record, output, now, &self.inner, &mut actions.0)
    }

    /// Replace the reported submission states used to explain missing results.
    pub(crate) fn sync_external(
        &self,
        states: BTreeMap<(WorkspaceId, ComputationKey), ExternalState>,
        actions: &mut ExternalActions,
    ) {
        let now = self.inner.clock.now();
        self.lock_state()
            .sync_external(states, now, &self.inner, &mut actions.0);
    }

    pub(crate) fn run_external_actions(&self, actions: ExternalActions) {
        self.inner.flush_actions(actions.0);
    }
}

impl CoordinatorState {
    pub(super) fn is_external_node(&self, node: &NodeId) -> bool {
        matches!(
            self.engine.graph().node(node),
            Some(GraphNode::Computation(comp))
                if self
                    .engine
                    .graph()
                    .definition(&comp.computation)
                    .is_some_and(ComputationDefinition::is_external)
        )
    }

    /// External nodes with their definitions, in deterministic order.
    fn external_nodes(
        &self,
    ) -> impl Iterator<Item = (&ComputationNode, &ComputationDefinition)> + '_ {
        let graph = self.engine.graph();
        graph.nodes().filter_map(move |node| match node {
            GraphNode::Computation(comp) => {
                let def = graph.definition(&comp.computation)?;
                def.is_external().then_some((comp, def))
            }
            GraphNode::Input(_) => None,
        })
    }

    /// Resolve a node from memory, durable storage or its current publication.
    fn find_result(
        &self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        key: ComputationKey,
        dependencies: &BTreeMap<PortName, DependencyEvidence>,
    ) -> Lookup {
        let slot = self.engine.lookup(key, def).slot;
        let input = build_reuse_check_input(def, comp, key, dependencies, slot.as_ref(), false);
        match (evaluate_cache_reuse(input), slot) {
            (ReuseCheckOutcome::BlockedByConflict, _) => Lookup::Conflicted,
            (ReuseCheckOutcome::Reuse, Some(CatalogSlot::Validated(entry))) => {
                Lookup::Hit(Box::new(WalkAvailable {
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
                }))
            }
            (_, None) => match self.published_value(comp, def, key) {
                Some(WalkNode::Available(avail)) => Lookup::Hit(avail),
                _ => Lookup::Missing,
            },
            (_, Some(_)) => Lookup::Missing,
        }
    }

    #[allow(clippy::too_many_lines)]
    fn external_frontier(
        &self,
        target: &NodeId,
        force: bool,
    ) -> Result<ExternalFrontier, CoordinatorError> {
        let graph = self.engine.graph();
        let unknown = || {
            CoordinatorError::Eval(EvalError::UnknownNode {
                node: target.clone(),
            })
        };
        let reachable = graph.reachable_subgraph(target).ok_or_else(unknown)?;
        let target_id = graph
            .node(target)
            .map(GraphNode::target_id)
            .ok_or_else(unknown)?;

        let mut walked: BTreeMap<NodeId, WalkNode> = BTreeMap::new();
        let mut candidates: Vec<ExternalCandidate> = Vec::new();
        let mut excluded = Vec::new();
        // Local nodes that are ready to run but have no result yet.
        let mut local_gaps = BTreeMap::new();
        let mut waiting = BTreeSet::new();

        for node_id in &reachable {
            let Some(node) = graph.node(node_id) else {
                continue;
            };
            let comp = match node {
                GraphNode::Input(input) => {
                    walked.insert(node_id.clone(), self.resolve_input_walk(input));
                    continue;
                }
                GraphNode::Computation(comp) => comp,
            };
            let Some(def) = graph.definition(&comp.computation) else {
                continue;
            };
            let ports = self.inspect_comp_ports(comp, def, &walked, None);
            let ready = ports.readiness == AggregateReadiness::Ready;
            let key = compute_computation_key(comp, def, &ports.dependencies);
            let found = if ready {
                self.find_result(comp, def, key, &ports.dependencies)
            } else {
                Lookup::Missing
            };

            let mut exclude = |reason| {
                excluded.push(ProposalExclusion {
                    target: node.target_id(),
                    reason,
                });
            };
            let state = match found {
                Lookup::Conflicted => {
                    exclude(ExclusionReason::Conflicted {
                        computation_key: key,
                    });
                    EMPTY_BLOCKED.clone()
                }
                Lookup::Hit(avail) if !(force && def.is_external() && node_id == target) => {
                    if def.is_external() {
                        exclude(ExclusionReason::VerifiedHit {
                            computation_key: key,
                            artifact_id: avail.artifact_id,
                        });
                    }
                    WalkNode::Available(avail)
                }
                Lookup::Hit(_) | Lookup::Missing => {
                    match def.external_profile() {
                        Some(_) if !ready => {
                            exclude(ExclusionReason::InputsNotReady);
                            waiting.insert(node_id.clone());
                        }
                        Some(profile) => {
                            // Two nodes can require the same work. Submit it once.
                            if let Some(same) = candidates.iter().find(|c| {
                                c.work.computation_key == key
                                    && c.work.target.workspace == comp.workspace
                            }) {
                                exclude(ExclusionReason::SameWork {
                                    target: same.work.target.clone(),
                                });
                            } else {
                                candidates.push(ExternalCandidate {
                                    work: ExternalWork {
                                        target: node.target_id(),
                                        computation: comp.computation.clone(),
                                        version: def.version(),
                                        profile: profile.clone(),
                                        computation_key: key,
                                        scope: comp.scope.clone(),
                                        parameters: comp.parameters.clone(),
                                        inputs: ports.invocation_inputs,
                                        output_schema: def.output_schema().clone(),
                                    },
                                    dependencies: ports.dependencies,
                                });
                            }
                        }
                        None if ready => {
                            local_gaps.insert(node_id.clone(), node.target_id());
                        }
                        None => {}
                    }
                    EMPTY_BLOCKED.clone()
                }
            };
            walked.insert(node_id.clone(), state);
        }

        // Report local work only when external work waits for it.
        for node in &waiting {
            for upstream in graph.reachable_subgraph(node).unwrap_or_default() {
                if let Some(target) = local_gaps.remove(&upstream) {
                    excluded.push(ProposalExclusion {
                        target,
                        reason: ExclusionReason::LocalWorkRequired,
                    });
                }
            }
        }
        Ok(ExternalFrontier {
            target: target_id,
            revision: self.engine.revision(),
            candidates,
            excluded,
        })
    }

    /// Nodes for which the submitted work is still valid, starting with the original target.
    ///
    /// The key covers workspace, algorithm, version, profile, parameters, scope and inputs, so a
    /// matching key is exactly the condition under which the result may be used.
    fn external_matches<'a>(
        &'a self,
        record: &'a ObligationRecord,
    ) -> impl Iterator<Item = (&'a ComputationNode, &'a ComputationDefinition)> + 'a {
        let original = |comp: &ComputationNode| comp.id == record.target.node;
        let first = self.external_nodes().filter(move |(c, _)| original(c));
        let others = self.external_nodes().filter(move |(c, _)| !original(c));
        first.chain(others).filter(|(comp, def)| {
            comp.workspace == record.target.workspace
                && def.kind() == &record.computation
                && compute_computation_key(comp, def, &record.dependencies)
                    == record.computation_key
        })
    }

    fn external_wanted(&self, now: Duration) -> BTreeSet<(WorkspaceId, ComputationKey)> {
        self.external_nodes()
            .filter_map(|(comp, def)| {
                let dependencies = self.current_dependencies(comp, def, now)?;
                let key = compute_computation_key(comp, def, &dependencies);
                matches!(
                    self.find_result(comp, def, key, &dependencies),
                    Lookup::Missing
                )
                .then(|| (comp.workspace.clone(), key))
            })
            .collect()
    }

    fn external_superseded(&self, record: &ObligationRecord, now: Duration) -> bool {
        let key = record.computation_key;
        let graph = self.engine.graph();
        let Some(node) = graph
            .node(&record.target.node)
            .filter(|node| node.target_id() == record.target)
        else {
            return false;
        };
        // While the target's inputs are not ready, it may still turn out to need this result. A
        // changed algorithm, parameter or scope rules that out for any input.
        if let GraphNode::Computation(comp) = node
            && let Some(def) = graph.definition(&comp.computation)
            && compute_computation_key(comp, def, &record.dependencies) == key
            && self.current_desired_key_for_node(comp, def, now).is_none()
        {
            return false;
        }
        !self
            .external_matches(record)
            .any(|(comp, def)| self.current_desired_key_for_node(comp, def, now) == Some(key))
    }

    #[allow(clippy::too_many_lines)]
    fn accept_external(
        &mut self,
        record: &ObligationRecord,
        output: &ValueEnvelope,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) -> ExternalDelivery {
        if self.shutdown {
            return ExternalDelivery::Detached;
        }
        let key = record.computation_key;
        // Prefer a node that requires the result now over the one that first asked for it.
        let desired = self
            .external_matches(record)
            .find(|(comp, def)| self.current_desired_key_for_node(comp, def, now) == Some(key));
        let currently_desired = desired.is_some();
        let Some((comp, def)) = desired
            .or_else(|| self.external_matches(record).next())
            .map(|(comp, def)| (comp.clone(), def.clone()))
        else {
            return ExternalDelivery::Detached;
        };
        let (comp, def) = (&comp, &def);

        let validated = validate_output(&comp.id, def, output);
        let artifact_id = output.artifact_id();
        let artifact_matches = record.artifact == Some(artifact_id);
        let decision = evaluate_external_delivery(ExternalDeliveryInput {
            succeeded: record.phase == crate::decision::ObligationPhase::Succeeded,
            cancel_requested: record.cancel_requested,
            identity_matches: true,
            artifact_matches,
            output_valid: validated.is_ok(),
            currently_desired,
        });
        let equivalence_digest = match (decision, validated) {
            (ExternalDeliveryDecision::Withhold, _) | (_, Err(_)) => {
                return if record.cancel_requested {
                    ExternalDelivery::Cancelled
                } else {
                    ExternalDelivery::Rejected {
                        code: if artifact_matches {
                            "invalid_output"
                        } else {
                            "artifact_changed"
                        }
                        .to_owned(),
                    }
                };
            }
            (_, Ok(digest)) => digest,
        };
        let Some(attempt_id) = self.engine.catalog_mut().allocate_attempt() else {
            return ExternalDelivery::Detached;
        };

        let slot = self.engine.lookup(key, def).slot;
        let needs_repair = needs_provenance_repair(build_reuse_check_input(
            def,
            comp,
            key,
            &record.dependencies,
            slot.as_ref(),
            false,
        ));
        let publish = decision == ExternalDeliveryDecision::Publish;
        let generation = self.target_gen(&comp.id);
        let contract = def.equivalence().descriptor();
        let attempt = ActiveAttempt {
            attempt_id,
            node_id: comp.id.clone(),
            workspace: comp.workspace.clone(),
            pool: self.pool_id_for(&comp.id),
            computation_key: key,
            origin_epoch: self.config.session_epoch,
            origin_generation: generation,
            kind: AttemptKind::Strict { needs_repair },
            is_speculative: false,
            authority: if publish {
                AttemptAuthority::Active
            } else {
                AttemptAuthority::Superseded
            },
            supersession: SupersessionPolicy::CompleteForReuse,
            dependencies: record.dependencies.clone(),
            provisional_info: None,
            cancellation: CancellationToken::new(),
            lifecycle: AttemptLifecycle::Running,
            progress: None,
            progress_message: None,
            consumers: BTreeSet::new(),
            dependent_targets: BTreeSet::new(),
            prior_binding: self.engine.binding(&comp.id).cloned(),
            origin: EvidenceOrigin::ExternalBackend,
            timing: None,
        };

        let outer_defer = std::mem::replace(&mut self.defer_pool_pump, true);
        let conflict =
            self.retain_attempt_output(&attempt, comp, def, output, equivalence_digest, &contract);
        let publication = evaluate_publication_authority(PublicationCheckInput {
            epoch_matches: true,
            generation_matches: true,
            key_matches: publish,
            attempt_matches: publish,
            is_cancelled: false,
            is_provisional: false,
            output_valid: true,
            has_conflict: conflict.is_some(),
        });
        let delivery = if let Some(conflict) = conflict {
            self.fail_requests_on_conflict(&comp.id, &conflict, now, actions);
            ExternalDelivery::Conflicted {
                existing_artifact: conflict.existing_artifact,
                observed_artifact: conflict.observed_artifact,
            }
        } else {
            if publication == PublicationDecision::PublishCurrent {
                self.publish_strict_success(
                    &attempt,
                    comp,
                    generation,
                    output,
                    equivalence_digest,
                    &contract,
                    now,
                    inner,
                    actions,
                );
            }
            // Other nodes can share the key. They pick the retained result up as a normal hit.
            let others: Vec<_> = self
                .external_matches(record)
                .filter(|(other, _)| other.id != comp.id)
                .map(|(other, _)| other.id.clone())
                .collect();
            for other in others {
                self.advance_demand_from(&other, now, inner, actions);
            }
            if publish {
                ExternalDelivery::Published { artifact_id }
            } else {
                ExternalDelivery::RetainedForReuse { artifact_id }
            }
        };
        self.defer_pool_pump = outer_defer;
        if !self.defer_pool_pump {
            self.pump_all_pools(actions);
        }
        delivery
    }

    /// Continue subscriptions and requests at `node` and everything that depends on it.
    fn advance_demand_from(
        &mut self,
        node: &NodeId,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        for dependent in self
            .engine
            .graph()
            .downstream_closure(node)
            .unwrap_or_default()
        {
            self.advance_demanded_target(&dependent, now, inner, actions);
        }
    }

    fn sync_external(
        &mut self,
        states: BTreeMap<(WorkspaceId, ComputationKey), ExternalState>,
        now: Duration,
        inner: &Arc<CoordinatorInner>,
        actions: &mut Vec<OutboundAction>,
    ) {
        let previous = std::mem::replace(&mut self.external, states);
        if self.shutdown || previous == self.external {
            return;
        }
        let mut affected = BTreeSet::new();
        for (comp, def) in self.external_nodes() {
            let Some(key) = self.current_desired_key_for_node(comp, def, now) else {
                continue;
            };
            let id = (comp.workspace.clone(), key);
            if previous.get(&id) != self.external.get(&id) {
                affected.extend(
                    self.engine
                        .graph()
                        .downstream_closure(&comp.id)
                        .unwrap_or_default(),
                );
            }
        }
        for node in affected {
            self.notify_target_state_changed(&node, now, actions);
            self.settle_preview_demand(&node, now, inner, actions);
        }
    }
}
