//! Demand-driven incremental computation engine.
//!
//! [`Engine`] owns a validated [`DependencyGraph`], an authoritative
//! [`InputSnapshot`], an in-memory [`Catalog`], and each node's latest binding.
//! It exposes:
//! - Input mutations (`set_input`, `set_input_state`, `set_input_absent`, `set_input_unavailable`, `set_input_failed`) that update the snapshot without running any computations.
//! - Side-effect-free planning (`plan`, `plan_with`) via `&self`.
//! - Demand-driven synchronous evaluation (`evaluate`, `evaluate_typed`, `evaluate_with`, `evaluate_typed_with`).
//! - Targeted inspection (`inspect_graph`, `inspect_catalog`, `inspect_provenance`, `capture_snapshot`) and cache invalidation (`invalidate_node`, `invalidate_key`, `clear_catalog`).
//! - External restored evidence ingestion (`record_external_evidence`) with exact representation separation and conflict detection (M0-Q2).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use crate::catalog::{
    Catalog, CatalogEntry, CatalogInspection, CatalogSlot, DependencyEvidence, EvidenceOrigin,
};
use crate::clock::{Clock, SystemClock};
use crate::computation::{
    CachePolicy, ComputationDefinition, Invocation, PortKind, ResolvedPortValue,
};
use crate::decision::{
    AggregateReadiness, EdgePropagation, EdgePropagationInput, NodePropagation, PortReadiness,
    PortUpstreamOutcome, ReuseCheckInput, ReuseCheckOutcome, ReuseMissCause,
    aggregate_node_propagation, aggregate_node_readiness, evaluate_cache_reuse,
    evaluate_edge_propagation, evaluate_port_readiness,
};
use crate::error::{ComputationError, EvalError, IdentityError};
use crate::explain::{
    BlockReason, EvalOptions, EvaluationExplanation, EvaluationReport, ExternalStatus, ForceMode,
    InputChange, MissReason, NodeEvaluation, NodeEvaluationStatus, NodePlan, NodePlanStatus, Plan,
    PlanOutcome, PrunedEdge, ReconsiderationReason, ReuseSource, StorageIssue,
};
use crate::graph::{
    ComputationNode, DependencyGraph, GraphInspection, GraphNode, PortBinding, TypedNodeRef,
};
use crate::id::{
    ArtifactId, AttemptId, ComputationKey, ContentDigest, EquivalenceDigest, ExecutionProfile,
    Generation, NodeId, PlanId, PortName, Revision, TargetId, validate_identifier,
};
use crate::input::{FailureInfo, InputSnapshot, InputState, InputStateKind, UnavailabilityReason};
use crate::profile::{AttemptTiming, ProfileReport, Profiler, RunEnd};
use crate::snapshot::{NodeRecord, ProvenanceSnapshot, ResultRecord};
use crate::value::{
    CanonicalEncoder, EquivalenceContract, EquivalenceContractDescriptor, FlowValue,
    KEY_ENCODING_VERSION, ValueEnvelope, domains,
};

/// Last validated binding recorded for a computation node.
#[derive(Clone, Debug)]
pub(crate) struct NodeBinding {
    pub(crate) computation_key: ComputationKey,
    pub(crate) artifact_id: ArtifactId,
    pub(crate) equivalence_digest: EquivalenceDigest,
    pub(crate) equivalence_contract: EquivalenceContractDescriptor,
    pub(crate) dependencies: BTreeMap<PortName, DependencyEvidence>,
}

/// Public provenance view of a node's currently active binding.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TargetProvenance {
    /// Logical target.
    pub target: TargetId,
    /// Semantic computation key.
    pub computation_key: ComputationKey,
    /// Exact artifact identity of the current output.
    pub artifact_id: ArtifactId,
    /// Effective equivalence digest of the current output.
    pub equivalence_digest: EquivalenceDigest,
    /// Output equivalence contract.
    pub equivalence_contract: EquivalenceContractDescriptor,
    /// Recorded input dependencies that justified this binding.
    pub dependencies: BTreeMap<PortName, DependencyEvidence>,
}

/// Internal per-node resolved output propagated along edges during a single pass.
#[derive(Clone, Debug)]
enum ResolvedNode {
    Available {
        value: ValueEnvelope,
        equivalence_digest: EquivalenceDigest,
        equivalence_contract: EquivalenceContractDescriptor,
        reconsidered: bool,
    },
    IntentionallyAbsent,
    Unavailable {
        reason: UnavailabilityReason,
    },
    Failed {
        failure: FailureInfo,
    },
    Blocked,
    Deferred,
}

impl ResolvedNode {
    fn as_port_outcome(&self) -> PortUpstreamOutcome {
        match self {
            Self::Available { .. } => PortUpstreamOutcome::Available,
            Self::IntentionallyAbsent => PortUpstreamOutcome::IntentionallyAbsent,
            Self::Unavailable { .. } | Self::Blocked => PortUpstreamOutcome::Unavailable,
            Self::Failed { .. } => PortUpstreamOutcome::Failed,
            Self::Deferred => PortUpstreamOutcome::Deferred,
        }
    }
}

pub(crate) struct Lookup {
    pub slot: Option<CatalogSlot>,
    pub from_storage: bool,
    issue: Option<StorageIssue>,
}

/// Stateful, single-owner incremental computation engine.
#[derive(Debug)]
pub struct Engine {
    graph: DependencyGraph,
    snapshot: InputSnapshot,
    catalog: Catalog,
    current_bindings: BTreeMap<NodeId, NodeBinding>,
    last_evaluated_inputs: BTreeMap<NodeId, (InputStateKind, Option<ArtifactId>)>,
    next_generation: Generation,
    profiler: Option<Profiler>,
}

impl Engine {
    /// Construct a new [`Engine`] from a validated [`DependencyGraph`] with an empty [`Catalog`].
    pub fn new(graph: DependencyGraph) -> Self {
        Self::with_catalog(graph, Catalog::new())
    }

    /// Start with an empty memory tier and an attached durable result cache.
    #[cfg(feature = "storage")]
    pub fn with_storage(graph: DependencyGraph, storage: crate::Storage) -> Self {
        Self::with_catalog(graph, Catalog::with_storage(storage))
    }

    /// Set the resident result budget in canonical bytes.
    pub fn set_memory_budget(&mut self, bytes: u64) {
        self.catalog.set_byte_budget(bytes);
    }

    /// Protect or release a resident result and its dependency closure.
    pub fn set_memory_pinned(&mut self, key: ComputationKey, pinned: bool) -> bool {
        self.catalog.set_pinned(key, pinned)
    }

    /// Construct an [`Engine`] from a validated [`DependencyGraph`] and an existing [`Catalog`].
    ///
    /// Preserves validated historical entries and quarantined conflicts across graph rebuilds
    /// (for example, when play segments are added, split, or merged into a new validated graph).
    /// Every carried-over catalog entry is still verified against the new graph's computation
    /// key, workspace, kind, semantic version, output schema, equivalence contract, and
    /// dependency provenance before reuse; quarantined conflicts remain blocked. New execution
    /// attempts continue monotonically above any [`AttemptId`] already present in `catalog`.
    pub fn with_catalog(graph: DependencyGraph, catalog: Catalog) -> Self {
        let mut initial_values = BTreeMap::new();
        for input in graph.input_nodes() {
            initial_values.insert(input.id.clone(), input.initial_state.clone());
        }
        Self {
            graph,
            snapshot: InputSnapshot::new(initial_values),
            catalog,
            current_bindings: BTreeMap::new(),
            last_evaluated_inputs: BTreeMap::new(),
            next_generation: Generation(0),
            profiler: None,
        }
    }

    /// Borrow the immutable [`DependencyGraph`].
    pub fn graph(&self) -> &DependencyGraph {
        &self.graph
    }

    /// Borrow the underlying in-memory [`Catalog`] (read-only).
    ///
    /// Clone this catalog if you wish to seed another [`Engine`] via [`Engine::with_catalog`]
    /// while retaining the current engine, or call [`Engine::into_catalog`] for a zero-copy
    /// transfer.
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Consume this [`Engine`] and return its in-memory [`Catalog`] for transfer into a new
    /// engine via [`Engine::with_catalog`].
    pub fn into_catalog(self) -> Catalog {
        self.catalog
    }

    pub(crate) fn catalog_mut(&mut self) -> &mut Catalog {
        &mut self.catalog
    }

    pub(crate) fn binding(&self, node: &NodeId) -> Option<&NodeBinding> {
        self.current_bindings.get(node)
    }

    pub(crate) fn set_binding(&mut self, node: NodeId, binding: NodeBinding) {
        self.current_bindings.insert(node, binding);
    }

    pub(crate) fn remove_binding(&mut self, node: &NodeId) {
        self.current_bindings.remove(node);
    }

    /// Borrow the current authoritative [`InputSnapshot`].
    pub fn snapshot(&self) -> &InputSnapshot {
        &self.snapshot
    }

    /// Current monotonic input snapshot [`Revision`].
    pub const fn revision(&self) -> Revision {
        self.snapshot.revision()
    }

    /// Current monotonic in-memory catalog version.
    pub const fn catalog_version(&self) -> u64 {
        self.catalog.version()
    }

    /// Structured inspection snapshot of the underlying dependency graph.
    pub fn inspect_graph(&self) -> GraphInspection {
        self.graph.inspect()
    }

    /// Structured inspection snapshot of the in-memory catalog.
    pub fn inspect_catalog(&self) -> CatalogInspection {
        self.catalog.inspect()
    }

    /// Inspect the current validated provenance binding of a computation node, if any.
    ///
    /// Checks the reachable bindings on demand. A prior result may still be useful for
    /// change pruning even when edits or disputed evidence make it ineligible here.
    pub fn inspect_provenance(&self, node: impl Into<NodeId>) -> Option<TargetProvenance> {
        let node_id = node.into();
        let graph_node = self.graph.node(&node_id)?;
        let binding = self.current_bindings.get(&node_id)?;
        for id in self.graph.reachable_subgraph(&node_id)? {
            if let GraphNode::Computation(comp) = self.graph.node(&id)? {
                self.check_current_binding(comp)?;
            }
        }
        Some(TargetProvenance {
            target: graph_node.target_id(),
            computation_key: binding.computation_key,
            artifact_id: binding.artifact_id,
            equivalence_digest: binding.equivalence_digest,
            equivalence_contract: binding.equivalence_contract.clone(),
            dependencies: binding.dependencies.clone(),
        })
    }

    /// Record the identity of every input, parameter and current result under `name`.
    ///
    /// Starts no work and copies no values. A result is recorded as current exactly when
    /// [`Engine::inspect_provenance`] would return it.
    pub fn capture_snapshot(
        &self,
        name: impl Into<String>,
    ) -> Result<ProvenanceSnapshot, IdentityError> {
        let name = name.into();
        validate_identifier("snapshot", &name)?;
        let mut nodes = BTreeMap::new();
        for id in self.graph.topological_order() {
            let record = match self.graph.node(id) {
                Some(GraphNode::Input(_)) => {
                    let state = self.snapshot.get(id);
                    NodeRecord::Input {
                        state: state.map_or(InputStateKind::Unavailable, InputState::kind),
                        artifact_id: match state {
                            Some(InputState::Available(value)) => Some(value.artifact_id()),
                            _ => None,
                        },
                    }
                }
                Some(GraphNode::Computation(comp)) => NodeRecord::Computation {
                    parameters: comp
                        .parameters
                        .iter()
                        .map(|(key, value)| (key.to_owned(), value.artifact_id()))
                        .collect(),
                    result: self.result_record(comp, &nodes),
                },
                None => continue,
            };
            nodes.insert(id.clone(), record);
        }
        Ok(ProvenanceSnapshot {
            name,
            graph: self.graph.inspect(),
            nodes,
        })
    }

    // Upstream nodes are already in `earlier`, so one pass covers every dependency closure.
    fn result_record(
        &self,
        comp: &ComputationNode,
        earlier: &BTreeMap<NodeId, NodeRecord>,
    ) -> ResultRecord {
        let Some(binding) = self.current_bindings.get(&comp.id) else {
            return ResultRecord::Missing;
        };
        let upstream_current = comp.bindings.values().all(|source| match source {
            PortBinding::IntentionallyAbsent => true,
            PortBinding::Node(id) => !matches!(
                earlier.get(id),
                Some(NodeRecord::Computation {
                    result: ResultRecord::Stale | ResultRecord::Missing,
                    ..
                })
            ),
        });
        if upstream_current && self.check_current_binding(comp).is_some() {
            ResultRecord::Current {
                computation_key: binding.computation_key,
                artifact_id: binding.artifact_id,
                equivalence_digest: binding.equivalence_digest,
            }
        } else {
            ResultRecord::Stale
        }
    }

    /// Start counting and timing computations, discarding any earlier counts.
    pub fn start_profiling(&mut self) {
        self.start_profiling_with_clock(Arc::new(SystemClock::new()));
    }

    /// Start profiling against a caller-supplied [`Clock`].
    pub fn start_profiling_with_clock(&mut self, clock: Arc<dyn Clock>) {
        self.profiler = Some(Profiler::new(clock));
    }

    /// Activity since profiling started, or `None` when profiling is off.
    pub fn profile(&self) -> Option<ProfileReport> {
        self.profiler.as_ref().map(Profiler::report)
    }

    /// Stop profiling and return the final report, or `None` when profiling was off.
    pub fn stop_profiling(&mut self) -> Option<ProfileReport> {
        self.profiler.take().map(|profiler| profiler.report())
    }

    pub(crate) fn profiler_mut(&mut self) -> Option<&mut Profiler> {
        self.profiler.as_mut()
    }

    pub(crate) fn profile_now(&self) -> Option<Duration> {
        self.profiler.as_ref().map(Profiler::now)
    }

    pub(crate) fn admit_timing(&self) -> Option<AttemptTiming> {
        self.profile_now().map(AttemptTiming::admitted)
    }

    // Check direct edges only. The caller visits every reachable computation once,
    // including upstream nodes shared by multiple branches of a diamond.
    fn check_current_binding(&self, comp: &ComputationNode) -> Option<()> {
        let binding = self.current_bindings.get(&comp.id)?;
        let policy = self.graph.definition(&comp.computation)?.cache_policy();
        match self.cached_slot(binding.computation_key, policy) {
            Some(CatalogSlot::Conflicted(_)) => return None,
            Some(CatalogSlot::Validated(entry))
                if entry.value.artifact_id() != binding.artifact_id =>
            {
                return None;
            }
            None if policy == CachePolicy::InMemory && self.catalog.byte_budget().is_none() => {
                return None;
            }
            _ => {}
        }
        for (port, source) in &comp.bindings {
            let actual = match source {
                PortBinding::IntentionallyAbsent => None,
                PortBinding::Node(id) => match self.snapshot.get(id) {
                    Some(InputState::Available(value)) => Some(value.artifact_id()),
                    Some(InputState::IntentionallyAbsent) => None,
                    Some(InputState::Unavailable(_) | InputState::Failed(_)) => return None,
                    None => Some(self.current_bindings.get(id)?.artifact_id),
                },
            };
            if binding.dependencies.get(port)?.artifact_id() != actual {
                return None;
            }
        }
        Some(())
    }

    /// Update an authoritative typed input to [`InputState::Available`] without
    /// executing any downstream computations.
    pub fn set_input<T: FlowValue>(
        &mut self,
        node: impl Into<NodeId>,
        value: T,
    ) -> Result<Revision, EvalError> {
        let env = ValueEnvelope::new(value)?;
        self.set_input_state(node, InputState::Available(env))
    }

    /// Update an authoritative input via a compile-time [`TypedNodeRef<T>`].
    pub fn set_typed_input<T: FlowValue>(
        &mut self,
        node: &TypedNodeRef<T>,
        value: T,
    ) -> Result<Revision, EvalError> {
        self.set_input(node.id().clone(), value)
    }

    /// Mark an authoritative input as [`InputState::IntentionallyAbsent`].
    pub fn set_input_absent(&mut self, node: impl Into<NodeId>) -> Result<Revision, EvalError> {
        self.set_input_state(node, InputState::IntentionallyAbsent)
    }

    /// Mark an authoritative input as [`InputState::Unavailable`] with a structured reason.
    pub fn set_input_unavailable(
        &mut self,
        node: impl Into<NodeId>,
        reason: UnavailabilityReason,
    ) -> Result<Revision, EvalError> {
        self.set_input_state(node, InputState::Unavailable(reason))
    }

    /// Mark an authoritative input as [`InputState::Failed`].
    pub fn set_input_failed(
        &mut self,
        node: impl Into<NodeId>,
        failure: FailureInfo,
    ) -> Result<Revision, EvalError> {
        self.set_input_state(node, InputState::Failed(failure))
    }

    /// Update an authoritative input to any [`InputState<ValueEnvelope>`], validating
    /// schema compatibility when [`InputState::Available`].
    pub fn set_input_state(
        &mut self,
        node: impl Into<NodeId>,
        state: InputState<ValueEnvelope>,
    ) -> Result<Revision, EvalError> {
        let node_id = node.into();
        let Some(graph_node) = self.graph.node(&node_id) else {
            return Err(EvalError::UnknownNode { node: node_id });
        };
        let GraphNode::Input(input_node) = graph_node else {
            return Err(EvalError::NotAnInputNode { node: node_id });
        };
        if let InputState::Available(ref env) = state
            && env.schema() != &input_node.schema
        {
            return Err(EvalError::InputSchemaMismatch {
                node: node_id,
                expected: Box::new(input_node.schema.clone()),
                actual: Box::new(env.schema().clone()),
            });
        }
        Ok(self.snapshot.update(node_id, state))
    }

    /// Targeted invalidation of cached entries and active binding for `node`.
    ///
    /// Authoritative inputs are never deleted or modified.
    pub fn invalidate_node(&mut self, node: impl Into<NodeId>) -> Result<usize, EvalError> {
        let node_id = node.into();
        let Some(node) = self.graph.node(&node_id) else {
            return Err(EvalError::UnknownNode { node: node_id });
        };
        let removed = std::collections::BTreeSet::new();
        #[cfg(feature = "storage")]
        let removed = if let Some(store) = &self.catalog.storage {
            store
                .invalidate_node(node.workspace(), &node_id)
                .map_err(|_| EvalError::StorageInvalidation)?
        } else {
            removed
        };
        self.current_bindings.remove(node.id());
        Ok(self.catalog.discard_node(&node_id, removed))
    }

    /// Discard a key in both tiers. Returns false if absent or if the durable
    /// commit failed, in which case the store records a diagnostic.
    pub fn invalidate_key(&mut self, key: &ComputationKey) -> bool {
        #[cfg(feature = "storage")]
        let durable = if let Some(store) = &self.catalog.storage {
            let Ok(removed) = store.invalidate(*key) else {
                return false;
            };
            removed
        } else {
            false
        };
        #[cfg(not(feature = "storage"))]
        let durable = false;
        self.current_bindings
            .retain(|_, binding| &binding.computation_key != key);
        self.catalog.invalidate_key(key) || durable
    }

    /// Clear all in-memory cached entries and bindings (authoritative inputs are preserved).
    pub fn clear_catalog(&mut self) {
        self.current_bindings.clear();
        self.catalog.clear();
    }

    /// Record externally supplied or restored evidence (for example, a payload decoded
    /// from disk) for a specific node and [`ComputationKey`].
    ///
    /// Enforces M0-Q2 numerical representation safety:
    /// - Validates output schema and canonical encoding.
    /// - Preserves the restored value's exact [`ArtifactId`] separately from any other
    ///   numerical representation.
    /// - If the catalog already contains a validated entry for `computation_key` with a
    ///   DIFFERENT exact [`ContentDigest`], quarantines the key as conflicted and returns
    ///   [`EvalError::ConflictingEvidence`] without silently overwriting the earlier entry.
    pub fn record_external_evidence(
        &mut self,
        node: impl Into<NodeId>,
        computation_key: ComputationKey,
        value: ValueEnvelope,
        dependencies: BTreeMap<PortName, DependencyEvidence>,
    ) -> Result<ArtifactId, EvalError> {
        let node_id = node.into();
        let Some(graph_node) = self.graph.node(&node_id) else {
            return Err(EvalError::UnknownNode { node: node_id });
        };
        let GraphNode::Computation(comp) = graph_node else {
            return Err(EvalError::UnknownNode { node: node_id });
        };
        let def =
            self.graph
                .definition(&comp.computation)
                .ok_or_else(|| EvalError::UnknownNode {
                    node: comp.id.clone(),
                })?;

        let equivalence_digest = validate_output(&node_id, def, &value)?;
        let artifact_id = value.artifact_id();
        let entry = CatalogEntry {
            computation_key,
            workspace: comp.workspace.clone(),
            computation_kind: comp.computation.clone(),
            computation_version: def.version(),
            origin_target: graph_node.target_id(),
            attempt_id: AttemptId(0),
            value,
            equivalence_contract: def.equivalence().descriptor(),
            equivalence_digest,
            dependencies,
            origin: EvidenceOrigin::RestoredExternal,
        };

        self.catalog
            .retain_result(entry, false, def.cache_policy())
            .map_err(|conflict| EvalError::ConflictingEvidence {
                node: node_id,
                computation_key: conflict.computation_key,
                existing_artifact: conflict.existing_artifact,
                observed_artifact: conflict.observed_artifact,
            })?;

        Ok(artifact_id)
    }

    /// Build a completely side-effect-free evaluation [`Plan`] for `target` using
    /// default incremental options.
    ///
    /// Takes `&self`: invokes ZERO registered computation functions and mutates ZERO state.
    pub fn plan(&self, target: impl Into<NodeId>) -> Result<Plan, EvalError> {
        self.plan_with(target, EvalOptions::incremental())
    }

    /// Build a completely side-effect-free evaluation [`Plan`] for `target` with explicit
    /// [`EvalOptions`].
    pub fn plan_with(
        &self,
        target: impl Into<NodeId>,
        options: EvalOptions,
    ) -> Result<Plan, EvalError> {
        let target_id_node = target.into();
        let Some(reachable_order) = self.graph.reachable_subgraph(&target_id_node) else {
            return Err(EvalError::UnknownNode {
                node: target_id_node,
            });
        };
        let Some(requested_target) = self.graph.node(&target_id_node).map(GraphNode::target_id)
        else {
            return Err(EvalError::UnknownNode {
                node: target_id_node,
            });
        };

        let mut resolved: BTreeMap<NodeId, ResolvedNode> = BTreeMap::new();
        let mut node_plans: BTreeMap<NodeId, NodePlan> = BTreeMap::new();
        let mut proposal = plan_encoder(
            &requested_target,
            options,
            self.revision(),
            self.catalog_version(),
        );
        proposal.write_seq_header(reachable_order.len());

        for node_id in &reachable_order {
            let graph_node = self
                .graph
                .node(node_id)
                .ok_or_else(|| EvalError::UnknownNode {
                    node: node_id.clone(),
                })?;

            proposal.write_str(node_id.as_str());
            proposal.write_str(graph_node.selection().as_str());
            match graph_node {
                GraphNode::Input(inp) => {
                    let state = self
                        .snapshot
                        .get(&inp.id)
                        .cloned()
                        .unwrap_or(InputState::Unavailable(UnavailabilityReason::NotProvided));
                    proposal.write_tag(0x10);
                    inp.schema.encode_into(&mut proposal);
                    encode_plan_input(&mut proposal, &state);
                    let changed_since_last_eval =
                        self.input_changed_since_last_eval(&inp.id, &state);
                    let (artifact_id, res_node) =
                        resolve_input_state(&state, changed_since_last_eval)?;
                    node_plans.insert(
                        inp.id.clone(),
                        NodePlan {
                            node: inp.id.clone(),
                            target: graph_node.target_id(),
                            status: NodePlanStatus::Input {
                                state: state.kind(),
                                artifact_id,
                                changed_since_last_eval,
                            },
                        },
                    );
                    resolved.insert(inp.id.clone(), res_node);
                }
                GraphNode::Computation(comp) => {
                    let def = self.graph.definition(&comp.computation).ok_or_else(|| {
                        EvalError::UnknownNode {
                            node: comp.id.clone(),
                        }
                    })?;
                    let force_this =
                        should_force_node(options.force, def, &comp.id, &target_id_node);
                    let (plan_status, res_node) =
                        self.plan_computation_node(comp, def, &resolved, force_this);
                    encode_plan_step(&mut proposal, comp, def, &plan_status);
                    node_plans.insert(
                        comp.id.clone(),
                        NodePlan {
                            node: comp.id.clone(),
                            target: graph_node.target_id(),
                            status: plan_status,
                        },
                    );
                    resolved.insert(comp.id.clone(), res_node);
                }
            }
        }

        let outcome = classify_plan_outcome(&node_plans[&target_id_node].status, &node_plans);
        let plan_id = PlanId::from_digest(proposal.finish());

        Ok(Plan {
            plan_id,
            requested_target,
            snapshot_revision: self.snapshot.revision(),
            catalog_version: self.catalog.version(),
            options,
            reachable_order,
            nodes: node_plans,
            outcome,
        })
    }

    /// Evaluate `target` synchronously using default incremental options.
    pub fn evaluate(&mut self, target: impl Into<NodeId>) -> Result<EvaluationReport, EvalError> {
        self.evaluate_with(target, EvalOptions::incremental())
    }

    /// Evaluate a typed node handle synchronously and downcast the result to `T`.
    pub fn evaluate_typed<T: FlowValue>(
        &mut self,
        target: &TypedNodeRef<T>,
    ) -> Result<EvaluationReport<T>, EvalError> {
        self.evaluate_typed_with(target.id().clone(), EvalOptions::incremental())
    }

    /// Evaluate `target` synchronously and downcast the result to `T`.
    pub fn evaluate_as<T: FlowValue>(
        &mut self,
        target: impl Into<NodeId>,
    ) -> Result<EvaluationReport<T>, EvalError> {
        self.evaluate_typed_with(target, EvalOptions::incremental())
    }

    /// Evaluate `target` synchronously with explicit [`EvalOptions`] and downcast to `T`.
    pub fn evaluate_typed_with<T: FlowValue>(
        &mut self,
        target: impl Into<NodeId>,
        options: EvalOptions,
    ) -> Result<EvaluationReport<T>, EvalError> {
        let node_id = target.into();
        let report = self.evaluate_with(node_id.clone(), options)?;
        let typed =
            report
                .value
                .downcast_ref::<T>()
                .cloned()
                .ok_or_else(|| EvalError::TypeMismatch {
                    node: node_id,
                    expected_type: std::any::type_name::<T>().to_owned(),
                    expected_schema: Box::new(T::schema()),
                    actual_schema: Box::new(report.value.schema().clone()),
                })?;
        Ok(EvaluationReport {
            value: typed,
            artifact_id: report.artifact_id,
            equivalence_digest: report.equivalence_digest,
            computation_key: report.computation_key,
            explanation: report.explanation,
        })
    }

    /// Evaluate `target` synchronously with explicit [`EvalOptions`], returning the
    /// output [`ValueEnvelope`] and complete [`EvaluationExplanation`].
    pub fn evaluate_with(
        &mut self,
        target: impl Into<NodeId>,
        options: EvalOptions,
    ) -> Result<EvaluationReport, EvalError> {
        let target_node_id = target.into();
        let Some(reachable_order) = self.graph.reachable_subgraph(&target_node_id) else {
            return Err(EvalError::UnknownNode {
                node: target_node_id,
            });
        };
        let Some(requested_target) = self.graph.node(&target_node_id).map(GraphNode::target_id)
        else {
            return Err(EvalError::UnknownNode {
                node: target_node_id,
            });
        };

        self.next_generation = self.next_generation.next();
        let generation = self.next_generation;
        let snapshot_revision = self.snapshot.revision();

        let mut resolved: BTreeMap<NodeId, ResolvedNode> = BTreeMap::new();
        let mut node_evals: BTreeMap<NodeId, NodeEvaluation> = BTreeMap::new();
        let mut executed_count = 0usize;
        let mut reused_count = 0usize;
        let mut pruned_edge_count = 0usize;

        for node_id in &reachable_order {
            let graph_node =
                self.graph
                    .node(node_id)
                    .cloned()
                    .ok_or_else(|| EvalError::UnknownNode {
                        node: node_id.clone(),
                    })?;

            let (eval_status, res_node) = match graph_node {
                GraphNode::Input(ref inp) => self.evaluate_input_node(inp)?,
                GraphNode::Computation(ref comp) => {
                    let def = self
                        .graph
                        .definition(&comp.computation)
                        .cloned()
                        .ok_or_else(|| EvalError::UnknownNode {
                            node: comp.id.clone(),
                        })?;
                    let force_this =
                        should_force_node(options.force, &def, &comp.id, &target_node_id);
                    let outcome = self.evaluate_computation_node(
                        comp,
                        &graph_node.target_id(),
                        &def,
                        &resolved,
                        force_this,
                    )?;
                    match &outcome.0 {
                        NodeEvaluationStatus::Executed { pruned_edges, .. } => {
                            executed_count += 1;
                            pruned_edge_count += pruned_edges.len();
                        }
                        NodeEvaluationStatus::Reused { pruned_edges, .. } => {
                            reused_count += 1;
                            pruned_edge_count += pruned_edges.len();
                        }
                        _ => {}
                    }
                    outcome
                }
            };

            node_evals.insert(
                node_id.clone(),
                NodeEvaluation {
                    node: node_id.clone(),
                    target: graph_node.target_id(),
                    status: eval_status,
                },
            );
            resolved.insert(node_id.clone(), res_node);
        }

        let explanation = EvaluationExplanation {
            requested_target,
            snapshot_revision,
            generation,
            reachable_order,
            nodes: node_evals,
            executed_count,
            reused_count,
            pruned_edge_count,
        };

        build_target_report(target_node_id, explanation, &resolved)
    }

    fn evaluate_input_node(
        &mut self,
        inp: &crate::graph::InputNode,
    ) -> Result<(NodeEvaluationStatus, ResolvedNode), EvalError> {
        let state = self
            .snapshot
            .get(&inp.id)
            .cloned()
            .unwrap_or(InputState::Unavailable(UnavailabilityReason::NotProvided));
        let changed_since_last_eval = self.input_changed_since_last_eval(&inp.id, &state);
        let (artifact_id, res_node) = resolve_input_state(&state, changed_since_last_eval)?;
        self.last_evaluated_inputs
            .insert(inp.id.clone(), (state.kind(), artifact_id));
        Ok((
            NodeEvaluationStatus::Input {
                state: state.kind(),
                artifact_id,
                changed_since_last_eval,
            },
            res_node,
        ))
    }

    fn input_changed_since_last_eval(
        &self,
        node: &NodeId,
        current: &InputState<ValueEnvelope>,
    ) -> bool {
        let cur_kind = current.kind();
        let cur_artifact = match current {
            InputState::Available(env) => Some(env.artifact_id()),
            _ => None,
        };
        match self.last_evaluated_inputs.get(node) {
            None => true,
            Some((prev_kind, prev_art)) => *prev_kind != cur_kind || *prev_art != cur_artifact,
        }
    }

    // Planning and read-only inspection consult only local evidence and
    // in-process conflict markers. Never contact a storage adapter here.
    pub(crate) fn cached_slot(
        &self,
        key: ComputationKey,
        policy: CachePolicy,
    ) -> Option<CatalogSlot> {
        #[cfg(feature = "storage")]
        if policy.persistent()
            && let Some(store) = &self.catalog.storage
            && let Some(conflict) = store.conflict(key)
        {
            return Some(CatalogSlot::Conflicted(conflict));
        }
        match self.catalog.get(&key) {
            Some(CatalogSlot::Validated(_)) if policy == CachePolicy::Persistent => None,
            slot => slot.cloned(),
        }
    }

    pub(crate) fn lookup(&self, key: ComputationKey, def: &ComputationDefinition) -> Lookup {
        let policy = def.cache_policy();
        let slot = self.cached_slot(key, policy);
        if slot.is_some() || !policy.persistent() {
            return Lookup {
                slot,
                from_storage: false,
                issue: None,
            };
        }
        #[cfg(feature = "storage")]
        if let Some(store) = &self.catalog.storage {
            let result = store.lookup(key).and_then(|slot| {
                if let Some(CatalogSlot::Validated(entry)) = &slot
                    && validate_output(&entry.origin_target.node, def, &entry.value).ok()
                        != Some(entry.equivalence_digest)
                {
                    store.report(key, StorageIssue::Corrupt);
                    return Err(StorageIssue::Corrupt);
                }
                Ok(slot)
            });
            return match result {
                Ok(slot) => Lookup {
                    slot,
                    from_storage: true,
                    issue: None,
                },
                Err(issue) => Lookup {
                    slot: None,
                    from_storage: false,
                    issue: Some(issue),
                },
            };
        }
        Lookup {
            slot: None,
            from_storage: false,
            issue: Some(StorageIssue::NotConfigured),
        }
    }

    fn plan_computation_node(
        &self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        resolved: &BTreeMap<NodeId, ResolvedNode>,
        force_this: bool,
    ) -> (NodePlanStatus, ResolvedNode) {
        let prior = self.current_bindings.get(&comp.id);
        let inspection = inspect_ports(comp, def, resolved, prior);

        match inspection.readiness {
            AggregateReadiness::Blocked => (
                NodePlanStatus::Blocked {
                    reasons: inspection.block_reasons,
                },
                ResolvedNode::Blocked,
            ),
            AggregateReadiness::Deferred => (
                NodePlanStatus::Deferred {
                    waiting_on: inspection.deferred_upstreams,
                    known_changed_inputs: inspection.changed_inputs,
                },
                ResolvedNode::Deferred,
            ),
            AggregateReadiness::Ready => {
                let key = compute_computation_key(comp, def, &inspection.dependencies);
                let cached = self.cached_slot(key, def.cache_policy());
                let slot = cached.as_ref();
                let reuse_input = build_reuse_check_input(
                    def,
                    comp,
                    key,
                    &inspection.dependencies,
                    slot,
                    force_this,
                );

                match evaluate_cache_reuse(reuse_input) {
                    ReuseCheckOutcome::BlockedByConflict => (
                        NodePlanStatus::Blocked {
                            reasons: conflict_block_reasons(slot, key),
                        },
                        ResolvedNode::Blocked,
                    ),
                    ReuseCheckOutcome::Reuse => {
                        let Some(CatalogSlot::Validated(entry)) = slot else {
                            unreachable!("ReuseCheckOutcome::Reuse requires validated slot");
                        };
                        let source = determine_reuse_source(prior, entry, comp);
                        let res_node = ResolvedNode::Available {
                            value: entry.value.clone(),
                            equivalence_digest: entry.equivalence_digest,
                            equivalence_contract: entry.equivalence_contract.clone(),
                            reconsidered: false,
                        };
                        (
                            NodePlanStatus::Reuse {
                                computation_key: key,
                                artifact_id: entry.value.artifact_id(),
                                source,
                                changed_inputs: inspection.changed_inputs,
                            },
                            res_node,
                        )
                    }
                    ReuseCheckOutcome::Miss(miss_cause) => {
                        let miss_reason = if def.cache_policy().persistent()
                            && miss_cause == ReuseMissCause::NotInCatalog
                        {
                            MissReason::Storage(StorageIssue::Unchecked)
                        } else {
                            map_miss_reason(miss_cause, prior.is_none())
                        };
                        let reconsideration = classify_reconsideration(
                            prior.is_none(),
                            force_this,
                            def.cache_policy(),
                            inspection.propagation,
                            !inspection.changed_inputs.is_empty(),
                        );
                        let status = match def.external_profile() {
                            Some(profile) => NodePlanStatus::RequiresExternal {
                                computation_key: key,
                                profile: profile.clone(),
                                miss_reason,
                                reconsideration,
                                changed_inputs: inspection.changed_inputs,
                            },
                            None => NodePlanStatus::Execute {
                                computation_key: key,
                                miss_reason,
                                reconsideration,
                                changed_inputs: inspection.changed_inputs,
                            },
                        };
                        (status, ResolvedNode::Deferred)
                    }
                }
            }
        }
    }

    fn evaluate_computation_node(
        &mut self,
        comp: &ComputationNode,
        target_id: &TargetId,
        def: &ComputationDefinition,
        resolved: &BTreeMap<NodeId, ResolvedNode>,
        force_this: bool,
    ) -> Result<(NodeEvaluationStatus, ResolvedNode), EvalError> {
        let prior = self.current_bindings.get(&comp.id).cloned();
        let inspection = inspect_ports(comp, def, resolved, prior.as_ref());

        match inspection.readiness {
            AggregateReadiness::Blocked | AggregateReadiness::Deferred => Ok((
                NodeEvaluationStatus::Blocked {
                    reasons: inspection.block_reasons,
                },
                ResolvedNode::Blocked,
            )),
            AggregateReadiness::Ready => {
                let key = compute_computation_key(comp, def, &inspection.dependencies);
                let lookup = self.lookup(key, def);
                let slot = lookup.slot.as_ref();
                let reuse_input = build_reuse_check_input(
                    def,
                    comp,
                    key,
                    &inspection.dependencies,
                    slot,
                    force_this,
                );

                match evaluate_cache_reuse(reuse_input) {
                    ReuseCheckOutcome::BlockedByConflict => Ok((
                        NodeEvaluationStatus::Blocked {
                            reasons: conflict_block_reasons(slot, key),
                        },
                        ResolvedNode::Blocked,
                    )),
                    ReuseCheckOutcome::Reuse => {
                        let Some(CatalogSlot::Validated(entry)) = lookup.slot else {
                            unreachable!("ReuseCheckOutcome::Reuse requires validated slot");
                        };
                        self.catalog.reused(&entry, def.cache_policy());
                        Ok(self.apply_reused_entry(
                            comp,
                            def,
                            key,
                            *entry,
                            lookup.from_storage,
                            prior.as_ref(),
                            inspection,
                            force_this,
                        ))
                    }
                    ReuseCheckOutcome::Miss(miss_cause) => match def.external_profile() {
                        Some(profile) => Ok((
                            NodeEvaluationStatus::Blocked {
                                reasons: vec![external_result_required(
                                    key,
                                    profile,
                                    ExternalStatus::default(),
                                )],
                            },
                            ResolvedNode::Blocked,
                        )),
                        None => self.execute_computation_node(
                            comp,
                            target_id,
                            def,
                            key,
                            if force_this {
                                MissReason::ForcedRecomputation
                            } else {
                                lookup.issue.map_or_else(
                                    || map_miss_reason(miss_cause, prior.is_none()),
                                    MissReason::Storage,
                                )
                            },
                            prior.as_ref(),
                            inspection,
                            reuse_input,
                        ),
                    },
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_reused_entry(
        &mut self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        key: ComputationKey,
        entry: CatalogEntry,
        from_storage: bool,
        prior: Option<&NodeBinding>,
        inspection: PortInspection,
        force_this: bool,
    ) -> (NodeEvaluationStatus, ResolvedNode) {
        let source = if from_storage {
            ReuseSource::Persistent
        } else {
            determine_reuse_source(prior, &entry, comp)
        };
        let reconsideration = classify_reconsideration(
            prior.is_none(),
            force_this,
            def.cache_policy(),
            inspection.propagation,
            !inspection.changed_inputs.is_empty(),
        );
        let output_changed = prior.is_none_or(|prev| {
            prev.equivalence_digest != entry.equivalence_digest
                || prev.equivalence_contract != entry.equivalence_contract
        });
        if reconsideration != ReconsiderationReason::Unchanged
            && let Some(profiler) = &mut self.profiler
        {
            profiler.record_reuse(comp);
        }

        self.current_bindings.insert(
            comp.id.clone(),
            NodeBinding {
                computation_key: key,
                artifact_id: entry.value.artifact_id(),
                equivalence_digest: entry.equivalence_digest,
                equivalence_contract: entry.equivalence_contract.clone(),
                dependencies: inspection.dependencies,
            },
        );

        let res_node = ResolvedNode::Available {
            value: entry.value.clone(),
            equivalence_digest: entry.equivalence_digest,
            equivalence_contract: entry.equivalence_contract,
            reconsidered: output_changed,
        };

        (
            NodeEvaluationStatus::Reused {
                computation_key: key,
                artifact_id: entry.value.artifact_id(),
                equivalence_digest: entry.equivalence_digest,
                source,
                reconsideration,
                changed_inputs: inspection.changed_inputs,
                pruned_edges: inspection.pruned_edges,
            },
            res_node,
        )
    }

    fn invoke_profiled(
        &mut self,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        invocation: &Invocation<'_>,
    ) -> Result<ValueEnvelope, ComputationError> {
        let timing = self.admit_timing();
        let output = def.invoke(invocation);
        if let (Some(timing), Some(profiler)) = (timing, &mut self.profiler) {
            let end = match &output {
                Ok(_) => RunEnd::Completed,
                Err(ComputationError::Cancelled) => RunEnd::Cancelled,
                Err(_) => RunEnd::Failed,
            };
            profiler.record_run(comp, timing, end, false, false);
        }
        output
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_computation_node(
        &mut self,
        comp: &ComputationNode,
        target_id: &TargetId,
        def: &ComputationDefinition,
        key: ComputationKey,
        miss_reason: MissReason,
        prior: Option<&NodeBinding>,
        inspection: PortInspection,
        reuse_input: ReuseCheckInput,
    ) -> Result<(NodeEvaluationStatus, ResolvedNode), EvalError> {
        let force_this = reuse_input.force_recompute;
        let reconsideration = classify_reconsideration(
            prior.is_none(),
            force_this,
            def.cache_policy(),
            inspection.propagation,
            !inspection.changed_inputs.is_empty(),
        );

        let attempt_id = self
            .catalog
            .allocate_attempt()
            .ok_or(EvalError::AttemptIdExhausted)?;

        let invocation = Invocation::new(
            target_id,
            &comp.scope,
            &comp.parameters,
            &inspection.invocation_inputs,
        );

        // A failed execution or output validation must not leave a current binding.
        // The prior value is still available to this pass for change pruning.
        self.current_bindings.remove(&comp.id);
        let output_env = match self.invoke_profiled(comp, def, &invocation) {
            Ok(env) => env,
            Err(err) => {
                let failure = computation_error_to_failure(&err);
                return Ok((
                    NodeEvaluationStatus::Failed {
                        attempt_id,
                        computation_key: key,
                        failure: failure.clone(),
                        changed_inputs: inspection.changed_inputs,
                    },
                    ResolvedNode::Failed { failure },
                ));
            }
        };

        let equiv_digest = validate_output(&comp.id, def, &output_env)?;
        let equiv_contract = def.equivalence().descriptor();
        let artifact_id = output_env.artifact_id();
        let output_equivalent_to_previous = prior.is_some_and(|prev| {
            prev.equivalence_contract == equiv_contract && prev.equivalence_digest == equiv_digest
        });

        if def.cache_policy() != CachePolicy::Disabled || self.catalog.get(&key).is_some() {
            let entry = CatalogEntry {
                computation_key: key,
                workspace: comp.workspace.clone(),
                computation_kind: comp.computation.clone(),
                computation_version: def.version(),
                origin_target: target_id.clone(),
                attempt_id,
                value: output_env.clone(),
                equivalence_contract: equiv_contract.clone(),
                equivalence_digest: equiv_digest,
                dependencies: inspection.dependencies.clone(),
                origin: EvidenceOrigin::Computed,
            };

            let repair = needs_provenance_repair(reuse_input);
            if let Err(conflict) = self
                .catalog
                .retain_result(entry, repair, def.cache_policy())
            {
                return Ok((
                    NodeEvaluationStatus::Conflicted {
                        computation_key: conflict.computation_key,
                        existing_artifact: conflict.existing_artifact,
                        observed_artifact: conflict.observed_artifact,
                    },
                    ResolvedNode::Blocked,
                ));
            }
        }

        self.current_bindings.insert(
            comp.id.clone(),
            NodeBinding {
                computation_key: key,
                artifact_id,
                equivalence_digest: equiv_digest,
                equivalence_contract: equiv_contract.clone(),
                dependencies: inspection.dependencies,
            },
        );

        let res_node = ResolvedNode::Available {
            value: output_env,
            equivalence_digest: equiv_digest,
            equivalence_contract: equiv_contract,
            reconsidered: true,
        };

        Ok((
            NodeEvaluationStatus::Executed {
                attempt_id,
                computation_key: key,
                artifact_id,
                equivalence_digest: equiv_digest,
                miss_reason,
                reconsideration,
                changed_inputs: inspection.changed_inputs,
                pruned_edges: inspection.pruned_edges,
                output_equivalent_to_previous,
            },
            res_node,
        ))
    }
}

pub(crate) fn validate_output(
    node: &NodeId,
    def: &ComputationDefinition,
    value: &ValueEnvelope,
) -> Result<EquivalenceDigest, EvalError> {
    if value.schema() != def.output_schema() {
        return Err(EvalError::OutputSchemaMismatch {
            node: node.clone(),
            expected: Box::new(def.output_schema().clone()),
            actual: Box::new(value.schema().clone()),
        });
    }

    Ok(def.equivalence().equivalence_digest(value)?)
}

pub(crate) fn needs_provenance_repair(reuse_input: ReuseCheckInput) -> bool {
    // A forced miss can mask incompatible provenance. Check compatibility
    // independently of the caller's execution policy before repairing it.
    matches!(
        evaluate_cache_reuse(ReuseCheckInput {
            force_recompute: false,
            cache_enabled: true,
            ..reuse_input
        }),
        ReuseCheckOutcome::Miss(ReuseMissCause::IncompatibleEvidence)
    )
}

fn classify_plan_outcome(
    status: &NodePlanStatus,
    reachable: &BTreeMap<NodeId, NodePlan>,
) -> PlanOutcome {
    match status {
        NodePlanStatus::RequiresExternal { .. } => PlanOutcome::NeedsExternalExecution,
        // Every planned node is an ancestor of the target, so one external gap is enough.
        NodePlanStatus::Deferred { .. }
            if reachable
                .values()
                .any(|node| matches!(node.status, NodePlanStatus::RequiresExternal { .. })) =>
        {
            PlanOutcome::NeedsExternalExecution
        }
        NodePlanStatus::Blocked { .. }
        | NodePlanStatus::Input {
            state:
                InputStateKind::Unavailable
                | InputStateKind::Failed
                | InputStateKind::IntentionallyAbsent,
            ..
        } => PlanOutcome::Blocked,
        NodePlanStatus::Execute { .. } | NodePlanStatus::Deferred { .. } => {
            PlanOutcome::NeedsExecution
        }
        NodePlanStatus::Reuse { .. }
        | NodePlanStatus::Input {
            state: InputStateKind::Available,
            ..
        } => PlanOutcome::ReadyToReuse,
    }
}

fn build_target_report(
    target_node_id: NodeId,
    explanation: EvaluationExplanation,
    resolved: &BTreeMap<NodeId, ResolvedNode>,
) -> Result<EvaluationReport, EvalError> {
    let target_eval = &explanation.nodes[&target_node_id];
    match &target_eval.status {
        NodeEvaluationStatus::Blocked { reasons } => Err(EvalError::Blocked {
            node: target_node_id,
            reasons: reasons.clone(),
        }),
        NodeEvaluationStatus::Failed {
            attempt_id,
            failure,
            ..
        } => Err(EvalError::ComputationFailed {
            node: target_node_id,
            attempt_id: *attempt_id,
            failure: failure.clone(),
        }),
        NodeEvaluationStatus::Conflicted {
            computation_key,
            existing_artifact,
            observed_artifact,
        } => Err(EvalError::ConflictingEvidence {
            node: target_node_id,
            computation_key: *computation_key,
            existing_artifact: *existing_artifact,
            observed_artifact: *observed_artifact,
        }),
        NodeEvaluationStatus::Input { .. } => {
            build_input_target_report(target_node_id, explanation, resolved)
        }
        NodeEvaluationStatus::Reused {
            computation_key,
            artifact_id,
            equivalence_digest,
            ..
        }
        | NodeEvaluationStatus::Executed {
            computation_key,
            artifact_id,
            equivalence_digest,
            ..
        } => match resolved.get(&target_node_id) {
            Some(ResolvedNode::Available { value, .. }) => Ok(EvaluationReport {
                value: value.clone(),
                artifact_id: *artifact_id,
                equivalence_digest: *equivalence_digest,
                computation_key: Some(*computation_key),
                explanation,
            }),
            _ => Err(EvalError::Blocked {
                node: target_node_id,
                reasons: Vec::new(),
            }),
        },
    }
}

fn build_input_target_report(
    target_node_id: NodeId,
    explanation: EvaluationExplanation,
    resolved: &BTreeMap<NodeId, ResolvedNode>,
) -> Result<EvaluationReport, EvalError> {
    match resolved.get(&target_node_id) {
        Some(ResolvedNode::Available {
            value,
            equivalence_digest,
            ..
        }) => Ok(EvaluationReport {
            artifact_id: value.artifact_id(),
            value: value.clone(),
            equivalence_digest: *equivalence_digest,
            computation_key: None,
            explanation,
        }),
        Some(ResolvedNode::Unavailable { reason }) => Err(EvalError::Blocked {
            node: target_node_id.clone(),
            reasons: vec![BlockReason::MissingInput {
                node: target_node_id,
                reason: reason.clone(),
            }],
        }),
        Some(ResolvedNode::Failed { failure }) => Err(EvalError::Blocked {
            node: target_node_id.clone(),
            reasons: vec![BlockReason::FailedInput {
                node: target_node_id,
                failure: failure.clone(),
            }],
        }),
        _ => Err(EvalError::Blocked {
            node: target_node_id.clone(),
            reasons: vec![BlockReason::MissingInput {
                node: target_node_id,
                reason: UnavailabilityReason::Custom {
                    code: "intentionally_absent".to_owned(),
                    detail: "standalone target input is marked intentionally absent".to_owned(),
                },
            }],
        }),
    }
}

fn resolve_input_state(
    state: &InputState<ValueEnvelope>,
    changed: bool,
) -> Result<(Option<ArtifactId>, ResolvedNode), EvalError> {
    match state {
        InputState::Available(env) => {
            let exact_contract = EquivalenceContract::Exact;
            let equiv = exact_contract.equivalence_digest(env)?;
            Ok((
                Some(env.artifact_id()),
                ResolvedNode::Available {
                    value: env.clone(),
                    equivalence_digest: equiv,
                    equivalence_contract: exact_contract.descriptor(),
                    reconsidered: changed,
                },
            ))
        }
        InputState::IntentionallyAbsent => Ok((None, ResolvedNode::IntentionallyAbsent)),
        InputState::Unavailable(reason) => Ok((
            None,
            ResolvedNode::Unavailable {
                reason: reason.clone(),
            },
        )),
        InputState::Failed(failure) => Ok((
            None,
            ResolvedNode::Failed {
                failure: failure.clone(),
            },
        )),
    }
}

struct PortInspection {
    readiness: AggregateReadiness,
    propagation: NodePropagation,
    block_reasons: Vec<BlockReason>,
    deferred_upstreams: Vec<NodeId>,
    changed_inputs: Vec<InputChange>,
    pruned_edges: Vec<PrunedEdge>,
    dependencies: BTreeMap<PortName, DependencyEvidence>,
    invocation_inputs: BTreeMap<PortName, ResolvedPortValue>,
}

struct PortAccumulator {
    port_readinesses: Vec<PortReadiness>,
    edge_propagations: Vec<EdgePropagation>,
    block_reasons: Vec<BlockReason>,
    deferred_upstreams: Vec<NodeId>,
    changed_inputs: Vec<InputChange>,
    pruned_edges: Vec<PrunedEdge>,
    dependencies: BTreeMap<PortName, DependencyEvidence>,
    invocation_inputs: BTreeMap<PortName, ResolvedPortValue>,
}

fn inspect_ports(
    comp: &ComputationNode,
    def: &ComputationDefinition,
    resolved: &BTreeMap<NodeId, ResolvedNode>,
    prior: Option<&NodeBinding>,
) -> PortInspection {
    let mut acc = PortAccumulator {
        port_readinesses: Vec::with_capacity(def.ports().len()),
        edge_propagations: Vec::with_capacity(def.ports().len()),
        block_reasons: Vec::new(),
        deferred_upstreams: Vec::new(),
        changed_inputs: Vec::new(),
        pruned_edges: Vec::new(),
        dependencies: BTreeMap::new(),
        invocation_inputs: BTreeMap::new(),
    };

    for (port_name, port_spec) in def.ports() {
        let binding = comp
            .bindings
            .get(port_name)
            .unwrap_or(&PortBinding::IntentionallyAbsent);
        let prior_dep = prior.and_then(|p| p.dependencies.get(port_name));
        let (upstream_id_opt, resolved_upstream) = match binding {
            PortBinding::IntentionallyAbsent => (None, &ResolvedNode::IntentionallyAbsent),
            PortBinding::Node(up_id) => (
                Some(up_id),
                resolved.get(up_id).unwrap_or(&ResolvedNode::Blocked),
            ),
        };

        let readiness =
            evaluate_port_readiness(port_spec.kind, resolved_upstream.as_port_outcome());
        acc.port_readinesses.push(readiness);

        record_port_outcome(
            &mut acc,
            port_name,
            readiness,
            upstream_id_opt,
            resolved_upstream,
            prior.is_some(),
            prior_dep,
        );
    }

    PortInspection {
        readiness: aggregate_node_readiness(&acc.port_readinesses),
        propagation: aggregate_node_propagation(&acc.edge_propagations),
        block_reasons: acc.block_reasons,
        deferred_upstreams: acc.deferred_upstreams,
        changed_inputs: acc.changed_inputs,
        pruned_edges: acc.pruned_edges,
        dependencies: acc.dependencies,
        invocation_inputs: acc.invocation_inputs,
    }
}

fn record_port_outcome(
    acc: &mut PortAccumulator,
    port_name: &PortName,
    readiness: PortReadiness,
    upstream_id_opt: Option<&NodeId>,
    resolved_upstream: &ResolvedNode,
    has_prior: bool,
    prior_dep: Option<&DependencyEvidence>,
) {
    match readiness {
        PortReadiness::ReadyAvailable => {
            record_available_port(
                acc,
                port_name,
                upstream_id_opt,
                resolved_upstream,
                has_prior,
                prior_dep,
            );
        }
        PortReadiness::ReadyIntentionallyAbsent => {
            record_absent_port(acc, port_name, upstream_id_opt, has_prior, prior_dep);
        }
        PortReadiness::Deferred => {
            if let Some(up_id) = upstream_id_opt {
                acc.deferred_upstreams.push(up_id.clone());
            }
        }
        PortReadiness::BlockedRequiredAbsent => {
            acc.block_reasons.push(BlockReason::RequiredPortAbsent {
                port: port_name.clone(),
            });
        }
        PortReadiness::BlockedUnavailable => {
            if let Some(up_id) = upstream_id_opt {
                match resolved_upstream {
                    ResolvedNode::Unavailable { reason } => {
                        acc.block_reasons.push(BlockReason::UnavailableDependency {
                            port: port_name.clone(),
                            upstream: up_id.clone(),
                            reason: reason.clone(),
                        });
                    }
                    _ => {
                        acc.block_reasons.push(BlockReason::UpstreamBlocked {
                            port: port_name.clone(),
                            upstream: up_id.clone(),
                        });
                    }
                }
            }
        }
        PortReadiness::BlockedFailed => {
            if let (Some(up_id), ResolvedNode::Failed { failure }) =
                (upstream_id_opt, resolved_upstream)
            {
                acc.block_reasons.push(BlockReason::FailedDependency {
                    port: port_name.clone(),
                    upstream: up_id.clone(),
                    failure: failure.clone(),
                });
            }
        }
    }
}

fn record_available_port(
    acc: &mut PortAccumulator,
    port_name: &PortName,
    upstream_id_opt: Option<&NodeId>,
    resolved_upstream: &ResolvedNode,
    has_prior: bool,
    prior_dep: Option<&DependencyEvidence>,
) {
    let ResolvedNode::Available {
        value,
        equivalence_digest,
        equivalence_contract,
        reconsidered,
    } = resolved_upstream
    else {
        return;
    };

    let dep_evidence = DependencyEvidence::Available {
        upstream: upstream_id_opt.cloned(),
        artifact_id: value.artifact_id(),
        content_digest: value.content_digest(),
        equivalence_digest: *equivalence_digest,
        equivalence_contract: equivalence_contract.clone(),
    };

    let (contracts_match, equiv_matches, prev_art, prev_equiv, prev_state) = match prior_dep {
        Some(DependencyEvidence::Available {
            artifact_id,
            equivalence_digest: prev_eq,
            equivalence_contract: prev_ct,
            ..
        }) => (
            prev_ct == equivalence_contract,
            prev_eq == equivalence_digest,
            Some(*artifact_id),
            Some(*prev_eq),
            Some(InputStateKind::Available),
        ),
        Some(DependencyEvidence::IntentionallyAbsent) => (
            false,
            false,
            None,
            None,
            Some(InputStateKind::IntentionallyAbsent),
        ),
        None => (false, false, None, None, None),
    };

    let edge_prop = evaluate_edge_propagation(EdgePropagationInput {
        has_prior_binding: has_prior,
        upstream_reconsidered: *reconsidered,
        upstream_completed: true,
        contracts_match,
        effective_digest_matches: equiv_matches,
    });
    acc.edge_propagations.push(edge_prop);

    match edge_prop {
        EdgePropagation::Pruned => {
            if let (Some(up_id), Some(prev_a)) = (upstream_id_opt, prev_art) {
                acc.pruned_edges.push(PrunedEdge {
                    port: port_name.clone(),
                    upstream: up_id.clone(),
                    previous_artifact: prev_a,
                    current_artifact: value.artifact_id(),
                    equivalence_digest: *equivalence_digest,
                    equivalence_contract: equivalence_contract.clone(),
                });
            }
        }
        EdgePropagation::Propagated if has_prior => {
            acc.changed_inputs.push(InputChange {
                port: port_name.clone(),
                upstream: upstream_id_opt.cloned(),
                previous_artifact: prev_art,
                previous_equivalence: prev_equiv,
                current_artifact: Some(value.artifact_id()),
                current_equivalence: Some(*equivalence_digest),
                previous_state: prev_state,
                current_state: InputStateKind::Available,
            });
        }
        EdgePropagation::Propagated | EdgePropagation::Unchanged => {}
    }

    acc.dependencies.insert(port_name.clone(), dep_evidence);
    acc.invocation_inputs.insert(
        port_name.clone(),
        ResolvedPortValue::Available(value.clone()),
    );
}

fn record_absent_port(
    acc: &mut PortAccumulator,
    port_name: &PortName,
    upstream_id_opt: Option<&NodeId>,
    has_prior: bool,
    prior_dep: Option<&DependencyEvidence>,
) {
    let matches_prior = matches!(prior_dep, Some(DependencyEvidence::IntentionallyAbsent));
    let edge_prop = evaluate_edge_propagation(EdgePropagationInput {
        has_prior_binding: has_prior,
        upstream_reconsidered: false,
        upstream_completed: true,
        contracts_match: matches_prior,
        effective_digest_matches: matches_prior,
    });
    acc.edge_propagations.push(edge_prop);

    if has_prior && !matches_prior {
        acc.changed_inputs.push(InputChange {
            port: port_name.clone(),
            upstream: upstream_id_opt.cloned(),
            previous_artifact: prior_dep.and_then(DependencyEvidence::artifact_id),
            previous_equivalence: prior_dep.and_then(DependencyEvidence::equivalence_digest),
            current_artifact: None,
            current_equivalence: None,
            previous_state: prior_dep.map(DependencyEvidence::state_kind),
            current_state: InputStateKind::IntentionallyAbsent,
        });
    }

    acc.dependencies
        .insert(port_name.clone(), DependencyEvidence::IntentionallyAbsent);
    acc.invocation_inputs
        .insert(port_name.clone(), ResolvedPortValue::IntentionallyAbsent);
}

/// Compute the deterministic semantic [`ComputationKey`] for a computation instance.
///
/// Includes:
/// - Encoding format version (`KEY_ENCODING_VERSION`)
/// - Workspace ID
/// - Computation kind and semantic version
/// - Output schema
/// - Declared equivalence contract descriptor
/// - Declared semantic scope
/// - Canonically sorted parameters
/// - Canonically sorted named input ports and their effective equivalence digests
///   (or explicit intentional-absence tags)
///
/// Excludes: node/target label, input revision, request generation, attempt ID,
/// timestamps, file paths, and memory addresses.
pub(crate) fn compute_computation_key(
    comp: &ComputationNode,
    def: &ComputationDefinition,
    dependencies: &BTreeMap<PortName, DependencyEvidence>,
) -> ComputationKey {
    compute_key_in_domain(domains::COMPUTATION_KEY, comp, def, dependencies)
}

/// Compute a domain-separated provisional key for the bounded preview cache.
///
/// Uses [`domains::PROVISIONAL_KEY`] so provisional keys can never collide with
/// authoritative [`ComputationKey`]s in the validated [`Catalog`].
pub(crate) fn compute_provisional_key(
    comp: &ComputationNode,
    def: &ComputationDefinition,
    dependencies: &BTreeMap<PortName, DependencyEvidence>,
) -> ComputationKey {
    compute_key_in_domain(domains::PROVISIONAL_KEY, comp, def, dependencies)
}

fn compute_key_in_domain(
    domain: &str,
    comp: &ComputationNode,
    def: &ComputationDefinition,
    dependencies: &BTreeMap<PortName, DependencyEvidence>,
) -> ComputationKey {
    let mut enc = CanonicalEncoder::new(domain);
    enc.write_u32(KEY_ENCODING_VERSION);
    encode_computation_header(&mut enc, comp, def);

    // Ports are stored in BTreeMap<PortName, PortSpec>, so iteration order is deterministic.
    enc.write_map_header(def.ports().len());
    for (port_name, port_spec) in def.ports() {
        enc.write_str(port_name.as_str());
        port_spec.schema.encode_into(&mut enc);
        enc.write_bool(port_spec.kind == PortKind::Required);
        match dependencies.get(port_name) {
            Some(DependencyEvidence::Available {
                equivalence_digest,
                equivalence_contract,
                ..
            }) => {
                enc.write_tag(0x01);
                equivalence_contract.encode_into(&mut enc);
                enc.write_bytes(equivalence_digest.as_bytes());
            }
            Some(DependencyEvidence::IntentionallyAbsent) | None => {
                enc.write_tag(0x02);
            }
        }
    }

    ComputationKey::from_digest(enc.finish())
}

pub(crate) fn build_reuse_check_input(
    def: &ComputationDefinition,
    comp: &ComputationNode,
    key: ComputationKey,
    current_deps: &BTreeMap<PortName, DependencyEvidence>,
    slot: Option<&CatalogSlot>,
    force_recompute: bool,
) -> ReuseCheckInput {
    let cache_enabled = def.cache_policy() != CachePolicy::Disabled;
    match slot {
        None => ReuseCheckInput {
            cache_enabled,
            force_recompute,
            entry_present: false,
            entry_conflicted: false,
            keys_match: false,
            workspaces_match: false,
            kinds_match: false,
            versions_match: false,
            schemas_match: false,
            contracts_match: false,
            all_dependencies_match: false,
        },
        Some(CatalogSlot::Conflicted(_)) => ReuseCheckInput {
            cache_enabled,
            force_recompute,
            entry_present: true,
            entry_conflicted: true,
            keys_match: false,
            workspaces_match: false,
            kinds_match: false,
            versions_match: false,
            schemas_match: false,
            contracts_match: false,
            all_dependencies_match: false,
        },
        Some(CatalogSlot::Validated(entry)) => {
            let all_dependencies_match = entry.dependencies.len() == current_deps.len()
                && entry.dependencies.iter().all(|(port, recorded)| {
                    current_deps
                        .get(port)
                        .is_some_and(|cur| recorded.effective_matches(cur))
                });
            ReuseCheckInput {
                cache_enabled,
                force_recompute,
                entry_present: true,
                entry_conflicted: false,
                keys_match: entry.computation_key == key,
                workspaces_match: entry.workspace == comp.workspace,
                kinds_match: entry.computation_kind == comp.computation,
                versions_match: entry.computation_version == def.version(),
                schemas_match: entry.value.schema() == def.output_schema(),
                contracts_match: entry.equivalence_contract == def.equivalence().descriptor(),
                all_dependencies_match,
            }
        }
    }
}

pub(crate) fn determine_reuse_source(
    prior: Option<&NodeBinding>,
    entry: &CatalogEntry,
    comp: &ComputationNode,
) -> ReuseSource {
    if let Some(prev) = prior
        && prev.computation_key == entry.computation_key
        && prev.artifact_id == entry.value.artifact_id()
    {
        return ReuseSource::CurrentBinding;
    }
    if entry.origin_target.workspace == comp.workspace
        && entry.origin_target.node == comp.id
        && entry.origin_target.selection == comp.selection
    {
        ReuseSource::HistoricalCatalog
    } else {
        ReuseSource::SharedFromTarget(entry.origin_target.clone())
    }
}

pub(crate) fn external_result_required(
    computation_key: ComputationKey,
    profile: &ExecutionProfile,
    status: ExternalStatus,
) -> BlockReason {
    BlockReason::ExternalResultRequired {
        computation_key,
        profile: profile.clone(),
        status,
    }
}

pub(crate) fn conflict_block_reasons(
    slot: Option<&CatalogSlot>,
    key: ComputationKey,
) -> Vec<BlockReason> {
    if let Some(CatalogSlot::Conflicted(c)) = slot {
        vec![BlockReason::ConflictingEvidence {
            computation_key: c.computation_key,
            existing_artifact: c.existing_artifact,
            observed_artifact: c.observed_artifact,
        }]
    } else {
        vec![BlockReason::ConflictingEvidence {
            computation_key: key,
            existing_artifact: ArtifactId::from_digest(crate::id::Digest::from_bytes([0u8; 32])),
            observed_artifact: ArtifactId::from_digest(crate::id::Digest::from_bytes([0u8; 32])),
        }]
    }
}

/// Forcing recomputes local work only. Repeating an external submission costs money or remote
/// capacity, so it needs a forced proposal and a new approval instead (M7).
pub(crate) fn should_force_node(
    mode: ForceMode,
    def: &ComputationDefinition,
    node: &NodeId,
    target: &NodeId,
) -> bool {
    if def.is_external() {
        return false;
    }
    match mode {
        ForceMode::None => false,
        ForceMode::TargetOnly => node == target,
        ForceMode::ReachableSubgraph => true,
    }
}

const fn map_miss_reason(cause: ReuseMissCause, is_initial: bool) -> MissReason {
    match cause {
        ReuseMissCause::CacheDisabled => MissReason::CacheDisabled,
        ReuseMissCause::ForcedRecomputation => MissReason::ForcedRecomputation,
        ReuseMissCause::IncompatibleEvidence => MissReason::IncompatibleEvidence,
        ReuseMissCause::NotInCatalog => {
            if is_initial {
                MissReason::InitialEvaluation
            } else {
                MissReason::NotInCatalog
            }
        }
    }
}

const fn classify_reconsideration(
    is_initial: bool,
    forced: bool,
    cache_policy: CachePolicy,
    propagation: NodePropagation,
    inputs_changed: bool,
) -> ReconsiderationReason {
    if forced {
        ReconsiderationReason::Forced
    } else if matches!(cache_policy, CachePolicy::Disabled) {
        ReconsiderationReason::CacheDisabled
    } else if is_initial {
        ReconsiderationReason::Initial
    } else if inputs_changed {
        ReconsiderationReason::InputsChanged
    } else {
        match propagation {
            NodePropagation::AllChangesPruned => ReconsiderationReason::UpstreamReconsidered,
            NodePropagation::MustReconsider => ReconsiderationReason::InputsChanged,
            NodePropagation::Unchanged => ReconsiderationReason::Unchanged,
        }
    }
}

pub(crate) fn computation_error_to_failure(err: &ComputationError) -> FailureInfo {
    match err {
        ComputationError::ExecutionFailed { code, message } => {
            FailureInfo::new(code.clone(), message.clone())
        }
        ComputationError::TemporaryFailure { code, message } => {
            FailureInfo::retryable(code.clone(), message.clone())
        }
        ComputationError::Cancelled => FailureInfo::new("cancelled", "computation cancelled"),
        ComputationError::MissingPort(port) => {
            FailureInfo::new("missing_port", format!("missing port '{port}'"))
        }
        ComputationError::PortTypeMismatch {
            port,
            expected,
            actual,
        } => FailureInfo::new(
            "port_type_mismatch",
            format!("port '{port}' expected '{expected}', got schema '{actual}'"),
        ),
        ComputationError::MissingParameter(key) => {
            FailureInfo::new("missing_parameter", format!("missing parameter '{key}'"))
        }
        ComputationError::ParameterTypeMismatch {
            key,
            expected,
            actual,
        } => FailureInfo::new(
            "parameter_type_mismatch",
            format!("parameter '{key}' expected '{expected}', got schema '{actual}'"),
        ),
        ComputationError::Identity(IdentityError::AmbiguousFloat { issue }) => {
            FailureInfo::new("ambiguous_float", issue.to_string())
        }
        ComputationError::Identity(other) => FailureInfo::new("identity_error", other.to_string()),
    }
}

fn encode_computation_header(
    enc: &mut CanonicalEncoder,
    comp: &ComputationNode,
    def: &ComputationDefinition,
) {
    enc.write_str(comp.workspace.as_str());
    enc.write_str(def.kind().as_str());
    enc.write_u32(def.version().major);
    enc.write_u32(def.version().minor);
    enc.write_u32(def.version().patch);
    def.output_schema().encode_into(enc);
    def.equivalence().descriptor().encode_into(enc);
    comp.scope.encode_into(enc);
    comp.parameters.encode_into(enc);
    // Local definitions append nothing, so their existing keys are unchanged. Every caller
    // writes a map header next, which cannot be confused with this tag.
    if let Some(profile) = def.external_profile() {
        enc.write_tag(0xE0);
        enc.write_str(profile.as_str());
    }
}

fn plan_encoder(
    target: &TargetId,
    options: EvalOptions,
    revision: Revision,
    catalog_version: u64,
) -> CanonicalEncoder {
    let mut enc = CanonicalEncoder::new(domains::PLAN_ID);
    enc.write_u32(KEY_ENCODING_VERSION);
    enc.write_str(target.workspace.as_str());
    enc.write_str(target.node.as_str());
    enc.write_str(target.selection.as_str());
    enc.write_u8(match options.force {
        ForceMode::None => 0,
        ForceMode::TargetOnly => 1,
        ForceMode::ReachableSubgraph => 2,
    });
    enc.write_u64(revision.get());
    enc.write_u64(catalog_version);
    enc
}

fn encode_plan_input(enc: &mut CanonicalEncoder, state: &InputState<ValueEnvelope>) {
    match state {
        InputState::Available(value) => {
            enc.write_tag(1);
            enc.write_bytes(value.artifact_id().as_bytes());
        }
        InputState::IntentionallyAbsent => enc.write_tag(2),
        InputState::Unavailable(UnavailabilityReason::NotProvided) => enc.write_tag(3),
        InputState::Unavailable(UnavailabilityReason::Pending { desired }) => {
            enc.write_tag(4);
            enc.write_option_tag(desired.is_some());
            if let Some(id) = desired {
                enc.write_str(id);
            }
        }
        InputState::Unavailable(UnavailabilityReason::Custom { code, detail }) => {
            enc.write_tag(5);
            enc.write_str(code);
            enc.write_str(detail);
        }
        InputState::Failed(failure) => {
            enc.write_tag(6);
            enc.write_str(&failure.code);
            enc.write_str(&failure.message);
        }
    }
}

// Include the wiring even when two upstreams happen to carry equal values.
// Prior execution history (e.g. changed_inputs) is explanatory, not proposed work.
fn encode_plan_step(
    enc: &mut CanonicalEncoder,
    comp: &ComputationNode,
    def: &ComputationDefinition,
    status: &NodePlanStatus,
) {
    enc.write_tag(0x20);
    match def.cache_policy() {
        CachePolicy::InMemory => enc.write_bool(true),
        CachePolicy::Disabled => enc.write_bool(false),
        CachePolicy::Persistent => enc.write_u8(2),
        CachePolicy::Combined => enc.write_u8(3),
    }
    enc.write_map_header(comp.bindings.len());
    for (port, binding) in &comp.bindings {
        enc.write_str(port.as_str());
        match binding {
            PortBinding::IntentionallyAbsent => enc.write_tag(0),
            PortBinding::Node(id) => {
                enc.write_tag(1);
                enc.write_str(id.as_str());
            }
        }
    }
    match status {
        NodePlanStatus::Reuse {
            computation_key,
            artifact_id,
            ..
        } => {
            enc.write_tag(1);
            enc.write_bytes(computation_key.as_bytes());
            enc.write_bytes(artifact_id.as_bytes());
        }
        NodePlanStatus::Execute {
            computation_key, ..
        } => {
            enc.write_tag(2);
            enc.write_bytes(computation_key.as_bytes());
        }
        NodePlanStatus::RequiresExternal {
            computation_key,
            profile,
            ..
        } => {
            enc.write_tag(6);
            enc.write_bytes(computation_key.as_bytes());
            enc.write_str(profile.as_str());
        }
        NodePlanStatus::Deferred { .. } | NodePlanStatus::Blocked { .. } => {
            // No key exists yet. Bind the declaration directly. Waiting ports and
            // input failures follow from the encoded upstream states and edges.
            enc.write_tag(3);
            encode_computation_header(enc, comp, def);
            enc.write_map_header(def.ports().len());
            for (port, spec) in def.ports() {
                enc.write_str(port.as_str());
                spec.schema.encode_into(enc);
                enc.write_bool(spec.kind == PortKind::Required);
            }
            if let NodePlanStatus::Blocked { reasons } = status {
                enc.write_tag(4);
                enc.write_seq_header(reasons.len());
                for reason in reasons {
                    if let BlockReason::ConflictingEvidence {
                        computation_key,
                        existing_artifact,
                        observed_artifact,
                    } = reason
                    {
                        enc.write_bytes(computation_key.as_bytes());
                        enc.write_bytes(existing_artifact.as_bytes());
                        enc.write_bytes(observed_artifact.as_bytes());
                    } else {
                        enc.write_unit();
                    }
                }
            } else {
                enc.write_tag(5);
            }
        }
        NodePlanStatus::Input { .. } => unreachable!("computation planned as an input"),
    }
}

/// Helper to construct a [`DependencyEvidence::Available`] entry from a [`ValueEnvelope`]
/// under exact equivalence (useful when restoring external artifacts in tests or adapters).
pub fn exact_dependency_evidence(
    upstream: Option<NodeId>,
    value: &ValueEnvelope,
) -> Result<DependencyEvidence, IdentityError> {
    let contract = EquivalenceContract::Exact;
    let equiv = contract.equivalence_digest(value)?;
    Ok(DependencyEvidence::Available {
        upstream,
        artifact_id: value.artifact_id(),
        content_digest: ContentDigest::from_digest(value.content_digest().digest()),
        equivalence_digest: equiv,
        equivalence_contract: contract.descriptor(),
    })
}
