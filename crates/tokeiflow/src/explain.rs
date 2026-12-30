//! Structured, programmatically accessible explanations for planning and evaluation.
//!
//! Every decision carries typed causal metadata rather than relying on fragile
//! human-readable text strings (RFC 0001 §4.2, Q11). All explanation structs
//! support optional `serde` serialization for future CLI, graph inspection, and
//! Python bindings.

use std::collections::BTreeMap;

use crate::id::{
    ArtifactId, AttemptId, ComputationKey, EquivalenceDigest, ExecutionProfile, Generation, NodeId,
    PlanId, PortName, Revision, SubmissionId, TargetId,
};
use crate::input::{FailureInfo, InputStateKind, UnavailabilityReason};
use crate::value::{EquivalenceContractDescriptor, ValueEnvelope};

/// Where a reused result came from.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ReuseSource {
    /// Matched this node's immediately preceding binding (either inputs were unchanged
    /// or all upstream changes pruned).
    CurrentBinding,
    /// Validated against durable storage during this lookup.
    Persistent,
    /// Matched an earlier validated result originally computed by this same node
    /// (for example, after undo/redo).
    HistoricalCatalog,
    /// Matched a validated result originally computed by a different compatible target.
    SharedFromTarget(TargetId),
}

/// Why a computation node was reconsidered during planning or evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ReconsiderationReason {
    /// First time this node has been evaluated.
    Initial,
    /// One or more direct input identities changed relative to the node's prior binding.
    InputsChanged,
    /// At least one upstream computation executed/changed, prompting verification
    /// (even if change propagation later pruned).
    UpstreamReconsidered,
    /// Caller explicitly requested forced recomputation.
    Forced,
    /// Computation has [`crate::CachePolicy::Disabled`].
    CacheDisabled,
    /// No prior binding existed or the prior binding was invalidated.
    PriorBindingInvalidated,
    /// Nothing changed relative to the prior binding.
    Unchanged,
}

/// Why a computation could not reuse a cached entry and had to execute.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum MissReason {
    /// First evaluation and no matching entry exists in the catalog.
    InitialEvaluation,
    /// No validated entry for this [`ComputationKey`] exists in the catalog.
    NotInCatalog,
    /// Caching is disabled for this computation.
    CacheDisabled,
    /// Caller forced recomputation.
    ForcedRecomputation,
    /// An entry existed, but one or more compatibility predicates failed.
    IncompatibleEvidence,
    /// Durable storage could not supply verified evidence.
    Storage(StorageIssue),
}

/// Structured storage diagnostics. No paths or user data are included.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum StorageIssue {
    /// No durable store is attached.
    NotConfigured,
    /// The planner cannot confirm a hit without consulting the adapter.
    Unchecked,
    /// The referenced object disappeared.
    MissingObject,
    /// A checksum, identity or equivalence check failed.
    Corrupt,
    /// The value has no supported lossless codec.
    UnsupportedSchema,
    /// The adapter could not read the payload.
    ReadFailed,
    /// Installation or index publication failed.
    WriteFailed,
    /// Reclaiming unreferenced objects failed.
    CleanupFailed,
}

/// What an external result is waiting for (M7).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ExternalStatus {
    /// Nothing was submitted. A host must approve a proposal before work can start.
    #[default]
    AuthorizationRequired,
    /// The provider acknowledged the job and it is still running.
    InProgress {
        /// Submission that owns the job.
        submission: SubmissionId,
    },
    /// A submission may or may not have reached the provider. It blocks resubmission.
    Uncertain {
        /// Submission awaiting definitive evidence.
        submission: SubmissionId,
    },
    /// The provider finished, and the result can be collected without paying again.
    ResultAvailable {
        /// Submission that holds the result.
        submission: SubmissionId,
    },
}

impl ExternalStatus {
    /// Whether a submission already exists, so new work must not be proposed for this key.
    pub const fn is_submitted(self) -> bool {
        !matches!(self, Self::AuthorizationRequired)
    }
}

/// Structured reason explaining why a node is blocked from proceeding.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum BlockReason {
    /// Requested input node is unavailable or not yet provided.
    MissingInput {
        /// Unavailable input node.
        node: NodeId,
        /// Why the input is unavailable.
        reason: UnavailabilityReason,
    },
    /// Port depends on an upstream node that is unavailable or pending.
    UnavailableDependency {
        /// Affected input port.
        port: PortName,
        /// Unavailable upstream node.
        upstream: NodeId,
        /// Why the upstream is unavailable.
        reason: UnavailabilityReason,
    },
    /// Authoritative input node is in a failed state.
    FailedInput {
        /// Failed input node.
        node: NodeId,
        /// Recorded failure details.
        failure: FailureInfo,
    },
    /// Port depends on an upstream node that failed.
    FailedDependency {
        /// Affected input port.
        port: PortName,
        /// Failed upstream node.
        upstream: NodeId,
        /// Failure details.
        failure: FailureInfo,
    },
    /// Port depends on an upstream computation that is itself blocked.
    UpstreamBlocked {
        /// Affected input port.
        port: PortName,
        /// Blocked upstream node.
        upstream: NodeId,
    },
    /// A required input port encountered an intentional-absence state.
    RequiredPortAbsent {
        /// Required port that cannot be absent.
        port: PortName,
    },
    /// Computation key is quarantined due to conflicting outputs observed previously.
    ConflictingEvidence {
        /// Disputed computation key.
        computation_key: ComputationKey,
        /// Previously validated artifact identity.
        existing_artifact: ArtifactId,
        /// Conflicting observed artifact identity.
        observed_artifact: ArtifactId,
    },
    /// The result can come only from an external backend and is not available yet (M7).
    ExternalResultRequired {
        /// Requested computation key.
        computation_key: ComputationKey,
        /// Profile a backend must offer.
        profile: ExecutionProfile,
        /// What the result is waiting for.
        status: ExternalStatus,
    },
}

/// Record of a single port whose effective input changed relative to the node's prior binding.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct InputChange {
    /// Port name on the consumer node.
    pub port: PortName,
    /// Upstream node bound to this port (None if statically unbound optional port).
    pub upstream: Option<NodeId>,
    /// Previous exact artifact identity, if any.
    pub previous_artifact: Option<ArtifactId>,
    /// Previous effective equivalence digest, if any.
    pub previous_equivalence: Option<EquivalenceDigest>,
    /// Current exact artifact identity, if available.
    pub current_artifact: Option<ArtifactId>,
    /// Current effective equivalence digest, if available.
    pub current_equivalence: Option<EquivalenceDigest>,
    /// Previous input availability state, if a prior binding existed.
    pub previous_state: Option<InputStateKind>,
    /// Current input availability state.
    pub current_state: InputStateKind,
}

/// Record of an incoming edge where upstream was reconsidered/executed, yet
/// produced an equivalent output so change propagation stopped along this edge.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PrunedEdge {
    /// Port name on the consumer node.
    pub port: PortName,
    /// Upstream node whose output remained equivalent.
    pub upstream: NodeId,
    /// Artifact identity from the consumer's prior binding.
    pub previous_artifact: ArtifactId,
    /// Artifact identity produced by the upstream node in this pass.
    pub current_artifact: ArtifactId,
    /// Shared effective equivalence digest that enabled pruning.
    pub equivalence_digest: EquivalenceDigest,
    /// Equivalence contract under which equivalence was established.
    pub equivalence_contract: EquivalenceContractDescriptor,
}

/// Forced-recomputation scope for [`EvalOptions`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ForceMode {
    /// Normal incremental reuse (default).
    #[default]
    None,
    /// Force recomputation of the requested target node only (reusing compatible upstreams).
    TargetOnly,
    /// Force recomputation of every computation node reachable from the requested target.
    ReachableSubgraph,
}

/// Options controlling planning and evaluation behavior.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EvalOptions {
    /// Optional forced-recomputation policy.
    pub force: ForceMode,
}

impl EvalOptions {
    /// Default incremental evaluation options.
    pub const fn incremental() -> Self {
        Self {
            force: ForceMode::None,
        }
    }

    /// Force recomputation of the target node only.
    pub const fn force_target() -> Self {
        Self {
            force: ForceMode::TargetOnly,
        }
    }

    /// Force recomputation of the entire reachable subgraph.
    pub const fn force_subgraph() -> Self {
        Self {
            force: ForceMode::ReachableSubgraph,
        }
    }
}

/// Planned decision for a single node in a side-effect-free [`Plan`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum NodePlanStatus {
    /// Authoritative input node.
    Input {
        /// Current availability state.
        state: InputStateKind,
        /// Exact artifact ID when [`InputStateKind::Available`].
        artifact_id: Option<ArtifactId>,
        /// Whether this input differs from the last evaluated input value.
        changed_since_last_eval: bool,
    },
    /// Validated compatible result exists in catalog and will be reused.
    Reuse {
        /// Resolved semantic computation key.
        computation_key: ComputationKey,
        /// Exact artifact identity supplying the reused value.
        artifact_id: ArtifactId,
        /// Where the reused entry comes from.
        source: ReuseSource,
        /// Input ports that changed relative to the prior binding (e.g. during undo).
        changed_inputs: Vec<InputChange>,
    },
    /// All inputs are known; no compatible cached result applies; ready to execute.
    Execute {
        /// Resolved semantic computation key.
        computation_key: ComputationKey,
        /// Why execution is required.
        miss_reason: MissReason,
        /// Why this node was reconsidered.
        reconsideration: ReconsiderationReason,
        /// Input ports that changed relative to the prior binding.
        changed_inputs: Vec<InputChange>,
    },
    /// All inputs are known, no compatible result exists, and only an approved external
    /// submission can produce one (M7). Evaluation never starts this work.
    RequiresExternal {
        /// Resolved semantic computation key.
        computation_key: ComputationKey,
        /// Profile a backend must offer.
        profile: ExecutionProfile,
        /// Why no existing result applies.
        miss_reason: MissReason,
        /// Why this node was reconsidered.
        reconsideration: ReconsiderationReason,
        /// Input ports that changed relative to the prior binding.
        changed_inputs: Vec<InputChange>,
    },
    /// Decision cannot be finalized until one or more upstream computations produce outputs.
    Deferred {
        /// Direct upstream nodes whose outputs are not yet known without executing.
        waiting_on: Vec<NodeId>,
        /// Known changed inputs on already-resolved ports.
        known_changed_inputs: Vec<InputChange>,
    },
    /// Node cannot proceed because a dependency or key is unavailable, failed, or conflicted.
    Blocked {
        /// Structured reasons explaining the block.
        reasons: Vec<BlockReason>,
    },
}

/// Planned entry for a single node in the reachable dependency closure.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NodePlan {
    /// Node identifier.
    pub node: NodeId,
    /// Logical target identifier.
    pub target: TargetId,
    /// Side-effect-free planning decision.
    pub status: NodePlanStatus,
}

/// High-level summary outcome of a [`Plan`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PlanOutcome {
    /// Target is completely satisfied by existing inputs or validated cached results.
    ReadyToReuse,
    /// One or more computations must execute (and downstream nodes may be deferred until they finish).
    NeedsExecution,
    /// Target is blocked by missing, unavailable, failed, or conflicting evidence.
    Blocked,
    /// Target needs at least one external result that requires authorization (M7).
    /// Local work elsewhere in the plan can still run.
    NeedsExternalExecution,
}

/// Complete, inspectable, side-effect-free evaluation plan for a requested target.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Plan {
    /// Deterministic identity binding target, options, snapshot state, and catalog version.
    pub plan_id: PlanId,
    /// Requested logical target.
    pub requested_target: TargetId,
    /// Input snapshot revision inspected.
    pub snapshot_revision: Revision,
    /// Catalog version inspected.
    pub catalog_version: u64,
    /// Options used to generate this plan.
    pub options: EvalOptions,
    /// Reachable nodes in deterministic topological order.
    pub reachable_order: Vec<NodeId>,
    /// Per-node planned decisions.
    pub nodes: BTreeMap<NodeId, NodePlan>,
    /// Overall plan outcome.
    pub outcome: PlanOutcome,
}

impl Plan {
    /// Look up the planned decision for a specific node.
    pub fn node_plan(&self, node: &NodeId) -> Option<&NodePlan> {
        self.nodes.get(node)
    }

    /// Return all nodes planned for cache reuse in deterministic topological order.
    pub fn reusable_nodes(&self) -> Vec<&NodeId> {
        self.reachable_order
            .iter()
            .filter(|id| matches!(self.nodes[*id].status, NodePlanStatus::Reuse { .. }))
            .collect()
    }

    /// Return all nodes planned for immediate execution in deterministic topological order.
    pub fn executable_nodes(&self) -> Vec<&NodeId> {
        self.reachable_order
            .iter()
            .filter(|id| matches!(self.nodes[*id].status, NodePlanStatus::Execute { .. }))
            .collect()
    }

    /// Return all nodes that need an authorized external submission, in deterministic order.
    pub fn external_nodes(&self) -> Vec<&NodeId> {
        self.reachable_order
            .iter()
            .filter(|id| {
                matches!(
                    self.nodes[*id].status,
                    NodePlanStatus::RequiresExternal { .. }
                )
            })
            .collect()
    }

    /// Return all nodes whose decisions are deferred pending upstream execution.
    pub fn deferred_nodes(&self) -> Vec<&NodeId> {
        self.reachable_order
            .iter()
            .filter(|id| matches!(self.nodes[*id].status, NodePlanStatus::Deferred { .. }))
            .collect()
    }

    /// Return all blocked nodes in deterministic topological order.
    pub fn blocked_nodes(&self) -> Vec<&NodeId> {
        self.reachable_order
            .iter()
            .filter(|id| matches!(self.nodes[*id].status, NodePlanStatus::Blocked { .. }))
            .collect()
    }
}

/// Actual outcome recorded for a single node during synchronous evaluation.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum NodeEvaluationStatus {
    /// Authoritative input node.
    Input {
        /// Availability state observed.
        state: InputStateKind,
        /// Exact artifact identity when available.
        artifact_id: Option<ArtifactId>,
        /// Whether this input differed from the last evaluated state.
        changed_since_last_eval: bool,
    },
    /// Validated cached result was reused without executing the algorithm.
    Reused {
        /// Resolved semantic computation key.
        computation_key: ComputationKey,
        /// Exact artifact identity that supplied the reused value.
        artifact_id: ArtifactId,
        /// Effective equivalence digest of the reused result.
        equivalence_digest: EquivalenceDigest,
        /// Where the reused value originated.
        source: ReuseSource,
        /// Why this node was reconsidered.
        reconsideration: ReconsiderationReason,
        /// Direct ports whose effective input changed relative to the prior binding.
        changed_inputs: Vec<InputChange>,
        /// Incoming edges where upstream ran but produced an equivalent output (stopping propagation).
        pruned_edges: Vec<PrunedEdge>,
    },
    /// Registered computation executed synchronously.
    Executed {
        /// Unique execution attempt identifier.
        attempt_id: AttemptId,
        /// Semantic computation key.
        computation_key: ComputationKey,
        /// Exact artifact identity of the newly computed output.
        artifact_id: ArtifactId,
        /// Effective equivalence digest under the declared contract.
        equivalence_digest: EquivalenceDigest,
        /// Why execution was necessary.
        miss_reason: MissReason,
        /// Why this node was reconsidered.
        reconsideration: ReconsiderationReason,
        /// Direct ports whose effective input changed relative to the prior binding.
        changed_inputs: Vec<InputChange>,
        /// Incoming edges whose upstream change pruned even while other inputs triggered execution.
        pruned_edges: Vec<PrunedEdge>,
        /// True if the newly produced output is contract-equivalent to this node's previous output.
        output_equivalent_to_previous: bool,
    },
    /// Node could not execute because dependencies or keys were blocked.
    Blocked {
        /// Structured reasons explaining the block.
        reasons: Vec<BlockReason>,
    },
    /// Registered computation returned an execution failure.
    Failed {
        /// Unique execution attempt identifier.
        attempt_id: AttemptId,
        /// Semantic computation key.
        computation_key: ComputationKey,
        /// Structured failure details.
        failure: FailureInfo,
        /// Ports that changed relative to the prior binding.
        changed_inputs: Vec<InputChange>,
    },
    /// Newly computed output conflicted with previously validated evidence for the same key.
    Conflicted {
        /// Disputed computation key.
        computation_key: ComputationKey,
        /// Existing validated artifact ID.
        existing_artifact: ArtifactId,
        /// Newly observed artifact ID.
        observed_artifact: ArtifactId,
    },
}

/// Evaluation explanation entry for one reachable node.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NodeEvaluation {
    /// Node identifier.
    pub node: NodeId,
    /// Logical target identifier.
    pub target: TargetId,
    /// Recorded evaluation outcome and causal metadata.
    pub status: NodeEvaluationStatus,
}

/// Complete structured explanation of a synchronous [`crate::Engine::evaluate`] call.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EvaluationExplanation {
    /// Requested logical target.
    pub requested_target: TargetId,
    /// Input snapshot revision evaluated.
    pub snapshot_revision: Revision,
    /// Monotonic request generation counter.
    pub generation: Generation,
    /// Reachable nodes considered, in deterministic topological order.
    pub reachable_order: Vec<NodeId>,
    /// Per-node evaluation outcomes.
    pub nodes: BTreeMap<NodeId, NodeEvaluation>,
    /// Number of registered computations actually invoked during this evaluation.
    pub executed_count: usize,
    /// Number of computation nodes satisfied by cache reuse during this evaluation.
    pub reused_count: usize,
    /// Number of incoming edges where change propagation stopped due to equivalent output.
    pub pruned_edge_count: usize,
}

impl EvaluationExplanation {
    /// Look up the evaluation explanation for a specific node.
    pub fn node_evaluation(&self, node: &NodeId) -> Option<&NodeEvaluation> {
        self.nodes.get(node)
    }

    /// Return all computation nodes that executed during this evaluation.
    pub fn executed_nodes(&self) -> Vec<&NodeId> {
        self.reachable_order
            .iter()
            .filter(|id| {
                matches!(
                    self.nodes[*id].status,
                    NodeEvaluationStatus::Executed { .. }
                )
            })
            .collect()
    }

    /// Return all computation nodes satisfied by reuse during this evaluation.
    pub fn reused_nodes(&self) -> Vec<&NodeId> {
        self.reachable_order
            .iter()
            .filter(|id| matches!(self.nodes[*id].status, NodeEvaluationStatus::Reused { .. }))
            .collect()
    }

    /// Return all pruned edges observed across all reachable nodes.
    pub fn pruned_edges(&self) -> Vec<(&NodeId, &PrunedEdge)> {
        let mut out = Vec::new();
        for id in &self.reachable_order {
            match &self.nodes[id].status {
                NodeEvaluationStatus::Reused { pruned_edges, .. }
                | NodeEvaluationStatus::Executed { pruned_edges, .. } => {
                    for edge in pruned_edges {
                        out.push((id, edge));
                    }
                }
                _ => {}
            }
        }
        out
    }
}

/// Result returned by a successful synchronous evaluation, pairing the output
/// value with its exact [`ArtifactId`], optional [`ComputationKey`], and full
/// [`EvaluationExplanation`].
#[derive(Clone, Debug)]
pub struct EvaluationReport<T = ValueEnvelope> {
    /// Computed or reused value.
    pub value: T,
    /// Exact artifact identity of `value`.
    pub artifact_id: ArtifactId,
    /// Effective equivalence digest of `value`.
    pub equivalence_digest: EquivalenceDigest,
    /// Semantic computation key (`None` when evaluating an input node directly).
    pub computation_key: Option<ComputationKey>,
    /// Full structured explanation covering every reachable node.
    pub explanation: EvaluationExplanation,
}
