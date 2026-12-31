//! TokeiFlow — embeddable incremental and interactive computation engine for video analysis.
//!
//! `tokeiflow` provides the standalone, safe-Rust (`unsafe_code = "forbid"`) computation core:
//! - Explicit computation definitions with semantic versions, named typed ports,
//!   parameters, scope, caching policy, and equivalence contracts.
//! - Validated directed acyclic [`DependencyGraph`] backed by `petgraph` with
//!   deterministic topological ordering and actionable error diagnostics.
//! - Exact persistent identities ([`ComputationKey`], [`ArtifactId`], [`PlanId`])
//!   using domain-separated BLAKE3 canonical encoding, with explicit opt-in
//!   versioned canonicalization ([`EquivalenceContract::Canonicalized`]).
//! - Four-state input availability ([`InputState`]: `Available`,
//!   `IntentionallyAbsent`, `Unavailable`, `Failed`).
//! - Side-effect-free [`Engine::plan`] and demand-driven synchronous
//!   [`Engine::evaluate`] with change pruning, historical reuse, conflict
//!   quarantine, and structured typed explanations.
//! - Interactive [`Coordinator`] with concurrent host workers, reactive subscriptions,
//!   `Future` requests, generation-guarded publication, opt-in provisional previews,
//!   named execution pools, dynamic priorities with aging, isolated transient preview
//!   scopes, and bounded speculative prefetch.
//! - Optional durable result storage (`storage` feature), temporal coverage planning
//!   and assembly ([`temporal`]), authorized external execution ([`ExternalCoordinator`]),
//!   and provenance snapshots and profiling ([`ProvenanceSnapshot`], [`ProfileReport`]).
//!
//! # Quick Example
//!
//! ```
//! use tokeiflow::{
//!     ComputationDefinition, Engine, GraphBuilder, NodeBuilder, SemanticVersion,
//! };
//!
//! let mut builder = GraphBuilder::new();
//! let a = builder.add_input_with_value("A", 5_i64)?;
//! let b = builder.add_input_with_value("B", 10_i64)?;
//!
//! builder.register_computation(
//!     ComputationDefinition::builder::<i64>("double", SemanticVersion::new(1, 0, 0))
//!         .input::<i64>("x")
//!         .build(|inv| Ok(*inv.get::<i64>("x")? * 2))?,
//! );
//! builder.register_computation(
//!     ComputationDefinition::builder::<i64>("add_five", SemanticVersion::new(1, 0, 0))
//!         .input::<i64>("x")
//!         .build(|inv| Ok(*inv.get::<i64>("x")? + 5))?,
//! );
//! builder.register_computation(
//!     ComputationDefinition::builder::<i64>("sum", SemanticVersion::new(1, 0, 0))
//!         .input::<i64>("lhs")
//!         .input::<i64>("rhs")
//!         .build(|inv| Ok(*inv.get::<i64>("lhs")? + *inv.get::<i64>("rhs")?))?,
//! );
//!
//! let c = builder.add_typed_node::<i64>(NodeBuilder::new("C", "double").bind_ref("x", &a));
//! let d = builder.add_typed_node::<i64>(NodeBuilder::new("D", "add_five").bind_ref("x", &b));
//! let e = builder.add_typed_node::<i64>(
//!     NodeBuilder::new("E", "sum")
//!         .bind_ref("lhs", &c)
//!         .bind_ref("rhs", &d),
//! );
//!
//! let mut engine = Engine::new(builder.build()?);
//! let first = engine.evaluate_typed(&e)?;
//! assert_eq!(first.value, 25);
//! assert_eq!(first.explanation.executed_count, 3);
//!
//! engine.set_typed_input(&a, 7)?;
//! let second = engine.evaluate_typed(&e)?;
//! assert_eq!(second.value, 29);
//! assert_eq!(second.explanation.executed_count, 2); // C and E; D reused
//!
//! engine.set_typed_input(&a, 5)?;
//! let restored = engine.evaluate_typed(&e)?;
//! assert_eq!(restored.value, 25);
//! assert_eq!(restored.explanation.executed_count, 0); // Historical reuse!
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

pub mod catalog;
pub mod clock;
pub mod computation;
pub mod coordinator;
pub mod decision;
pub mod engine;
pub mod error;
pub mod executor;
pub mod explain;
pub mod external;
pub mod graph;
pub mod id;
pub mod input;
pub mod policy;
pub mod preview;
pub mod profile;
mod retention;
pub mod snapshot;
#[cfg(feature = "storage")]
pub mod storage;
#[cfg(feature = "storage")]
pub use storage::{Storage, StorageAdapter, StorageInspection, StorageLease};
pub mod temporal;
pub mod value;

pub use catalog::{
    Catalog, CatalogConflict, CatalogEntry, CatalogEntrySummary, CatalogInsertOutcome,
    CatalogInspection, CatalogSlot, DependencyEvidence, EvidenceOrigin,
};
pub use clock::{Clock, ExpiryClock, ManualClock, SystemClock};
pub use computation::{
    CachePolicy, ComputationBuilder, ComputationDefinition, ComputationFn,
    InteractiveComputationFn, Invocation, Parameters, PortKind, PortSpec, ResolvedPortValue, Scope,
};
pub use coordinator::{
    ActualInputRef, CleanVerification, Coordinator, CoordinatorEvent, DesiredInput, EventKind,
    Freshness, NextEventFuture, PoolInspection, PrefetchReceipt, PrefetchStatus, ProvisionalInfo,
    ProvisionalReason, RequestHandle, RequestOptions, SchedulerInspection, StrictReadStatus,
    Subscription, TargetSnapshot, TargetSnapshotMetadata, TransientScope, WorkStatus,
};
pub use decision::{DispatchAuthDecision, ObligationPhase, PrefetchAuthDecision};
pub use engine::{Engine, TargetProvenance, exact_dependency_evidence};
pub use error::{
    ComputationError, CoordinatorError, EvalError, FloatIssue, GraphError, IdentityError,
};
pub use executor::{
    CancellationToken, CompletionSink, ExecutionAdapter, ExecutionContext, ExecutionJob,
    ExecutionOutcome, ManualExecutor, PendingJobInfo, ProgressReporter, ThreadPoolExecutor,
};
pub use explain::{
    BlockReason, EvalOptions, EvaluationExplanation, EvaluationReport, ExternalStatus, ForceMode,
    InputChange, MissReason, NodeEvaluation, NodeEvaluationStatus, NodePlan, NodePlanStatus, Plan,
    PlanOutcome, PrunedEdge, ReconsiderationReason, ReuseSource, StorageIssue,
};
#[cfg(all(feature = "storage", unix))]
pub use external::FileJournal;
pub use external::{
    Approval, BackendCapabilities, CancelReply, CostEstimate, DispatchAuthority, ExclusionReason,
    ExternalBackend, ExternalCoordinator, ExternalDelivery, ExternalError, ExternalInspection,
    ExternalProposal, ExternalReport, ExternalWork, HostResolution, JobLookup, JobState,
    JournalAdapter, LeavePolicy, MemoryJournal, ObligationRecord, ProposalExclusion, ProposalItem,
    ProposalOptions, ReconcileIssue, ResourceEstimate, SubmissionUpdate, SubmitReply,
};
pub use graph::{
    ComputationNode, DefinitionSummary, DependencyGraph, EdgeSummary, GraphBuilder,
    GraphInspection, GraphNode, InputNode, InputNodeBuilder, NodeBuilder, NodeRoleSummary,
    NodeSummary, PortBinding, PortSummary, TypedNodeRef,
};
pub use id::{
    ArtifactId, AttemptId, BackendId, ComputationKey, ComputationKind, ContentDigest, Digest,
    EquivalenceDigest, ExecutionProfile, Generation, NodeId, PlanId, PoolId, PortName, PrefetchId,
    ProposalId, RemoteJobId, RequestId, Revision, Selection, SemanticVersion, SessionEpoch,
    SubmissionId, SubscriptionId, TargetId, TransientScopeId, WorkspaceId,
};
pub use input::{FailureInfo, InputSnapshot, InputState, InputStateKind, UnavailabilityReason};
pub use policy::{
    CoordinatorConfig, ExecutionPolicy, NodePolicy, PoolConfig, PreviewPolicy, PreviewRule,
    Priority, ReadMode, RetryPolicy, SupersessionPolicy,
};
pub use preview::{PreviewCacheInspection, PreviewEntrySummary};
pub use profile::{NodeProfile, ProfileReport};
pub use snapshot::{
    ChangeCause, NodeComparison, NodeOutcome, NodeRecord, ProvenanceSnapshot, ResultRecord,
    ResultStatus, SnapshotComparison,
};
pub use value::{
    ByteBlob, CanonicalEncoder, Canonicalizer, DynamicValue, EquivalenceContract,
    EquivalenceContractDescriptor, FlowValue, KEY_ENCODING_VERSION, TypedCanonicalizer,
    VALUE_ENCODING_VERSION, ValueEnvelope, ValueSchema,
};
