//! TokeiFlow — embeddable incremental computation engine for interactive video analysis.
//!
//! M1 delivers the standalone, language-independent Rust computation core:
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
pub mod computation;
pub mod decision;
pub mod engine;
pub mod error;
pub mod explain;
pub mod graph;
pub mod id;
pub mod input;
pub mod value;

pub use catalog::{
    Catalog, CatalogConflict, CatalogEntry, CatalogEntrySummary, CatalogInsertOutcome,
    CatalogInspection, CatalogSlot, DependencyEvidence, EvidenceOrigin,
};
pub use computation::{
    CachePolicy, ComputationBuilder, ComputationDefinition, ComputationFn, Invocation, Parameters,
    PortKind, PortSpec, ResolvedPortValue, Scope,
};
pub use engine::{Engine, TargetProvenance, exact_dependency_evidence};
pub use error::{ComputationError, EvalError, FloatIssue, GraphError, IdentityError};
pub use explain::{
    BlockReason, EvalOptions, EvaluationExplanation, EvaluationReport, ForceMode, InputChange,
    MissReason, NodeEvaluation, NodeEvaluationStatus, NodePlan, NodePlanStatus, Plan, PlanOutcome,
    PrunedEdge, ReconsiderationReason, ReuseSource,
};
pub use graph::{
    ComputationNode, DefinitionSummary, DependencyGraph, EdgeSummary, GraphBuilder,
    GraphInspection, GraphNode, InputNode, InputNodeBuilder, NodeBuilder, NodeRoleSummary,
    NodeSummary, PortBinding, PortSummary, TypedNodeRef,
};
pub use id::{
    ArtifactId, AttemptId, ComputationKey, ComputationKind, ContentDigest, Digest,
    EquivalenceDigest, Generation, NodeId, PlanId, PortName, Revision, Selection, SemanticVersion,
    TargetId, WorkspaceId,
};
pub use input::{FailureInfo, InputSnapshot, InputState, InputStateKind, UnavailabilityReason};
pub use value::{
    ByteBlob, CanonicalEncoder, Canonicalizer, DynamicValue, EquivalenceContract,
    EquivalenceContractDescriptor, FlowValue, KEY_ENCODING_VERSION, TypedCanonicalizer,
    VALUE_ENCODING_VERSION, ValueEnvelope, ValueSchema,
};
