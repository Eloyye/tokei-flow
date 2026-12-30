//! Typed error diagnostics for graph validation, identity encoding, and evaluation.

use thiserror::Error;

use crate::explain::BlockReason;
use crate::id::{
    ArtifactId, AttemptId, ComputationKey, ComputationKind, NodeId, PortName, WorkspaceId,
};
use crate::input::FailureInfo;
use crate::value::ValueSchema;

/// Why a floating-point value could not be encoded canonically.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum FloatIssue {
    /// IEEE-754 `NaN` values are non-reflexive and have ambiguous payloads.
    Nan,
}

impl std::fmt::Display for FloatIssue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Nan => f.write_str("IEEE-754 NaN is not a valid canonical value"),
        }
    }
}

/// Errors produced when validating identifiers or computing canonical identities.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum IdentityError {
    /// A floating-point value could not be encoded under canonical rules.
    #[error("non-canonical float value: {issue}")]
    AmbiguousFloat {
        /// Specific floating-point issue encountered.
        issue: FloatIssue,
    },

    /// An identifier (node ID, port name, computation kind, workspace, or schema) was invalid.
    #[error("invalid {kind} identifier {value:?}: {reason}")]
    InvalidIdentifier {
        /// The category of identifier that failed validation.
        kind: String,
        /// The rejected string value.
        value: String,
        /// Why the value was rejected.
        reason: String,
    },

    /// A registered custom canonicalizer failed while normalizing a value.
    #[error("canonicalizer {contract_id:?} failed: {message}")]
    CanonicalizationFailed {
        /// Identifier of the equivalence contract whose canonicalizer failed.
        contract_id: String,
        /// Actionable failure reason.
        message: String,
    },
}

/// Errors returned while constructing or validating a [`crate::DependencyGraph`].
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum GraphError {
    /// A directed cycle was found in the dependency graph.
    #[error("dependency cycle detected: {}", format_cycle_path(path))]
    CycleDetected {
        /// Ordered cycle path starting and ending on the repeated node.
        path: Vec<NodeId>,
    },

    /// A node bound one of its ports to an upstream node that does not exist in the graph.
    #[error(
        "node '{consumer}' port '{port}' references missing upstream node '{missing_upstream}'"
    )]
    DanglingDependency {
        /// Consumer node containing the invalid binding.
        consumer: NodeId,
        /// Port name carrying the invalid binding.
        port: PortName,
        /// Upstream node identifier that was not found.
        missing_upstream: NodeId,
    },

    /// Two nodes were registered with the same [`NodeId`].
    #[error("duplicate node identifier '{node}'")]
    DuplicateNode {
        /// Conflicting node identifier.
        node: NodeId,
    },

    /// Two computation definitions were registered with the same [`ComputationKind`].
    #[error("duplicate computation definition kind '{kind}'")]
    DuplicateComputationKind {
        /// Conflicting computation kind.
        kind: ComputationKind,
    },

    /// A computation definition declared two input ports with the same name.
    #[error("computation '{computation}' declares duplicate input port '{port}'")]
    DuplicatePort {
        /// Computation containing the duplicate port.
        computation: ComputationKind,
        /// Conflicting port name.
        port: PortName,
    },

    /// A node configured the same input port more than once.
    #[error("node '{node}' has duplicate bindings for port '{port}'")]
    DuplicateBinding {
        /// Consumer node containing the duplicate binding.
        node: NodeId,
        /// Repeated port name.
        port: PortName,
    },

    /// A typed computation closure returns a different schema from its declaration.
    #[error(
        "computation '{computation}' declares output schema '{expected}', but returns '{actual}'"
    )]
    IncompatibleOutputSchema {
        /// Computation definition kind.
        computation: ComputationKind,
        /// Declared output schema.
        expected: Box<ValueSchema>,
        /// Schema returned by the closure.
        actual: Box<ValueSchema>,
    },

    /// An external computation disabled result retention, which would discard purchased work.
    #[error("external computation '{computation}' must retain its results")]
    ExternalResultNotRetained {
        /// Computation definition kind.
        computation: ComputationKind,
    },

    /// A computation node referenced a [`ComputationKind`] that was not registered.
    #[error("node '{node}' references unregistered computation kind '{kind}'")]
    UnknownComputationKind {
        /// Node referencing the unknown computation.
        node: NodeId,
        /// Unregistered computation kind.
        kind: ComputationKind,
    },

    /// A computation node did not bind a required input port.
    #[error("node '{node}' (computation '{computation}') is missing required input port '{port}'")]
    MissingRequiredPort {
        /// Node missing the binding.
        node: NodeId,
        /// Computation definition kind.
        computation: ComputationKind,
        /// Required port that was left unbound.
        port: PortName,
    },

    /// A computation node supplied a binding for a port not declared on its computation definition.
    #[error("node '{node}' binds undeclared port '{port}' on computation '{computation}'")]
    UnknownPort {
        /// Node containing the unknown port binding.
        node: NodeId,
        /// Computation definition kind.
        computation: ComputationKind,
        /// Undeclared port name.
        port: PortName,
    },

    /// An upstream node's output schema does not match the consumer port's declared input schema.
    #[error(
        "node '{consumer}' port '{port}' expects schema '{expected}', but upstream produces '{actual}'"
    )]
    IncompatiblePortSchema {
        /// Consumer node.
        consumer: NodeId,
        /// Port whose schema did not match.
        port: PortName,
        /// Expected schema declared on the port.
        expected: Box<ValueSchema>,
        /// Actual schema produced by the bound upstream node.
        actual: Box<ValueSchema>,
    },

    /// A required port was explicitly configured as intentionally absent.
    #[error("node '{node}' required port '{port}' cannot be configured as intentionally absent")]
    RequiredPortCannotBeAbsent {
        /// Node containing the invalid absence binding.
        node: NodeId,
        /// Required port that cannot be absent.
        port: PortName,
    },

    /// A consumer node attempted to depend on an upstream node in a different workspace.
    #[error(
        "node '{consumer}' in workspace '{consumer_workspace}' cannot depend on '{upstream}' in workspace '{upstream_workspace}'"
    )]
    CrossWorkspaceDependency {
        /// Consumer node.
        consumer: NodeId,
        /// Consumer workspace.
        consumer_workspace: WorkspaceId,
        /// Upstream node.
        upstream: NodeId,
        /// Upstream workspace.
        upstream_workspace: WorkspaceId,
    },

    /// A node parameter failed validation or canonical encoding.
    #[error("invalid parameter '{key}' on node '{node}': {reason}")]
    InvalidParameter {
        /// Node carrying the invalid parameter.
        node: NodeId,
        /// Parameter key.
        key: String,
        /// Reason the parameter was rejected.
        reason: String,
    },

    /// A schema descriptor was malformed.
    #[error("invalid schema '{name}': {reason}")]
    InvalidSchema {
        /// Schema name.
        name: String,
        /// Reason the schema was rejected.
        reason: String,
    },

    /// An underlying identifier or canonicalization error occurred during graph construction.
    #[error(transparent)]
    Identity(#[from] IdentityError),
}

/// Errors returned by user-registered computation functions during evaluation.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum ComputationError {
    /// A computation tried to read a port that was not provided in the invocation.
    #[error("missing input port '{0}'")]
    MissingPort(PortName),

    /// A computation requested a Rust type that did not match the port's actual value.
    #[error("port '{port}' expected Rust type '{expected}', but value has schema '{actual}'")]
    PortTypeMismatch {
        /// Port name being read.
        port: PortName,
        /// Expected Rust type name.
        expected: &'static str,
        /// Actual runtime schema on the value.
        actual: ValueSchema,
    },

    /// A computation tried to read a parameter that was not provided on the node.
    #[error("missing parameter '{0}'")]
    MissingParameter(String),

    /// A parameter could not be downcast to the requested Rust type.
    #[error("parameter '{key}' expected Rust type '{expected}', but value has schema '{actual}'")]
    ParameterTypeMismatch {
        /// Parameter key.
        key: String,
        /// Expected Rust type name.
        expected: &'static str,
        /// Actual runtime schema on the parameter value.
        actual: ValueSchema,
    },

    /// The registered algorithm itself failed with a domain error.
    #[error("computation failed [{code}]: {message}")]
    ExecutionFailed {
        /// Stable machine-readable failure code.
        code: String,
        /// Human-readable diagnostic message.
        message: String,
    },

    /// The registered algorithm reported an explicitly safe temporary failure
    /// eligible for bounded automatic retries (RFC 0001 §5, Q42).
    #[error("temporary computation failure [{code}]: {message}")]
    TemporaryFailure {
        /// Stable machine-readable temporary failure code.
        code: String,
        /// Human-readable diagnostic message.
        message: String,
    },

    /// Cooperative cancellation observed by the computation while executing.
    #[error("computation cancelled")]
    Cancelled,

    /// Canonical encoding failed for a value produced by the computation.
    #[error(transparent)]
    Identity(#[from] IdentityError),
}

impl ComputationError {
    /// Construct a non-retryable domain execution failure with a machine-readable code and message.
    pub fn execution_failed(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::ExecutionFailed {
            code: code.into(),
            message: message.into(),
        }
    }

    /// Construct an explicitly retryable temporary failure with a machine-readable code and message.
    pub fn temporary_failure(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::TemporaryFailure {
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Errors returned by [`crate::Engine`] operations (input updates, planning, evaluation, inspection).
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum EvalError {
    /// Failed to commit a requested durable invalidation.
    #[error("could not invalidate persistent cache entries")]
    StorageInvalidation,

    /// The requested node ID does not exist in the graph.
    #[error("unknown node '{node}'")]
    UnknownNode {
        /// Node ID that was not found.
        node: NodeId,
    },

    /// Attempted to update input state on a computation node instead of an input node.
    #[error("node '{node}' is a computation node, not an input node")]
    NotAnInputNode {
        /// Node ID that is not an authoritative input.
        node: NodeId,
    },

    /// An input value's schema did not match the input node's declared schema.
    #[error("input '{node}' expects schema '{expected}', got '{actual}'")]
    InputSchemaMismatch {
        /// Input node ID.
        node: NodeId,
        /// Declared schema of the input node.
        expected: Box<ValueSchema>,
        /// Schema of the supplied value.
        actual: Box<ValueSchema>,
    },

    /// A computation returned a value whose schema did not match its declared output schema.
    #[error("computation '{node}' declared output schema '{expected}', but returned '{actual}'")]
    OutputSchemaMismatch {
        /// Computation node ID.
        node: NodeId,
        /// Declared output schema.
        expected: Box<ValueSchema>,
        /// Actual schema returned by the computation.
        actual: Box<ValueSchema>,
    },

    /// A typed evaluation helper could not downcast the output to the requested Rust type.
    #[error(
        "output of node '{node}' has schema '{actual_schema}', which does not match requested type '{expected_type}' ('{expected_schema}')"
    )]
    TypeMismatch {
        /// Target node ID.
        node: NodeId,
        /// Rust type name requested by the caller.
        expected_type: String,
        /// Schema of the requested Rust type.
        expected_schema: Box<ValueSchema>,
        /// Actual schema produced by the node.
        actual_schema: Box<ValueSchema>,
    },

    /// A target could not be evaluated because it or an upstream dependency is blocked.
    #[error("evaluation of '{node}' is blocked ({} reason(s))", reasons.len())]
    Blocked {
        /// Target node ID that could not complete.
        node: NodeId,
        /// Structured reasons explaining why evaluation was blocked.
        reasons: Vec<BlockReason>,
    },

    /// No unique execution attempt identifier remains in the supplied catalog.
    #[error("execution attempt identifiers exhausted")]
    AttemptIdExhausted,

    /// A registered computation failed during execution.
    #[error("computation '{node}' failed on attempt {attempt_id}: {failure}")]
    ComputationFailed {
        /// Node whose computation failed.
        node: NodeId,
        /// Unique execution attempt identifier.
        attempt_id: AttemptId,
        /// Structured failure information.
        failure: FailureInfo,
    },

    /// Conflicting outputs were observed for the exact same deterministic computation key.
    #[error(
        "conflicting evidence for node '{node}' key {computation_key}: existing artifact {existing_artifact} differs from observed artifact {observed_artifact}"
    )]
    ConflictingEvidence {
        /// Node where the conflict was detected.
        node: NodeId,
        /// Computation key whose outputs conflicted.
        computation_key: ComputationKey,
        /// Previously validated artifact ID for this key.
        existing_artifact: ArtifactId,
        /// Newly observed or restored artifact ID that disagreed.
        observed_artifact: ArtifactId,
    },

    /// Underlying identity or canonicalization error.
    #[error(transparent)]
    Identity(#[from] IdentityError),
}

/// Errors returned by interactive [`crate::Coordinator`] operations.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CoordinatorError {
    /// Underlying graph, input, schema, or evaluation error.
    #[error(transparent)]
    Eval(#[from] EvalError),

    /// Bounded work queue is at capacity and rejected new admission (RFC 0001 §5, Q43).
    #[error("coordinator work queue saturated (queued {queued} / capacity {capacity})")]
    QueueSaturated {
        /// Configured maximum queue capacity.
        capacity: usize,
        /// Number of currently queued items.
        queued: usize,
    },

    /// Request was cancelled or superseded before completing.
    #[error("request for target '{target}' was cancelled or superseded")]
    RequestCancelled {
        /// Target node identifier.
        target: NodeId,
    },

    /// Blocking request wait exceeded the caller's timeout.
    #[error("request for target '{target}' timed out")]
    RequestTimedOut {
        /// Target node identifier.
        target: NodeId,
    },

    /// Coordinator has been shut down and no longer accepts work.
    #[error("coordinator has shut down")]
    Shutdown,

    /// Host execution adapter rejected job submission.
    #[error("execution adapter rejected job: {message}")]
    ExecutorRejected {
        /// Reason reported by the execution adapter.
        message: String,
    },

    /// Coordinator configuration contained invalid bounds.
    #[error("invalid coordinator configuration: {message}")]
    InvalidConfig {
        /// Explanation of the invalid setting.
        message: String,
    },

    /// Operation attempted on a transient preview scope that was already committed or discarded.
    #[error("transient scope {scope_id} is already closed")]
    TransientScopeClosed {
        /// Closed transient scope identifier.
        scope_id: crate::id::TransientScopeId,
    },
}

fn format_cycle_path(path: &[NodeId]) -> String {
    path.iter()
        .map(NodeId::as_str)
        .collect::<Vec<_>>()
        .join(" -> ")
}
