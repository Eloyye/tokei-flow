//! Four-state input availability model and authoritative input snapshots.
//!
//! TokeiFlow preserves a strict distinction between:
//! - [`InputState::Available`]: Validated value is present.
//! - [`InputState::IntentionallyAbsent`]: Explicit, versioned decision to omit an optional input.
//! - [`InputState::Unavailable`]: Requested input is missing or still pending upstream work.
//! - [`InputState::Failed`]: Authoritative input or upstream computation failed.
//!
//! Unavailable and failed inputs NEVER silently collapse into `IntentionallyAbsent`
//! (RFC 0001 §4.1, Q24).

use std::collections::BTreeMap;
use std::fmt;

use crate::error::IdentityError;
use crate::id::{NodeId, Revision};
use crate::value::{FlowValue, ValueEnvelope};

/// Structured reason explaining why a requested input is currently unavailable.
///
/// Designed to extend cleanly to provisional inputs in M3 without changing M1's
/// strict-read blocking semantics.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum UnavailabilityReason {
    /// The authoritative input has never been supplied yet.
    NotProvided,
    /// Upstream work is pending (for example, a desired player solve is still running).
    Pending {
        /// Optional opaque identifier of the desired upstream version or state.
        desired: Option<String>,
    },
    /// Application-declared unavailability with an explicit code and description.
    Custom {
        /// Stable machine-readable reason code.
        code: String,
        /// Human-readable context.
        detail: String,
    },
}

impl fmt::Display for UnavailabilityReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotProvided => f.write_str("input has not been provided"),
            Self::Pending { desired: Some(d) } => write!(f, "pending desired state '{d}'"),
            Self::Pending { desired: None } => f.write_str("pending upstream work"),
            Self::Custom { code, detail } => write!(f, "{code}: {detail}"),
        }
    }
}

/// Structured failure information propagated across failed inputs or computations.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FailureInfo {
    /// Machine-readable failure category or error code.
    pub code: String,
    /// Diagnostic message (must avoid leaking secrets or sensitive raw media).
    pub message: String,
    /// Whether this failure is explicitly declared as a safe temporary error eligible
    /// for bounded automatic retry (default `false`; RFC 0001 §5, Q42).
    #[cfg_attr(feature = "serde", serde(default))]
    pub retryable: bool,
}

impl FailureInfo {
    /// Construct a new non-retryable [`FailureInfo`].
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable: false,
        }
    }

    /// Construct an explicitly retryable temporary [`FailureInfo`].
    pub fn retryable(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable: true,
        }
    }
}

impl fmt::Display for FailureInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}

/// Foundational four-state availability representation for authoritative inputs
/// and resolved dependency ports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputState<T = ValueEnvelope> {
    /// Validated value is present and current.
    Available(T),
    /// Explicit, versioned choice that this optional input is absent.
    ///
    /// Valid only for optional ports. Participates distinctly in [`crate::ComputationKey`].
    IntentionallyAbsent,
    /// Requested input is not yet available (missing or pending).
    ///
    /// Blocks strict evaluation; never silently coerced to [`Self::IntentionallyAbsent`].
    Unavailable(UnavailabilityReason),
    /// Input or upstream computation failed.
    ///
    /// Blocks strict evaluation; preserves the failure until inputs change or retried.
    Failed(FailureInfo),
}

impl InputState<ValueEnvelope> {
    /// Convenience constructor wrapping a typed [`FlowValue`] into [`InputState::Available`].
    pub fn available<T: FlowValue>(value: T) -> Result<Self, IdentityError> {
        Ok(Self::Available(ValueEnvelope::new(value)?))
    }

    /// Convenience constructor for a pending input with an optional desired state descriptor.
    pub fn pending(desired: Option<impl Into<String>>) -> Self {
        Self::Unavailable(UnavailabilityReason::Pending {
            desired: desired.map(Into::into),
        })
    }

    /// Convenience constructor for a failed input.
    pub fn failed(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Failed(FailureInfo::new(code, message))
    }

    /// Discriminant summary suitable for serialization and structured explanations.
    pub fn kind(&self) -> InputStateKind {
        match self {
            Self::Available(_) => InputStateKind::Available,
            Self::IntentionallyAbsent => InputStateKind::IntentionallyAbsent,
            Self::Unavailable(_) => InputStateKind::Unavailable,
            Self::Failed(_) => InputStateKind::Failed,
        }
    }
}

/// Lightweight, serializable tag for an [`InputState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum InputStateKind {
    /// Input value is available.
    Available,
    /// Optional input is intentionally absent.
    IntentionallyAbsent,
    /// Input is requested but unavailable/pending.
    Unavailable,
    /// Input failed.
    Failed,
}

/// Immutable view of authoritative input states at a specific [`Revision`].
#[derive(Clone, Debug)]
pub struct InputSnapshot {
    revision: Revision,
    values: BTreeMap<NodeId, InputState<ValueEnvelope>>,
}

impl InputSnapshot {
    /// Create an empty snapshot at revision 0.
    pub(crate) fn new(values: BTreeMap<NodeId, InputState<ValueEnvelope>>) -> Self {
        Self {
            revision: Revision(0),
            values,
        }
    }

    /// Monotonic revision of this snapshot.
    pub const fn revision(&self) -> Revision {
        self.revision
    }

    /// Look up the current [`InputState`] of an input node.
    pub fn get(&self, node: &NodeId) -> Option<&InputState<ValueEnvelope>> {
        self.values.get(node)
    }

    /// Iterate over all input nodes and their states in deterministic [`NodeId`] order.
    pub fn iter(&self) -> impl Iterator<Item = (&NodeId, &InputState<ValueEnvelope>)> {
        self.values.iter()
    }

    /// Update a single input node's state and advance the snapshot revision.
    pub(crate) fn update(&mut self, node: NodeId, state: InputState<ValueEnvelope>) -> Revision {
        self.values.insert(node, state);
        self.revision = self.revision.next();
        self.revision
    }
}
