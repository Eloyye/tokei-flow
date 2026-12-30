//! Strongly typed, persistent-ready identities and metadata handles.
//!
//! TokeiFlow separates logical targets, request revisions/generations,
//! semantic computation keys, execution attempts, output artifacts, and plan
//! identities (RFC 0001 §5):
//!
//! - [`TargetId`]: What logical result the consumer is viewing (workspace, node, selection).
//! - [`Revision`] / [`Generation`]: Monotonic request/edit ordering metadata (never part of semantic keys).
//! - [`ComputationKey`]: Semantic identity of an operation and its actual inputs, parameters, and versions.
//! - [`AttemptId`]: Unique identity of one execution try (never part of semantic keys).
//! - [`ArtifactId`]: Exact content and schema identity of a validated output (distinct from [`ComputationKey`]).
//! - [`PlanId`]: Deterministic identity of a side-effect-free evaluation plan.

use std::fmt;

use crate::error::IdentityError;

/// Validate that a semantic identifier string is non-empty and free of control characters.
pub(crate) fn validate_identifier(kind: &str, value: &str) -> Result<(), IdentityError> {
    if value.trim().is_empty() {
        return Err(IdentityError::InvalidIdentifier {
            kind: kind.to_owned(),
            value: value.to_owned(),
            reason: "identifier must not be empty or whitespace-only".to_owned(),
        });
    }
    if value.chars().any(char::is_control) {
        return Err(IdentityError::InvalidIdentifier {
            kind: kind.to_owned(),
            value: value.to_owned(),
            reason: "identifier must not contain control characters".to_owned(),
        });
    }
    Ok(())
}

macro_rules! string_id {
    ($(#[$meta:meta])* $name:ident, $kind:literal) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
        pub struct $name(String);

        impl $name {
            /// Construct a validated identifier.
            pub fn new(value: impl Into<String>) -> Result<Self, IdentityError> {
                let s = value.into();
                validate_identifier($kind, &s)?;
                Ok(Self(s))
            }

            /// Return the underlying string slice.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_owned())
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }
    };
}

string_id!(
    /// Logical workspace isolation boundary.
    ///
    /// Dependencies and cached results cannot silently cross workspaces.
    WorkspaceId,
    "workspace"
);

impl Default for WorkspaceId {
    fn default() -> Self {
        Self("default".to_owned())
    }
}

string_id!(
    /// Stable identifier of a registered computation definition (e.g. `"ball_flight"`).
    ComputationKind,
    "computation_kind"
);

string_id!(
    /// Named typed input port on a computation definition (e.g. `"court_mapping"`).
    PortName,
    "port_name"
);

string_id!(
    /// Unique identifier of an input or computation node within a [`crate::DependencyGraph`].
    NodeId,
    "node"
);

string_id!(
    /// Logical selection parameterizing a computation instance (e.g. `"global"`, `"segment:145"`).
    Selection,
    "selection"
);

impl Default for Selection {
    fn default() -> Self {
        Self("default".to_owned())
    }
}

/// Developer-controlled semantic version for computation definitions, schemas, and contracts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SemanticVersion {
    /// Breaking semantic change.
    pub major: u32,
    /// Backwards-compatible functional change.
    pub minor: u32,
    /// Bug fix or non-breaking refinement.
    pub patch: u32,
}

impl SemanticVersion {
    /// Construct a semantic version `major.minor.patch`.
    pub const fn new(major: u32, minor: u32, patch: u32) -> Self {
        Self {
            major,
            minor,
            patch,
        }
    }
}

impl Default for SemanticVersion {
    fn default() -> Self {
        Self::new(1, 0, 0)
    }
}

impl fmt::Display for SemanticVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

/// Logical result target requested by a consumer.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TargetId {
    /// Owning workspace.
    pub workspace: WorkspaceId,
    /// Node identifier in the dependency graph.
    pub node: NodeId,
    /// Logical selection (e.g., match-wide or a specific play segment).
    pub selection: Selection,
}

impl TargetId {
    /// Construct a target in the specified workspace for a node and selection.
    pub fn new(
        workspace: impl Into<WorkspaceId>,
        node: impl Into<NodeId>,
        selection: impl Into<Selection>,
    ) -> Self {
        Self {
            workspace: workspace.into(),
            node: node.into(),
            selection: selection.into(),
        }
    }
}

impl fmt::Display for TargetId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.workspace, self.node, self.selection)
    }
}

/// Monotonic input snapshot revision number.
///
/// Tracks the ordering of authoritative input mutations within an engine.
/// Never participates in [`ComputationKey`], allowing undo to recover
/// historical results.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Revision(pub u64);

impl Revision {
    /// Return the next monotonic revision number.
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// Underlying numeric counter.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Revision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "rev:{}", self.0)
    }
}

/// Monotonic request generation counter (advances even on undo).
///
/// Exposed in M1 metadata to preserve a clean boundary for M3 interactive
/// publication authority without introducing async coordination prematurely.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Generation(pub u64);

impl Generation {
    /// Return the next monotonic generation counter.
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// Underlying numeric counter.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Generation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "gen:{}", self.0)
    }
}

/// Unique identifier for a single execution attempt of a computation.
///
/// Retrying or forcing recomputation allocates a new [`AttemptId`].
/// Never participates in [`ComputationKey`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct AttemptId(pub u64);

impl AttemptId {
    /// Underlying numeric counter.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for AttemptId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "attempt:{}", self.0)
    }
}

/// Session epoch paired with [`Generation`] to isolate publication authority
/// across coordinator restarts or workspace session resets (RFC 0001 §5).
///
/// Never participates in [`ComputationKey`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SessionEpoch(pub u64);

impl Default for SessionEpoch {
    fn default() -> Self {
        Self(1)
    }
}

impl SessionEpoch {
    /// Return the next monotonic session epoch.
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// Underlying numeric counter.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for SessionEpoch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "epoch:{}", self.0)
    }
}

/// Unique identifier for one reactive consumer subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SubscriptionId(pub u64);

impl SubscriptionId {
    /// Underlying numeric counter.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for SubscriptionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sub:{}", self.0)
    }
}

/// Unique identifier for one synchronous or asynchronous evaluation request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RequestId(pub u64);

impl RequestId {
    /// Underlying numeric counter.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "req:{}", self.0)
    }
}

string_id!(
    /// Named execution pool identifier for isolating worker concurrency and queues (M6, Q43).
    PoolId,
    "pool"
);

impl Default for PoolId {
    fn default() -> Self {
        Self("default".to_owned())
    }
}

/// Unique identifier for an isolated transient edit/preview scope (M6, Q37, A17).
///
/// Transient scopes layer temporary input overrides over committed inputs without
/// mutating authoritative snapshots or writing to persistent storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TransientScopeId(pub u64);

impl TransientScopeId {
    /// Underlying numeric counter.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for TransientScopeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "transient:{}", self.0)
    }
}

/// Unique identifier for a bounded speculative prefetch request (M6, Q41, A17).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PrefetchId(pub u64);

impl PrefetchId {
    /// Underlying numeric counter.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for PrefetchId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "prefetch:{}", self.0)
    }
}

string_id!(
    /// Registered external execution backend, such as one cloud provider account (M7, Q51).
    BackendId,
    "backend"
);

string_id!(
    /// Versioned rules an external backend must satisfy to produce a computation (M7, Q51).
    ///
    /// The profile is part of the [`ComputationKey`]. Two backends offering the same profile
    /// are declared interchangeable by the host; different profiles never share results.
    ExecutionProfile,
    "execution_profile"
);

string_id!(
    /// Identifier a provider assigned to one accepted remote job (M7, Q48).
    RemoteJobId,
    "remote_job"
);

/// Fixed-size 256-bit persistent cryptographic digest (BLAKE3).
///
/// Immune to process-local hash randomization and platform endianness
/// variations, suitable for cross-language interfaces and future persistence.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Digest([u8; 32]);

impl Digest {
    /// Wrap a raw 32-byte BLAKE3 digest.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Borrow the underlying 32 bytes.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Format the full 64-character lowercase hex representation.
    pub fn to_hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(64);
        for &byte in &self.0 {
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
        out
    }

    /// Short 12-hex-character prefix for compact diagnostics.
    pub fn short_hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(12);
        for &byte in &self.0[..6] {
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
        out
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Digest({})", self.short_hex())
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for Digest {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_hex())
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Digest {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let hex = String::deserialize(deserializer)?;
        if hex.len() != 64 {
            return Err(serde::de::Error::custom("digest hex must be 64 characters"));
        }
        let mut bytes = [0u8; 32];
        for (i, chunk) in hex.as_bytes().as_chunks::<2>().0.iter().enumerate() {
            let hi = hex_nibble(chunk[0]).ok_or_else(|| serde::de::Error::custom("invalid hex"))?;
            let lo = hex_nibble(chunk[1]).ok_or_else(|| serde::de::Error::custom("invalid hex"))?;
            bytes[i] = (hi << 4) | lo;
        }
        Ok(Self(bytes))
    }
}

#[cfg(feature = "serde")]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

macro_rules! digest_newtype {
    ($(#[$meta:meta])* $name:ident, $prefix:literal) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
        pub struct $name(Digest);

        impl $name {
            /// Wrap a domain-separated [`Digest`].
            pub const fn from_digest(digest: Digest) -> Self {
                Self(digest)
            }

            /// Access the underlying [`Digest`].
            pub const fn digest(&self) -> Digest {
                self.0
            }

            /// Access the raw 32-byte array.
            pub const fn as_bytes(&self) -> &[u8; 32] {
                self.0.as_bytes()
            }

            /// Full 64-character lowercase hex representation.
            pub fn to_hex(&self) -> String {
                self.0.to_hex()
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", stringify!($name), self.0.short_hex())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}:{}", $prefix, self.0.short_hex())
            }
        }
    };
}

digest_newtype!(
    /// Exact canonical content digest of an input or output payload and its schema.
    ContentDigest,
    "content"
);

digest_newtype!(
    /// Equivalence digest under an explicitly declared [`crate::EquivalenceContract`].
    ///
    /// Under [`crate::EquivalenceContract::Exact`], this corresponds directly to the
    /// exact [`ContentDigest`]. Under a versioned custom canonicalizer, it identifies
    /// the canonicalized comparison class tagged with the contract identifier and version.
    EquivalenceDigest,
    "equiv"
);

digest_newtype!(
    /// Semantic identity of a computation invocation.
    ///
    /// Computed from: encoding version, computation kind, algorithm version,
    /// output schema, equivalence contract, semantic scope, canonically ordered
    /// named input states/digests, and canonically ordered parameters.
    ///
    /// Explicitly excludes [`Revision`], [`Generation`], [`AttemptId`],
    /// timestamps, file paths, and memory addresses.
    ComputationKey,
    "key"
);

digest_newtype!(
    /// Exact content-and-schema identity of a validated output artifact.
    ///
    /// Deliberately distinct from [`ComputationKey`]: two executions or a fresh
    /// versus disk-restored representation sharing a [`ComputationKey`] can
    /// carry distinct [`ArtifactId`]s if their exact payloads differ (M0-Q2).
    ArtifactId,
    "artifact"
);

digest_newtype!(
    /// Deterministic identity of a reviewed, side-effect-free [`crate::Plan`].
    PlanId,
    "plan"
);

digest_newtype!(
    /// Identity of one immutable external execution proposal (M7, A11).
    ///
    /// Covers the exact work, backend revision, estimates, input revision and expiry. An
    /// approval names this identity, so any change to the proposal needs a new approval.
    ProposalId,
    "proposal"
);

digest_newtype!(
    /// Identity of one external submission, assigned before the provider is contacted (M7, A12).
    ///
    /// Providers receive it as the idempotency token. Each authorized dispatch gets a new one,
    /// so an explicit retry can never be confused with the submission it replaces.
    SubmissionId,
    "submission"
);
