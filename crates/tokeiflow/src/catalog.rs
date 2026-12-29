//! In-memory computation result catalog with provenance and conflict quarantine.
//!
//! The [`Catalog`] retains validated immutable outputs keyed by [`ComputationKey`]
//! (supporting repeated requests, historical reuse after undo/redo, and sharing
//! across compatible targets) while quarantining disputed keys when two distinct
//! outputs are observed for the same deterministic [`ComputationKey`] (M0-Q2).

use std::collections::{BTreeMap, BTreeSet};

use crate::decision::{ConflictCheckResult, check_evidence_conflict};
use crate::id::{
    ArtifactId, AttemptId, ComputationKey, ComputationKind, ContentDigest, EquivalenceDigest,
    NodeId, PortName, SemanticVersion, TargetId, WorkspaceId,
};
use crate::input::InputStateKind;
use crate::value::{EquivalenceContractDescriptor, ValueEnvelope, ValueSchema};

/// How a piece of evidence entered the in-memory catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum EvidenceOrigin {
    /// Produced by executing a registered computation inside this engine.
    Computed,
    /// Supplied externally (for example, restored from a serialized representation).
    RestoredExternal,
}

/// Recorded dependency provenance for a single port of a cached computation.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum DependencyEvidence {
    /// Port consumed a concrete available artifact.
    Available {
        /// Upstream node that supplied this input (when recorded from graph evaluation).
        upstream: Option<NodeId>,
        /// Exact artifact identity of the consumed input value.
        artifact_id: ArtifactId,
        /// Exact content digest of the consumed input value.
        content_digest: ContentDigest,
        /// Effective equivalence digest under the upstream's declared contract.
        equivalence_digest: EquivalenceDigest,
        /// Equivalence contract governing `equivalence_digest`.
        equivalence_contract: EquivalenceContractDescriptor,
    },
    /// Optional port was explicitly declared intentionally absent.
    IntentionallyAbsent,
}

impl DependencyEvidence {
    /// Return the corresponding [`InputStateKind`].
    pub const fn state_kind(&self) -> InputStateKind {
        match self {
            Self::Available { .. } => InputStateKind::Available,
            Self::IntentionallyAbsent => InputStateKind::IntentionallyAbsent,
        }
    }

    /// Return the exact [`ArtifactId`], if available.
    pub const fn artifact_id(&self) -> Option<ArtifactId> {
        match self {
            Self::Available { artifact_id, .. } => Some(*artifact_id),
            Self::IntentionallyAbsent => None,
        }
    }

    /// Return the effective [`EquivalenceDigest`], if available.
    pub const fn equivalence_digest(&self) -> Option<EquivalenceDigest> {
        match self {
            Self::Available {
                equivalence_digest, ..
            } => Some(*equivalence_digest),
            Self::IntentionallyAbsent => None,
        }
    }

    /// True if both dependency evidences represent the exact same effective input
    /// for cache compatibility purposes.
    pub fn effective_matches(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::IntentionallyAbsent, Self::IntentionallyAbsent) => true,
            (
                Self::Available {
                    equivalence_digest: a_eq,
                    equivalence_contract: a_ct,
                    artifact_id: a_artifact,
                    content_digest: a_content,
                    ..
                },
                Self::Available {
                    equivalence_digest: b_eq,
                    equivalence_contract: b_ct,
                    artifact_id: b_artifact,
                    content_digest: b_content,
                    ..
                },
            ) => {
                // Only a versioned canonicalizer may equate different exact representations.
                a_eq == b_eq
                    && a_ct == b_ct
                    && (!a_ct.is_exact || (a_artifact == b_artifact && a_content == b_content))
            }
            _ => false,
        }
    }
}

/// Validated immutable computation result stored in the in-memory [`Catalog`].
#[derive(Clone, Debug)]
pub struct CatalogEntry {
    /// Semantic computation key under which this entry is indexed.
    pub computation_key: ComputationKey,
    /// Owning workspace (prevents cross-workspace reuse).
    pub workspace: WorkspaceId,
    /// Registered computation kind.
    pub computation_kind: ComputationKind,
    /// Semantic algorithm version.
    pub computation_version: SemanticVersion,
    /// Logical target that originally produced this entry.
    pub origin_target: TargetId,
    /// Execution attempt that produced this entry (`AttemptId(0)` for externally restored evidence).
    pub attempt_id: AttemptId,
    /// Validated immutable output payload, schema, and exact [`ArtifactId`].
    pub value: ValueEnvelope,
    /// Output equivalence contract declared by the producer.
    pub equivalence_contract: EquivalenceContractDescriptor,
    /// Output equivalence digest under `equivalence_contract`.
    pub equivalence_digest: EquivalenceDigest,
    /// Recorded dependency evidence for every declared input port.
    pub dependencies: BTreeMap<PortName, DependencyEvidence>,
    /// Whether this entry was locally computed or externally restored.
    pub origin: EvidenceOrigin,
}

/// Disputed evidence quarantined when two differing exact outputs share a [`ComputationKey`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CatalogConflict {
    /// Disputed computation key.
    pub computation_key: ComputationKey,
    /// Previously validated artifact identity.
    pub existing_artifact: ArtifactId,
    /// Origin of the previously validated artifact.
    pub existing_origin: EvidenceOrigin,
    /// Newly observed artifact identity whose exact content differed.
    pub observed_artifact: ArtifactId,
    /// Origin of the conflicting artifact.
    pub observed_origin: EvidenceOrigin,
}

/// State of a single [`ComputationKey`] slot inside the [`Catalog`].
#[derive(Clone, Debug)]
pub enum CatalogSlot {
    /// Validated, consistent entry eligible for compatibility checks.
    Validated(Box<CatalogEntry>),
    /// Quarantined due to conflicting outputs observed for the same deterministic key.
    Conflicted(CatalogConflict),
}

/// Outcome of inserting validated evidence into the [`Catalog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogInsertOutcome {
    /// New validated entry inserted.
    Inserted,
    /// Entry for this key already existed with identical exact content.
    AlreadyConsistent,
}

/// In-memory catalog retaining validated computation results and quarantined conflicts.
#[derive(Clone, Debug, Default)]
pub struct Catalog {
    version: u64,
    entries: BTreeMap<ComputationKey, CatalogSlot>,
    // Only validated slots own artifacts. Several distinct keys can share one output.
    artifacts: BTreeMap<ArtifactId, BTreeSet<ComputationKey>>,
    last_attempt: u64,
}

impl Catalog {
    /// Create an empty in-memory catalog.
    pub fn new() -> Self {
        Self::default()
    }

    /// Monotonic version bumped whenever the catalog changes.
    pub const fn version(&self) -> u64 {
        self.version
    }

    /// Total number of indexed computation keys (validated + conflicted).
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True if no entries are stored.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Look up a slot by [`ComputationKey`].
    pub fn get(&self, key: &ComputationKey) -> Option<&CatalogSlot> {
        self.entries.get(key)
    }

    /// Look up a validated payload by its exact [`ArtifactId`].
    pub fn get_artifact(&self, id: &ArtifactId) -> Option<&ValueEnvelope> {
        let key = self.artifacts.get(id)?.first()?;
        match self.entries.get(key)? {
            CatalogSlot::Validated(entry) => Some(&entry.value),
            CatalogSlot::Conflicted(_) => None,
        }
    }

    fn unlink_artifact(&mut self, id: ArtifactId, key: &ComputationKey) {
        if let Some(keys) = self.artifacts.get_mut(&id) {
            keys.remove(key);
            if keys.is_empty() {
                self.artifacts.remove(&id);
            }
        }
    }

    // Attempts survive removal of evidence, including failures and forced executions
    // that did not insert a new slot. Allocating an ID does not change plan evidence.
    pub(crate) fn allocate_attempt(&mut self) -> Option<AttemptId> {
        self.last_attempt = self.last_attempt.checked_add(1)?;
        Some(AttemptId(self.last_attempt))
    }

    /// Repair incompatible metadata only when local execution confirms the exact payload.
    /// A different payload still goes through normal conflict quarantine.
    pub(crate) fn record_recomputed(
        &mut self,
        entry: CatalogEntry,
        repair: bool,
    ) -> Result<(), CatalogConflict> {
        if repair
            && let Some(CatalogSlot::Validated(previous)) =
                self.entries.get_mut(&entry.computation_key)
            && previous.value.content_digest() == entry.value.content_digest()
        {
            **previous = entry;
            self.version = self.version.saturating_add(1);
            return Ok(());
        }
        self.record(entry).map(|_| ())
    }

    /// Record a validated [`CatalogEntry`].
    ///
    /// If an entry already exists for the same [`ComputationKey`] with a DIFFERENT
    /// exact [`ContentDigest`], the existing evidence is NOT silently overwritten;
    /// instead, the key is quarantined as [`CatalogSlot::Conflicted`] and the
    /// [`CatalogConflict`] is returned.
    pub fn record(&mut self, entry: CatalogEntry) -> Result<CatalogInsertOutcome, CatalogConflict> {
        let key = entry.computation_key;
        self.last_attempt = self.last_attempt.max(entry.attempt_id.0);
        match self.entries.get(&key) {
            None => {
                self.artifacts
                    .entry(entry.value.artifact_id())
                    .or_default()
                    .insert(key);
                self.entries
                    .insert(key, CatalogSlot::Validated(Box::new(entry)));
                self.version = self.version.saturating_add(1);
                Ok(CatalogInsertOutcome::Inserted)
            }
            Some(CatalogSlot::Validated(existing)) => {
                let exact_matches = existing.value.content_digest() == entry.value.content_digest();
                match check_evidence_conflict(true, exact_matches) {
                    ConflictCheckResult::Consistent => Ok(CatalogInsertOutcome::AlreadyConsistent),
                    ConflictCheckResult::Conflict => {
                        let conflict = CatalogConflict {
                            computation_key: key,
                            existing_artifact: existing.value.artifact_id(),
                            existing_origin: existing.origin,
                            observed_artifact: entry.value.artifact_id(),
                            observed_origin: entry.origin,
                        };
                        self.unlink_artifact(conflict.existing_artifact, &key);
                        self.entries
                            .insert(key, CatalogSlot::Conflicted(conflict.clone()));
                        self.version = self.version.saturating_add(1);
                        Err(conflict)
                    }
                    ConflictCheckResult::DistinctKeys => unreachable!("key matched lookup"),
                }
            }
            Some(CatalogSlot::Conflicted(conflict)) => Err(conflict.clone()),
        }
    }

    /// Remove a single key (validated or conflicted) from the catalog.
    pub fn invalidate_key(&mut self, key: &ComputationKey) -> bool {
        if let Some(slot) = self.entries.remove(key) {
            if let CatalogSlot::Validated(entry) = slot {
                self.unlink_artifact(entry.value.artifact_id(), key);
            }
            self.version = self.version.saturating_add(1);
            true
        } else {
            false
        }
    }

    /// Remove all validated entries originally produced by `node`.
    pub fn invalidate_node(&mut self, node: &NodeId) -> usize {
        let mut discarded = Vec::new();
        self.entries.retain(|key, slot| {
            if let CatalogSlot::Validated(entry) = slot
                && &entry.origin_target.node == node
            {
                discarded.push((entry.value.artifact_id(), *key));
                return false;
            }
            true
        });
        let removed = discarded.len();
        for (id, key) in discarded {
            self.unlink_artifact(id, &key);
        }
        if removed > 0 {
            self.version = self.version.saturating_add(1);
        }
        removed
    }

    /// Clear all cached entries and conflicts.
    pub fn clear(&mut self) {
        if !self.entries.is_empty() || !self.artifacts.is_empty() {
            self.entries.clear();
            self.artifacts.clear();
            self.version = self.version.saturating_add(1);
        }
    }

    /// Produce a structured, serializable inspection snapshot of the catalog
    /// without exposing raw payload contents.
    pub fn inspect(&self) -> CatalogInspection {
        let mut validated = Vec::new();
        let mut conflicts = Vec::new();
        for slot in self.entries.values() {
            match slot {
                CatalogSlot::Validated(entry) => {
                    validated.push(CatalogEntrySummary {
                        computation_key: entry.computation_key,
                        workspace: entry.workspace.clone(),
                        computation_kind: entry.computation_kind.clone(),
                        computation_version: entry.computation_version,
                        origin_target: entry.origin_target.clone(),
                        attempt_id: entry.attempt_id,
                        artifact_id: entry.value.artifact_id(),
                        output_schema: entry.value.schema().clone(),
                        equivalence_contract: entry.equivalence_contract.clone(),
                        equivalence_digest: entry.equivalence_digest,
                        origin: entry.origin,
                        dependencies: entry.dependencies.clone(),
                    });
                }
                CatalogSlot::Conflicted(conflict) => {
                    conflicts.push(conflict.clone());
                }
            }
        }
        CatalogInspection {
            version: self.version,
            validated_count: validated.len(),
            conflict_count: conflicts.len(),
            validated,
            conflicts,
        }
    }
}

/// Structured, serializable summary of a validated [`CatalogEntry`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CatalogEntrySummary {
    /// Semantic computation key.
    pub computation_key: ComputationKey,
    /// Owning workspace.
    pub workspace: WorkspaceId,
    /// Computation kind.
    pub computation_kind: ComputationKind,
    /// Semantic algorithm version.
    pub computation_version: SemanticVersion,
    /// Target that originally produced this entry.
    pub origin_target: TargetId,
    /// Producing attempt ID.
    pub attempt_id: AttemptId,
    /// Exact artifact ID of the output.
    pub artifact_id: ArtifactId,
    /// Output schema.
    pub output_schema: ValueSchema,
    /// Declared equivalence contract.
    pub equivalence_contract: EquivalenceContractDescriptor,
    /// Effective equivalence digest.
    pub equivalence_digest: EquivalenceDigest,
    /// How this entry entered the catalog.
    pub origin: EvidenceOrigin,
    /// Recorded input dependencies.
    pub dependencies: BTreeMap<PortName, DependencyEvidence>,
}

/// Structured, serializable inspection snapshot of the [`Catalog`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CatalogInspection {
    /// Current catalog version.
    pub version: u64,
    /// Number of validated entries.
    pub validated_count: usize,
    /// Number of quarantined conflicts.
    pub conflict_count: usize,
    /// Summaries of all validated entries in deterministic key order.
    pub validated: Vec<CatalogEntrySummary>,
    /// All quarantined conflicts in deterministic key order.
    pub conflicts: Vec<CatalogConflict>,
}
