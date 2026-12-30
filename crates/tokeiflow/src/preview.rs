//! Bounded, separate in-memory provisional preview cache (RFC 0001 §5).
//!
//! Provisional preview artifacts NEVER enter the authoritative [`crate::Catalog`].
//! This cache is strictly bounded with deterministic recency-based eviction and
//! full compatibility verification before reuse.

use std::collections::BTreeMap;

use crate::catalog::DependencyEvidence;
use crate::computation::{ComputationDefinition, Scope};
use crate::graph::ComputationNode;
use crate::id::{
    ArtifactId, AttemptId, ComputationKey, ComputationKind, EquivalenceDigest, NodeId, PortName,
    SemanticVersion, WorkspaceId,
};
use crate::value::{EquivalenceContractDescriptor, ValueEnvelope, ValueSchema};

/// Validated provisional preview entry stored separately from the authoritative catalog.
#[derive(Clone, Debug)]
pub(crate) struct PreviewEntry {
    pub(crate) provisional_key: ComputationKey,
    pub(crate) workspace: WorkspaceId,
    pub(crate) node: NodeId,
    pub(crate) computation_kind: ComputationKind,
    pub(crate) computation_version: SemanticVersion,
    pub(crate) scope: Scope,
    pub(crate) attempt_id: AttemptId,
    pub(crate) value: ValueEnvelope,
    pub(crate) equivalence_contract: EquivalenceContractDescriptor,
    pub(crate) equivalence_digest: EquivalenceDigest,
    pub(crate) dependencies: BTreeMap<PortName, DependencyEvidence>,
    pub(crate) last_access_tick: u64,
}

/// Serializable summary of one entry in the bounded provisional preview cache.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PreviewEntrySummary {
    /// Domain-separated provisional computation key.
    pub provisional_key: ComputationKey,
    /// Owning workspace.
    pub workspace: WorkspaceId,
    /// Target node that produced this preview.
    pub node: NodeId,
    /// Computation kind.
    pub computation_kind: ComputationKind,
    /// Semantic algorithm version.
    pub computation_version: SemanticVersion,
    /// Producing attempt ID.
    pub attempt_id: AttemptId,
    /// Exact artifact identity of the provisional output.
    pub artifact_id: ArtifactId,
    /// Output value schema.
    pub output_schema: ValueSchema,
    /// Recorded actual inputs used to compute this preview.
    pub dependencies: BTreeMap<PortName, DependencyEvidence>,
}

/// Structured inspection snapshot of the bounded provisional preview cache.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PreviewCacheInspection {
    /// Configured maximum entries.
    pub capacity: usize,
    /// Currently retained provisional entries.
    pub entry_count: usize,
    /// Cumulative number of LRU evictions performed.
    pub eviction_count: u64,
    /// Retained entries in deterministic key order.
    pub entries: Vec<PreviewEntrySummary>,
}

/// Separate, bounded recency-evicting cache for provisional preview artifacts.
#[derive(Clone, Debug)]
pub(crate) struct PreviewCache {
    capacity: usize,
    access_tick: u64,
    eviction_count: u64,
    entries: BTreeMap<ComputationKey, PreviewEntry>,
}

impl PreviewCache {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            access_tick: 0,
            eviction_count: 0,
            entries: BTreeMap::new(),
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.access_tick = self.access_tick.saturating_add(1);
        self.access_tick
    }

    /// Read-only compatibility lookup without mutating recency order.
    pub(crate) fn peek_compatible(
        &self,
        provisional_key: &ComputationKey,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        actual_deps: &BTreeMap<PortName, DependencyEvidence>,
    ) -> Option<PreviewEntry> {
        let entry = self.entries.get(provisional_key)?;
        if Self::is_compatible(entry, comp, def, actual_deps) {
            Some(entry.clone())
        } else {
            None
        }
    }

    fn is_compatible(
        entry: &PreviewEntry,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        actual_deps: &BTreeMap<PortName, DependencyEvidence>,
    ) -> bool {
        entry.workspace == comp.workspace
            && entry.computation_kind == comp.computation
            && entry.computation_version == def.version()
            && entry.scope == comp.scope
            && entry.value.schema() == def.output_schema()
            && entry.equivalence_contract == def.equivalence().descriptor()
            && entry.dependencies.len() == actual_deps.len()
            && entry.dependencies.iter().all(|(port, recorded)| {
                actual_deps
                    .get(port)
                    .is_some_and(|cur| recorded.effective_matches(cur))
            })
    }

    /// Look up a compatible provisional entry, verifying workspace, kind, version,
    /// scope, output schema, equivalence contract, and all actual dependency bindings.
    pub(crate) fn lookup_compatible(
        &mut self,
        provisional_key: &ComputationKey,
        comp: &ComputationNode,
        def: &ComputationDefinition,
        actual_deps: &BTreeMap<PortName, DependencyEvidence>,
    ) -> Option<PreviewEntry> {
        let tick = self.next_tick();
        let entry = self.entries.get_mut(provisional_key)?;
        if !Self::is_compatible(entry, comp, def, actual_deps) {
            return None;
        }
        entry.last_access_tick = tick;
        Some(entry.clone())
    }

    /// Insert a provisional preview entry, evicting the least-recently-used entry if full.
    pub(crate) fn insert(&mut self, mut entry: PreviewEntry) {
        if self.capacity == 0 {
            return;
        }
        let tick = self.next_tick();
        entry.last_access_tick = tick;
        let key = entry.provisional_key;
        if !self.entries.contains_key(&key)
            && self.entries.len() >= self.capacity
            && let Some(evict_key) = self
                .entries
                .iter()
                .min_by_key(|(k, v)| (v.last_access_tick, **k))
                .map(|(k, _)| *k)
        {
            self.entries.remove(&evict_key);
            self.eviction_count = self.eviction_count.saturating_add(1);
        }
        self.entries.insert(key, entry);
    }

    /// Remove preview entries owned by `node` or depending on `node`.
    pub(crate) fn invalidate_involving(&mut self, node: &NodeId) -> usize {
        let before = self.entries.len();
        self.entries.retain(|_, entry| {
            if &entry.node == node {
                return false;
            }
            !entry.dependencies.values().any(|dep| match dep {
                DependencyEvidence::Available {
                    upstream: Some(up), ..
                } => up == node,
                _ => false,
            })
        });
        before - self.entries.len()
    }

    /// Clear all provisional preview entries.
    pub(crate) fn clear(&mut self) {
        self.entries.clear();
    }

    /// Produce a structured inspection snapshot without exposing payload data.
    pub(crate) fn inspect(&self) -> PreviewCacheInspection {
        let entries = self
            .entries
            .values()
            .map(|entry| PreviewEntrySummary {
                provisional_key: entry.provisional_key,
                workspace: entry.workspace.clone(),
                node: entry.node.clone(),
                computation_kind: entry.computation_kind.clone(),
                computation_version: entry.computation_version,
                attempt_id: entry.attempt_id,
                artifact_id: entry.value.artifact_id(),
                output_schema: entry.value.schema().clone(),
                dependencies: entry.dependencies.clone(),
            })
            .collect();
        PreviewCacheInspection {
            capacity: self.capacity,
            entry_count: self.entries.len(),
            eviction_count: self.eviction_count,
            entries,
        }
    }
}
