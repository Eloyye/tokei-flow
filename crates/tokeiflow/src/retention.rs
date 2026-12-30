//! Common retention decisions for the resident and durable result tiers.

use std::collections::{BTreeMap, BTreeSet};

use crate::{ArtifactId, ComputationKey, DependencyEvidence, PortName};

pub(crate) struct Candidate<'a> {
    pub key: ComputationKey,
    pub artifact: ArtifactId,
    pub dependencies: &'a BTreeMap<PortName, DependencyEvidence>,
    pub protected: bool,
    pub bytes: u64,
    pub recent: u64,
}

// A dependency identifies the exact consumed artifact, not necessarily a unique
// producing key. Conservatively retain every matching producer. Iterative closure
// handles shared outputs and even cycles of equal-valued artifacts.
pub(crate) fn victims<'a>(
    entries: impl Iterator<Item = Candidate<'a>>,
    budget: u64,
) -> Vec<ComputationKey> {
    let mut by_artifact = BTreeMap::<_, Vec<_>>::new();
    let mut roots = Vec::new();
    let entries: Vec<_> = entries.collect();
    let mut total = entries
        .iter()
        .fold(0_u64, |sum, entry| sum.saturating_add(entry.bytes));
    if total <= budget {
        return Vec::new();
    }
    for (i, entry) in entries.iter().enumerate() {
        by_artifact.entry(entry.artifact).or_default().push(i);
        if entry.protected {
            roots.push(i);
        }
    }
    let mut protected = BTreeSet::new();
    while let Some(i) = roots.pop() {
        let entry = &entries[i];
        if protected.insert(entry.key) {
            for id in entry
                .dependencies
                .values()
                .filter_map(DependencyEvidence::artifact_id)
            {
                if let Some(keys) = by_artifact.remove(&id) {
                    roots.extend(keys);
                }
            }
        }
    }
    let mut eligible: Vec<_> = entries
        .iter()
        .filter(|e| !protected.contains(&e.key))
        .collect();
    eligible.sort_unstable_by_key(|e| (e.recent, e.key));
    let mut remove = Vec::new();
    for e in eligible {
        if total <= budget {
            break;
        }
        total -= e.bytes;
        remove.push(e.key);
    }
    remove
}
