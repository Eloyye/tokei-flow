//! Opt-in durable cache for validated results only. A store has one writer.
//! Clone its handle to inspect or change retention from the host.

mod codec;
#[cfg(unix)]
pub(crate) mod file;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::retention::{Candidate, victims};
use crate::{
    AttemptId, CatalogConflict, CatalogEntry, CatalogEntrySummary, CatalogSlot, ComputationKey,
    ContentDigest, Digest, EvidenceOrigin, FlowValue, NodeId, StorageIssue, ValueSchema,
    WorkspaceId,
};

const MAX_INDEX: u64 = 32 << 20;
const MAX_OBJECT: u64 = 64 << 20;
const MAGIC: &[u8] = b"tokeiflow-index-v1\n";

pub(crate) fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

pub(crate) fn digest(data: &[u8]) -> Digest {
    Digest::from_bytes(*blake3::hash(data).as_bytes())
}

/// Implement over an exclusively owned cache namespace. Operations are serialized
/// and synchronous. Do not call back into the engine. Bound reads to 32 MiB for
/// the index and 64 MiB per object. Only the index is mutable.
pub trait StorageAdapter: std::fmt::Debug + Send + Sync + 'static {
    /// Return the last committed snapshot, or none for a new namespace.
    fn load_index(&self) -> io::Result<Option<Vec<u8>>>;
    /// Atomically replace the snapshot. A crash must expose the old or new bytes.
    fn commit_index(&self, bytes: &[u8]) -> io::Result<()>;
    /// Durably install immutable bytes, repairing missing or broken copies.
    fn install(&self, id: Digest, bytes: &[u8]) -> io::Result<()>;
    /// Read an installed object. Report absence with `ErrorKind::NotFound`.
    fn read_object(&self, id: Digest) -> io::Result<Vec<u8>>;
    /// Remove abandoned staging files and objects outside the retained set.
    fn sweep(&self, keep: &BTreeSet<Digest>) -> io::Result<()>;
}

/// Metadata for one result, excluding its payload.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredResult {
    /// Producer, schema, output identity and input evidence.
    pub evidence: CatalogEntrySummary,
    /// Exact canonical content digest.
    pub content: ContentDigest,
    /// Checksum of the encoded object.
    pub object: Digest,
    /// Logical encoded payload size.
    pub bytes: u64,
    /// Monotonic access order.
    pub recent: u64,
    /// Persistent retention root.
    pub pinned: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    entries: BTreeMap<ComputationKey, StoredResult>,
    conflicts: BTreeMap<ComputationKey, CatalogConflict>,
}

impl Index {
    fn parse(raw: &[u8]) -> io::Result<Self> {
        let Some((checksum, body)) = raw.strip_prefix(MAGIC).and_then(|r| r.split_at_checked(32))
        else {
            return Err(invalid("unsupported storage format"));
        };
        if raw.len() as u64 > MAX_INDEX || digest(body).as_bytes() != checksum {
            return Err(invalid("invalid index checksum or length"));
        }
        let index: Self = serde_json::from_slice(body)?;
        for (key, row) in &index.entries {
            let e = &row.evidence;
            if e.computation_key != *key
                || e.workspace != e.origin_target.workspace
                || row.bytes > MAX_OBJECT
                || index.conflicts.contains_key(key)
            {
                return Err(invalid("invalid entry metadata"));
            }
        }
        if index.conflicts.iter().any(|(k, c)| k != &c.computation_key) {
            return Err(invalid("invalid conflict metadata"));
        }
        Ok(index)
    }

    fn encode(&self) -> io::Result<Vec<u8>> {
        let body = serde_json::to_vec(self)?;
        let bytes = [MAGIC, digest(&body).as_bytes(), &body].concat();
        if bytes.len() as u64 > MAX_INDEX {
            return Err(invalid("storage index too large"));
        }
        Ok(bytes)
    }

    fn next(&self) -> u64 {
        self.entries
            .values()
            .map(|r| r.recent)
            .max()
            .unwrap_or(0)
            .saturating_add(1)
    }
}

/// Diagnostic metadata. Sizes charge each retained key once, including aliases.
#[derive(Clone, Debug, Serialize)]
pub struct StorageInspection {
    /// All indexed results in key order.
    pub entries: Vec<StoredResult>,
    /// Disputed keys, excluded from eviction until explicitly invalidated.
    pub conflicts: Vec<CatalogConflict>,
    /// Keys with live leases.
    pub leased: Vec<ComputationKey>,
    /// Configured payload limit.
    pub budget: u64,
    /// Retained logical bytes.
    pub bytes: u64,
    /// Bytes over budget after protecting roots and dependencies.
    pub pressure: u64,
    /// Most recent 32 errors, with the affected key when known.
    pub issues: VecDeque<(Option<ComputationKey>, StorageIssue)>,
}

/// Handle to a durable result cache.
#[derive(Clone, Debug)]
pub struct Storage(Arc<Mutex<State>>);

#[derive(Debug)]
struct State {
    backend: Box<dyn StorageAdapter>,
    index: Index,
    codecs: BTreeMap<ValueSchema, codec::Codec>,
    budget: u64,
    leases: BTreeMap<ComputationKey, usize>,
    issues: VecDeque<(Option<ComputationKey>, StorageIssue)>,
}

impl State {
    fn issue(&mut self, key: Option<ComputationKey>, issue: StorageIssue) {
        if self.issues.len() == 32 {
            self.issues.pop_front();
        }
        self.issues.push_back((key, issue));
    }

    fn sweep(&mut self) {
        let keep = self.index.entries.values().map(|r| r.object).collect();
        if self.backend.sweep(&keep).is_err() {
            self.issue(None, StorageIssue::CleanupFailed);
        }
    }

    fn trim(&self, next: &mut Index) -> bool {
        let remove = victims(
            next.entries.iter().map(|(&key, r)| Candidate {
                key,
                artifact: r.evidence.artifact_id,
                dependencies: &r.evidence.dependencies,
                bytes: r.bytes,
                recent: r.recent,
                protected: r.pinned || self.leases.contains_key(&key),
            }),
            self.budget,
        );
        for key in &remove {
            next.entries.remove(key);
        }
        !remove.is_empty()
    }

    fn commit(&mut self, next: Index, cleanup: bool) -> io::Result<()> {
        let raw = next.encode()?;
        if let Err(err) = self.backend.commit_index(&raw) {
            // The rename may have succeeded before a sync error. Never sweep
            // against a possibly stale index on this path.
            if self
                .backend
                .load_index()
                .is_ok_and(|other| other.as_ref() == Some(&raw))
            {
                self.index = next;
            }
            self.issue(None, StorageIssue::WriteFailed);
            return Err(err);
        }
        self.index = next;
        if cleanup {
            self.sweep();
        }
        Ok(())
    }

    fn enforce(&mut self) -> io::Result<()> {
        let mut next = self.index.clone();
        if self.trim(&mut next) {
            self.commit(next, true)?;
        }
        Ok(())
    }

    fn decode(&self, row: &StoredResult) -> Result<CatalogEntry, StorageIssue> {
        let e = &row.evidence;
        let codec = self
            .codecs
            .get(&e.output_schema)
            .ok_or(StorageIssue::UnsupportedSchema)?;
        let bytes = self
            .backend
            .read_object(row.object)
            .map_err(|err| match err.kind() {
                io::ErrorKind::NotFound => StorageIssue::MissingObject,
                io::ErrorKind::InvalidData => StorageIssue::Corrupt,
                _ => StorageIssue::ReadFailed,
            })?;
        if bytes.len() as u64 != row.bytes || digest(&bytes) != row.object {
            return Err(StorageIssue::Corrupt);
        }
        let value = codec.decode(&bytes, &e.output_schema)?;
        if value.artifact_id() != e.artifact_id || value.content_digest() != row.content {
            return Err(StorageIssue::Corrupt);
        }
        Ok(CatalogEntry {
            computation_key: e.computation_key,
            computation_kind: e.computation_kind.clone(),
            computation_version: e.computation_version,
            workspace: e.workspace.clone(),
            origin_target: e.origin_target.clone(),
            attempt_id: AttemptId(0),
            equivalence_contract: e.equivalence_contract.clone(),
            equivalence_digest: e.equivalence_digest,
            dependencies: e.dependencies.clone(),
            value,
            origin: EvidenceOrigin::RestoredExternal,
        })
    }

    fn install(&mut self, entry: &CatalogEntry) -> Result<(), StorageIssue> {
        let codec = self
            .codecs
            .get(entry.value.schema())
            .ok_or(StorageIssue::UnsupportedSchema)?;
        let bytes = codec.encode(&entry.value)?;
        let object = digest(&bytes);
        self.backend
            .install(object, &bytes)
            .map_err(|_| StorageIssue::WriteFailed)?;
        let key = entry.computation_key;
        let row = StoredResult {
            evidence: entry.into(),
            content: entry.value.content_digest(),
            object,
            bytes: bytes.len() as u64,
            recent: self.index.next(),
            pinned: self.index.entries.get(&key).is_some_and(|r| r.pinned),
        };
        let mut next = self.index.clone();
        let replaced = next
            .entries
            .insert(key, row)
            .is_some_and(|old| old.object != object);
        let evicted = self.trim(&mut next);
        self.commit(next, replaced || evicted)
            .map_err(|_| StorageIssue::WriteFailed)
    }
}

impl Storage {
    /// Open an exclusive cache in `.tokeiflow` below a private, trusted directory.
    #[cfg(unix)]
    pub fn open(root: impl AsRef<std::path::Path>, budget: u64) -> io::Result<Self> {
        Self::with_adapter(file::Files::open(root.as_ref(), ".tokeiflow")?, budget)
    }

    /// Recover the last committed index and reconcile unreferenced objects.
    /// Payloads are checked lazily when requested.
    pub fn with_adapter(adapter: impl StorageAdapter, budget: u64) -> io::Result<Self> {
        let index = adapter
            .load_index()?
            .as_deref()
            .map(Index::parse)
            .transpose()?
            .unwrap_or_default();
        let mut state = State {
            backend: Box::new(adapter),
            index,
            budget,
            codecs: codec::defaults(),
            leases: BTreeMap::new(),
            issues: VecDeque::new(),
        };
        state.sweep();
        state.enforce()?;
        Ok(Self(Arc::new(Mutex::new(state))))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Opt in a host-defined value type using its versioned schema and Serde JSON.
    /// Both encode and decode must be deterministic and lossless.
    pub fn register_json<T: FlowValue + Serialize + DeserializeOwned>(&self) {
        self.lock()
            .codecs
            .insert(T::schema(), codec::Codec::json::<T>());
    }

    /// Inspect retention, conflicts and diagnostics without fetching any values.
    pub fn inspect(&self) -> StorageInspection {
        let state = self.lock();
        let bytes: u64 = state.index.entries.values().map(|r| r.bytes).sum();
        StorageInspection {
            entries: state.index.entries.values().cloned().collect(),
            conflicts: state.index.conflicts.values().cloned().collect(),
            leased: state.leases.keys().copied().collect(),
            budget: state.budget,
            bytes,
            pressure: bytes.saturating_sub(state.budget),
            issues: state.issues.clone(),
        }
    }

    /// Change the live byte budget and evict eligible entries immediately.
    pub fn set_budget(&self, bytes: u64) -> io::Result<()> {
        let mut state = self.lock();
        state.budget = bytes;
        state.enforce()
    }

    /// Persist or release a pin on a retained key and its dependency closure.
    pub fn set_pinned(&self, key: ComputationKey, pinned: bool) -> io::Result<()> {
        let mut state = self.lock();
        let mut next = state.index.clone();
        next.entries
            .get_mut(&key)
            .ok_or(io::ErrorKind::NotFound)?
            .pinned = pinned;
        let cleanup = state.trim(&mut next);
        state.commit(next, cleanup)
    }

    /// Exclude a key and its dependency closure from eviction until the guard drops.
    pub fn lease(&self, key: ComputationKey) -> Option<StorageLease> {
        let mut state = self.lock();
        if !state.index.entries.contains_key(&key) {
            return None;
        }
        *state.leases.entry(key).or_default() += 1;
        Some(StorageLease {
            storage: self.clone(),
            key,
        })
    }

    /// Explicitly discard a key or release a conflict, overriding retention.
    pub fn invalidate(&self, key: ComputationKey) -> io::Result<bool> {
        let mut state = self.lock();
        let mut next = state.index.clone();
        if next.entries.remove(&key).is_none() && next.conflicts.remove(&key).is_none() {
            return Ok(false);
        }
        state.commit(next, true)?;
        Ok(true)
    }

    pub(crate) fn invalidate_node(
        &self,
        workspace: &WorkspaceId,
        node: &NodeId,
    ) -> io::Result<BTreeSet<ComputationKey>> {
        let mut state = self.lock();
        let mut next = state.index.clone();
        let mut removed = BTreeSet::new();
        next.entries.retain(|key, r| {
            if &r.evidence.workspace == workspace && &r.evidence.origin_target.node == node {
                removed.insert(*key);
                return false;
            }
            true
        });
        if !removed.is_empty() {
            state.commit(next, true)?;
        }
        Ok(removed)
    }

    pub(crate) fn report(&self, key: ComputationKey, issue: StorageIssue) {
        self.lock().issue(Some(key), issue);
    }

    pub(crate) fn conflict(&self, key: ComputationKey) -> Option<CatalogConflict> {
        self.lock().index.conflicts.get(&key).cloned()
    }

    pub(crate) fn lookup(&self, key: ComputationKey) -> Result<Option<CatalogSlot>, StorageIssue> {
        let mut state = self.lock();
        if let Some(c) = state.index.conflicts.get(&key) {
            return Ok(Some(CatalogSlot::Conflicted(c.clone())));
        }
        let Some(row) = state.index.entries.get(&key) else {
            return Ok(None);
        };
        match state.decode(row) {
            Ok(entry) => Ok(Some(CatalogSlot::Validated(Box::new(entry)))),
            Err(issue) => {
                state.issue(Some(key), issue);
                Err(issue)
            }
        }
    }

    pub(crate) fn touch(&self, key: ComputationKey) {
        let mut state = self.lock();
        let recent = state.index.next();
        if state
            .index
            .entries
            .get(&key)
            .is_some_and(|r| r.recent < recent - 1)
        {
            let mut next = state.index.clone();
            if let Some(row) = next.entries.get_mut(&key) {
                row.recent = recent;
            }
            let _ = state.commit(next, false);
        }
    }

    pub(crate) fn record(&self, entry: &CatalogEntry) -> Result<(), CatalogConflict> {
        let mut state = self.lock();
        let key = entry.computation_key;
        state.check_conflict(entry)?;
        // Host imports can lack current lineage. Check them for conflicts,
        // but only local executions and verified backend results may populate this tier.
        if entry.origin != EvidenceOrigin::RestoredExternal
            && let Err(issue) = state.install(entry)
        {
            state.issue(Some(key), issue);
        }
        Ok(())
    }

    pub(crate) fn quarantine(&self, conflict: &CatalogConflict) {
        self.lock().quarantine(conflict);
    }
}

impl State {
    fn check_conflict(&mut self, entry: &CatalogEntry) -> Result<(), CatalogConflict> {
        let key = entry.computation_key;
        if let Some(c) = self.index.conflicts.get(&key) {
            return Err(c.clone());
        }
        if let Some(old) = self.index.entries.get(&key)
            && old.content != entry.value.content_digest()
        {
            let conflict = CatalogConflict {
                computation_key: key,
                existing_artifact: old.evidence.artifact_id,
                existing_origin: EvidenceOrigin::RestoredExternal,
                observed_artifact: entry.value.artifact_id(),
                observed_origin: entry.origin,
            };
            self.quarantine(&conflict);
            return Err(conflict);
        }
        Ok(())
    }

    fn quarantine(&mut self, conflict: &CatalogConflict) {
        let key = conflict.computation_key;
        let mut next = self.index.clone();
        next.entries.remove(&key);
        next.conflicts.insert(key, conflict.clone());
        if self.commit(next.clone(), true).is_err() {
            // Even when the device fails, fail closed for this live session.
            self.index = next;
        }
    }
}

/// Live eviction protection. Multiple simultaneous leases are reference counted.
#[derive(Debug)]
pub struct StorageLease {
    storage: Storage,
    key: ComputationKey,
}

impl Drop for StorageLease {
    fn drop(&mut self) {
        let mut state = self.storage.lock();
        if let Some(count) = state.leases.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                state.leases.remove(&self.key);
                let _ = state.enforce();
            }
        }
    }
}
