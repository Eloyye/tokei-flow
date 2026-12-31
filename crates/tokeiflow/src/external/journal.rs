//! Durable ownership of external submissions, separate from disposable result caches (A12).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::types::ObligationRecord;
use crate::id::SubmissionId;

/// Durable store for submission records, implemented by the host or by [`FileJournal`].
///
/// Exactly one open journal may own a set of records. Calls are serialized. They run while
/// TokeiFlow holds its submission lock, so an implementation must not call back into it.
pub trait JournalAdapter: fmt::Debug + Send + Sync + 'static {
    /// Return every committed record.
    fn load(&self) -> io::Result<Vec<ObligationRecord>>;

    /// Atomically and durably upsert `changed` and delete `removed`.
    ///
    /// On success the change must survive a crash. A submission is sent to a provider only after
    /// this returns `Ok`. After an error the previous or the new state may be present.
    fn commit(&self, changed: &[ObligationRecord], removed: &[SubmissionId]) -> io::Result<()>;
}

/// Volatile journal for tests and simulations. Clones share records, so a "restarted"
/// coordinator can be opened from a clone. It does not survive the process.
#[derive(Clone, Debug, Default)]
pub struct MemoryJournal {
    records: Arc<Mutex<BTreeMap<SubmissionId, ObligationRecord>>>,
}

impl MemoryJournal {
    /// Create an empty journal.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<SubmissionId, ObligationRecord>> {
        self.records.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl JournalAdapter for MemoryJournal {
    fn load(&self) -> io::Result<Vec<ObligationRecord>> {
        Ok(self.lock().values().cloned().collect())
    }

    fn commit(&self, changed: &[ObligationRecord], removed: &[SubmissionId]) -> io::Result<()> {
        apply(&mut self.lock(), changed, removed);
        Ok(())
    }
}

fn apply(
    records: &mut BTreeMap<SubmissionId, ObligationRecord>,
    changed: &[ObligationRecord],
    removed: &[SubmissionId],
) {
    for id in removed {
        records.remove(id);
    }
    for record in changed {
        records.insert(record.submission, record.clone());
    }
}

/// Local journal in `.tokeiflow-journal`, next to but independent of the result cache.
///
/// Each commit atomically replaces one checksummed snapshot. An unreadable or altered journal
/// fails to open. It is never reset, because that would forget running paid work.
#[cfg(all(feature = "storage", unix))]
#[derive(Debug)]
pub struct FileJournal {
    files: crate::storage::file::Files,
    records: Mutex<BTreeMap<SubmissionId, ObligationRecord>>,
}

#[cfg(all(feature = "storage", unix))]
mod file {
    use std::collections::BTreeMap;
    use std::io;
    use std::path::Path;
    use std::sync::{Mutex, PoisonError};

    use serde::{Deserialize, Serialize};

    use super::{FileJournal, JournalAdapter, ObligationRecord, apply};
    use crate::id::SubmissionId;
    use crate::storage::{digest, file::Files, invalid};

    const MAGIC: &[u8] = b"tokeiflow-journal-v1\n";
    const NAME: &str = "journal";
    const MAX_JOURNAL: u64 = 32 << 20;

    #[derive(Serialize)]
    struct Body<'a> {
        submissions: Vec<&'a ObligationRecord>,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct OwnedBody {
        submissions: Vec<ObligationRecord>,
    }

    fn parse(raw: &[u8]) -> io::Result<Vec<ObligationRecord>> {
        let Some((checksum, body)) = raw.strip_prefix(MAGIC).and_then(|r| r.split_at_checked(32))
        else {
            return Err(invalid("unsupported journal format"));
        };
        if digest(body).as_bytes() != checksum {
            return Err(invalid("journal checksum does not match"));
        }
        let body: OwnedBody = serde_json::from_slice(body)?;
        Ok(body.submissions)
    }

    impl FileJournal {
        /// Open and lock the journal below a private, trusted directory.
        pub fn open(root: impl AsRef<Path>) -> io::Result<Self> {
            let files = Files::open(root.as_ref(), ".tokeiflow-journal")?;
            files.discard_staging()?;
            let mut records = BTreeMap::new();
            for record in files
                .load(NAME, MAX_JOURNAL)?
                .as_deref()
                .map(parse)
                .transpose()?
                .unwrap_or_default()
            {
                record
                    .validate()
                    .map_err(|_| invalid("journal contains an invalid record"))?;
                if records.insert(record.submission, record).is_some() {
                    return Err(invalid("journal repeats a submission"));
                }
            }
            Ok(Self {
                files,
                records: Mutex::new(records),
            })
        }
    }

    impl JournalAdapter for FileJournal {
        fn load(&self) -> io::Result<Vec<ObligationRecord>> {
            let records = self.records.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(records.values().cloned().collect())
        }

        fn commit(&self, changed: &[ObligationRecord], removed: &[SubmissionId]) -> io::Result<()> {
            let mut records = self.records.lock().unwrap_or_else(PoisonError::into_inner);
            let mut next = records.clone();
            apply(&mut next, changed, removed);
            let body = serde_json::to_vec(&Body {
                submissions: next.values().collect(),
            })?;
            let bytes = [MAGIC, digest(&body).as_bytes(), &body].concat();
            if bytes.len() as u64 > MAX_JOURNAL {
                return Err(invalid("journal is full; forget finished submissions"));
            }
            if let Err(err) = self.files.replace(NAME, &bytes) {
                // The rename may have succeeded before a directory sync error. Reconcile the
                // in-memory snapshot with disk so the next commit cannot drop persisted records.
                if self
                    .files
                    .load(NAME, MAX_JOURNAL)
                    .is_ok_and(|other| other.as_deref() == Some(bytes.as_slice()))
                {
                    *records = next;
                }
                return Err(err);
            }
            *records = next;
            Ok(())
        }
    }
}

/// In-memory view of the journal plus changes that still have to be committed.
#[derive(Debug)]
pub(super) struct Ledger {
    journal: Box<dyn JournalAdapter>,
    records: BTreeMap<SubmissionId, ObligationRecord>,
    dirty: BTreeSet<SubmissionId>,
    removed: BTreeSet<SubmissionId>,
}

impl Ledger {
    pub(super) fn open(journal: Box<dyn JournalAdapter>) -> io::Result<Self> {
        let mut records = BTreeMap::new();
        let mut sequences = BTreeSet::new();
        for record in journal.load()? {
            record
                .validate()
                .map_err(|reason| io::Error::new(io::ErrorKind::InvalidData, reason))?;
            if !sequences.insert(record.sequence)
                || records.insert(record.submission, record).is_some()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "journal repeats a submission",
                ));
            }
        }
        Ok(Self {
            journal,
            records,
            dirty: BTreeSet::new(),
            removed: BTreeSet::new(),
        })
    }

    pub(super) fn get(&self, id: SubmissionId) -> Option<&ObligationRecord> {
        self.records.get(&id)
    }

    /// Every record in commit order.
    pub(super) fn ordered(&self) -> Vec<&ObligationRecord> {
        let mut records: Vec<_> = self.records.values().collect();
        records.sort_unstable_by_key(|r| r.sequence);
        records
    }

    pub(super) fn unsaved(&self) -> usize {
        self.dirty.len() + self.removed.len()
    }

    pub(super) fn insert(&mut self, record: ObligationRecord) {
        self.dirty.insert(record.submission);
        self.records.insert(record.submission, record);
    }

    /// Change a record in memory. Returns none when it does not exist.
    pub(super) fn update(
        &mut self,
        id: SubmissionId,
        change: impl FnOnce(&mut ObligationRecord),
    ) -> Option<ObligationRecord> {
        let record = self.records.get_mut(&id)?;
        let before = record.clone();
        change(record);
        if *record != before {
            self.dirty.insert(id);
        }
        Some(record.clone())
    }

    pub(super) fn remove(&mut self, id: SubmissionId) {
        if self.records.remove(&id).is_some() {
            self.dirty.remove(&id);
            self.removed.insert(id);
        }
    }

    /// Journal every pending change. On failure they stay pending for the next call.
    pub(super) fn commit(&mut self) -> io::Result<()> {
        if self.unsaved() == 0 {
            return Ok(());
        }
        let mut changed: Vec<_> = self
            .dirty
            .iter()
            .filter_map(|id| self.records.get(id).cloned())
            .collect();
        changed.sort_unstable_by_key(|r| r.sequence);
        let removed: Vec<_> = self.removed.iter().copied().collect();
        self.journal.commit(&changed, &removed)?;
        self.dirty.clear();
        self.removed.clear();
        Ok(())
    }
}
