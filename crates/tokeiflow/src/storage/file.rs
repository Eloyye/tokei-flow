//! Single-writer directory adapter. Only the reserved directory belongs to us.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};

use rustix::fs::{FlockOperation, flock};

use super::{MAX_INDEX, MAX_OBJECT, StorageAdapter, invalid};
use crate::Digest;

/// One exclusively locked directory. The result cache and the external job journal each own a
/// separate one, so clearing a cache can never touch journaled obligations.
#[derive(Debug)]
pub(crate) struct Files {
    root: PathBuf,
    directory: File,
}

impl Files {
    pub(crate) fn open(path: &Path, reserved: &str) -> io::Result<Self> {
        if path.as_os_str().is_empty() || path.components().any(|c| c == Component::ParentDir) {
            return Err(invalid("unsafe storage root"));
        }
        let root = path.join(reserved);
        for dir in root.ancestors().filter(|p| !p.as_os_str().is_empty()) {
            if let Ok(meta) = dir.symlink_metadata()
                && !meta.is_dir()
            {
                return Err(invalid("expected a directory without symlinks"));
            }
        }
        fs::create_dir_all(&root)?;
        // Anchor relative paths once, even if the host later changes its cwd.
        let root = root.canonicalize()?;
        let directory = File::open(&root)?;
        flock(&directory, FlockOperation::NonBlockingLockExclusive)?;
        Ok(Self { root, directory })
    }

    /// Read a whole file by name, or none if it does not exist.
    pub(crate) fn load(&self, name: &str, limit: u64) -> io::Result<Option<Vec<u8>>> {
        match Self::read(&self.root.join(name), limit) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            other => other.map(Some),
        }
    }

    /// Remove a staging file left by a crash. Its rename never happened, so nothing refers to it.
    pub(crate) fn discard_staging(&self) -> io::Result<()> {
        let staging = self.root.join("pending");
        match staging.symlink_metadata() {
            Ok(meta) if meta.is_file() => fs::remove_file(staging),
            Ok(_) => Err(invalid("unsafe staging file")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn read(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
        let meta = path.symlink_metadata()?;
        if !meta.is_file() || meta.len() > limit {
            return Err(invalid("unsafe or oversized file"));
        }
        let mut bytes = Vec::new();
        File::open(path)?.take(limit + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > limit {
            return Err(invalid("oversized file"));
        }
        Ok(bytes)
    }

    /// Durably replace a file. A crash exposes either the old or the new bytes.
    pub(crate) fn replace(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let staging = self.root.join("pending");
        let destination = self.root.join(name);
        if let Ok(meta) = destination.symlink_metadata()
            && !meta.is_file()
        {
            return Err(invalid("unsafe destination"));
        }
        let mut file = File::create_new(&staging)?;
        let result = (|| {
            file.write_all(bytes)?;
            file.sync_all()?;
            if Self::read(&staging, bytes.len() as u64)? != bytes {
                return Err(invalid("staged bytes did not verify"));
            }
            fs::rename(&staging, destination)?;
            self.directory.sync_all()
        })();
        if result.is_err() {
            let _ = fs::remove_file(staging);
        }
        result
    }
}

impl StorageAdapter for Files {
    fn load_index(&self) -> io::Result<Option<Vec<u8>>> {
        self.load("index", MAX_INDEX)
    }

    fn commit_index(&self, bytes: &[u8]) -> io::Result<()> {
        self.replace("index", bytes)
    }

    fn install(&self, id: Digest, bytes: &[u8]) -> io::Result<()> {
        if self.read_object(id).is_ok_and(|current| current == bytes) {
            return Ok(());
        }
        self.replace(&format!("{}.blob", id.to_hex()), bytes)
    }

    fn read_object(&self, id: Digest) -> io::Result<Vec<u8>> {
        Self::read(&self.root.join(format!("{}.blob", id.to_hex())), MAX_OBJECT)
    }

    fn sweep(&self, keep: &BTreeSet<Digest>) -> io::Result<()> {
        let live: BTreeSet<_> = keep.iter().map(Digest::to_hex).collect();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let orphan = name.strip_suffix(".blob").is_some_and(|hex| {
                hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) && !live.contains(hex)
            });
            if (orphan || name == "pending") && entry.file_type()?.is_file() {
                fs::remove_file(entry.path())?;
            }
        }
        self.directory.sync_all()
    }
}
