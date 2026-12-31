//! Single-writer directory adapter. Only the reserved directory belongs to us.

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::OwnedFd;
use std::path::{Component, Path};

use rustix::fs::{
    AtFlags, CWD, Dir, FileType, FlockOperation, Mode, OFlags, Stat, fchmod, flock, fstat, mkdirat,
    openat, renameat, statat, unlinkat,
};
use rustix::io::Errno;
use rustix::process::geteuid;

use super::{MAX_INDEX, MAX_OBJECT, StorageAdapter, invalid};
use crate::Digest;

const DIR_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);
const PRIVATE_DIR_MODE: Mode = Mode::RWXU;
const PRIVATE_FILE_MODE: Mode = Mode::RUSR.union(Mode::WUSR);
const NON_OWNER_MODE: Mode = Mode::RWXG.union(Mode::RWXO);

/// One exclusively locked directory. The result cache and the external job journal each own a
/// separate one, so clearing a cache can never touch journaled obligations.
#[derive(Debug)]
pub(crate) struct Files {
    directory: File,
}

impl Files {
    pub(crate) fn open(path: &Path, reserved: &str) -> io::Result<Self> {
        if path.as_os_str().is_empty()
            || path.components().any(|c| c == Component::ParentDir)
            || ensure_entry_name(reserved).is_err()
        {
            return Err(invalid("unsafe storage root"));
        }
        let mut current = if path.is_absolute() {
            openat(
                CWD,
                "/",
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )?
        } else {
            openat(
                CWD,
                ".",
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )?
        };
        for component in path.components() {
            match component {
                Component::RootDir | Component::CurDir => {}
                Component::Normal(segment) => {
                    current = open_or_create_dir(&current, segment, PRIVATE_DIR_MODE)?;
                }
                Component::ParentDir | Component::Prefix(_) => {
                    return Err(invalid("unsafe storage root"));
                }
            }
        }
        let directory = open_or_create_dir(&current, OsStr::new(reserved), PRIVATE_DIR_MODE)?;
        let stat = fstat(&directory)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::Directory {
            return Err(invalid("expected a directory without symlinks"));
        }
        // Tightening modes cannot make a directory private if another account owns it.
        if stat.st_uid != geteuid().as_raw() {
            return Err(invalid("storage directory belongs to another user"));
        }
        flock(&directory, FlockOperation::NonBlockingLockExclusive)?;
        if Mode::from_raw_mode(stat.st_mode).intersects(NON_OWNER_MODE) {
            fchmod(&directory, PRIVATE_DIR_MODE)?;
        }
        Ok(Self {
            directory: File::from(directory),
        })
    }

    /// Read a whole file by name, or none if it does not exist.
    pub(crate) fn load(&self, name: &str, limit: u64) -> io::Result<Option<Vec<u8>>> {
        match self.read_at(name, limit, None) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            other => other.map(Some),
        }
    }

    /// Remove a staging file left by a crash. Its rename never happened, so nothing refers to it.
    pub(crate) fn discard_staging(&self) -> io::Result<()> {
        match statat(&self.directory, "pending", AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile => {
                unlinkat(&self.directory, "pending", AtFlags::empty()).map_err(io::Error::from)
            }
            Ok(_) => Err(invalid("unsafe staging file")),
            Err(Errno::NOENT) => Ok(()),
            Err(err) => Err(err.into()),
        }
    }

    fn read_at(&self, name: &str, limit: u64, expected: Option<&Stat>) -> io::Result<Vec<u8>> {
        ensure_entry_name(name)?;
        let fd = openat(
            &self.directory,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|err| match err {
            Errno::LOOP => invalid("unsafe or oversized file"),
            other => other.into(),
        })?;
        let stat = fstat(&fd)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile
            || stat.st_uid != geteuid().as_raw()
            || stat.st_nlink != 1
            || u64::try_from(stat.st_size)
                .ok()
                .is_none_or(|len| len > limit)
        {
            return Err(invalid("unsafe or oversized file"));
        }
        if let Some(expected) = expected
            && (stat.st_dev, stat.st_ino) != (expected.st_dev, expected.st_ino)
        {
            return Err(invalid("staged file changed before commit"));
        }
        let mut bytes = Vec::new();
        File::from(fd)
            .take(limit.saturating_add(1))
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > limit {
            return Err(invalid("oversized file"));
        }
        Ok(bytes)
    }

    /// Durably replace a file. A crash exposes either the old or the new bytes.
    pub(crate) fn replace(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        ensure_entry_name(name)?;
        match statat(&self.directory, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile => {
                return Err(invalid("unsafe destination"));
            }
            Ok(_) | Err(Errno::NOENT) => {}
            Err(err) => return Err(err.into()),
        }
        let fd = openat(
            &self.directory,
            "pending",
            OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            PRIVATE_FILE_MODE,
        )?;
        let mut file = File::from(fd);
        let result = (|| {
            let staged_stat = fstat(&file)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            // Keep the inode alive through rename so its number cannot be recycled.
            if self.read_at("pending", bytes.len() as u64, Some(&staged_stat))? != bytes {
                return Err(invalid("staged bytes did not verify"));
            }
            renameat(&self.directory, "pending", &self.directory, name)?;
            self.directory.sync_all()
        })();
        if result.is_err() {
            let _ = unlinkat(&self.directory, "pending", AtFlags::empty());
        }
        result
    }
}

fn ensure_entry_name(name: &str) -> io::Result<()> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\0') {
        return Err(invalid("unsafe entry name"));
    }
    Ok(())
}

fn open_or_create_dir(parent: &OwnedFd, name: &OsStr, mode: Mode) -> io::Result<OwnedFd> {
    match openat(parent, name, DIR_FLAGS, Mode::empty()) {
        Ok(fd) => Ok(fd),
        Err(Errno::NOENT) => {
            match mkdirat(parent, name, mode) {
                Ok(()) | Err(Errno::EXIST) => {}
                Err(err) => return Err(err.into()),
            }
            openat(parent, name, DIR_FLAGS, Mode::empty()).map_err(map_dir_error)
        }
        Err(err) => Err(map_dir_error(err)),
    }
}

fn map_dir_error(err: Errno) -> io::Error {
    match err {
        Errno::LOOP | Errno::NOTDIR => invalid("expected a directory without symlinks"),
        other => other.into(),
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
        self.read_at(&format!("{}.blob", id.to_hex()), MAX_OBJECT, None)
    }

    fn sweep(&self, keep: &BTreeSet<Digest>) -> io::Result<()> {
        let live: BTreeSet<_> = keep.iter().map(Digest::to_hex).collect();
        let dir = Dir::read_from(&self.directory)?;
        let mut remove = Vec::new();
        for entry in dir {
            let entry = entry?;
            let Ok(name) = entry.file_name().to_str() else {
                continue;
            };
            let orphan = name.strip_suffix(".blob").is_some_and(|hex| {
                hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) && !live.contains(hex)
            });
            if orphan || name == "pending" {
                remove.push(name.to_owned());
            }
        }
        for name in remove {
            match statat(&self.directory, &name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile => {
                    match unlinkat(&self.directory, &name, AtFlags::empty()) {
                        Ok(()) | Err(Errno::NOENT) => {}
                        Err(err) => return Err(err.into()),
                    }
                }
                Ok(_) | Err(Errno::NOENT) => {}
                Err(err) => return Err(err.into()),
            }
        }
        self.directory.sync_all()
    }
}
