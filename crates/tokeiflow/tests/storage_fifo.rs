//! Keep the mkfifo subprocess out of the parallel persistence tests. A fork can hold a
//! directory lock until exec, racing a concurrent close and nonblocking reopen on macOS.
#![cfg(all(feature = "storage", unix))]

use std::io;
use tokeiflow::Storage;

#[test]
fn storage_rejects_fifo_without_blocking() -> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    drop(Storage::open(&root, 1024)?);

    let fifo = root.join(".tokeiflow/index");
    let status = std::process::Command::new("mkfifo").arg(&fifo).status()?;
    assert!(status.success());

    let err = Storage::open(&root, 1024)
        .err()
        .ok_or("FIFO index must be rejected")?;
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    Ok(())
}
