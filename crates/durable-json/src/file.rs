use std::ffi::OsString;
use std::fs::TryLockError;
use std::io;
use std::mem::ManuallyDrop;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::fs::{self, File};
use tokio::io::AsyncWriteExt;
use tokio::time::sleep;

use crate::error::Error;
use crate::tables::Tables;

const LOCK_RETRY: Duration = Duration::from_millis(2);

/// Reads without a lock: the file is only ever replaced as a whole.
pub async fn read(path: &Path) -> Result<Tables, Error> {
    decode(&read_text(path).await?)
}

/// Applies a change while no one else can, in this process or another. Must run in a
/// task of its own: if it is dropped halfway, the lock stays until the process ends.
pub async fn update<T>(
    path: &Path,
    change: impl FnOnce(&mut Tables) -> Result<T, Error>,
) -> Result<T, Error> {
    // Not released when dropped halfway, as when the runtime shuts down: a write that
    // Tokio has started goes on, and must not meet the write of the next one.
    let lock = ManuallyDrop::new(lock(path).await?);
    let result = update_locked(path, change).await;
    drop(ManuallyDrop::into_inner(lock));
    result
}

/// Locks a file of its own, because replacing the locked file would lose the lock. The
/// system releases it when the file closes, also after a crash.
async fn lock(path: &Path) -> io::Result<std::fs::File> {
    // Tokio's own file has no locks.
    let file = File::create(beside(path, ".lock")).await?.into_std().await;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            // Not `lock`, which blocks a thread that a shutdown would wait for.
            Err(TryLockError::WouldBlock) => sleep(LOCK_RETRY).await,
            Err(TryLockError::Error(error)) => return Err(error),
        }
    }
}

/// Writes only if something changed, as most claims find nothing.
async fn update_locked<T>(
    path: &Path,
    change: impl FnOnce(&mut Tables) -> Result<T, Error>,
) -> Result<T, Error> {
    let before = read_text(path).await?;
    let mut tables = decode(&before)?;
    let result = change(&mut tables)?;
    let after = serde_json::to_string_pretty(&tables).map_err(Error::Encode)?;
    if after != before {
        replace(path, &after).await?;
    }
    Ok(result)
}

/// A missing file is an empty store.
async fn read_text(path: &Path) -> io::Result<String> {
    match fs::read_to_string(path).await {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(String::new()),
        read => read,
    }
}

fn decode(text: &str) -> Result<Tables, Error> {
    if text.is_empty() {
        return Ok(Tables::default());
    }
    serde_json::from_str(text).map_err(Error::Decode)
}

/// A crash leaves either the old content or the new, never a part of it.
async fn replace(path: &Path, text: &str) -> io::Result<()> {
    let new = beside(path, ".new");
    let mut file = File::create(&new).await?;
    file.write_all(text.as_bytes()).await?;
    // Tokio writes in the background, and only this reports a failure of it.
    file.flush().await?;
    file.sync_all().await?;
    fs::rename(&new, path).await?;

    // The rename itself survives a power failure only once the directory is synced.
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty());
    let directory = File::open(parent.unwrap_or(Path::new("."))).await?;
    directory.sync_all().await
}

fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(suffix);
    name.into()
}
