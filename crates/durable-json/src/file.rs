use std::ffi::OsString;
use std::fs::{self, File, TryLockError};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::time::sleep;

use crate::error::Error;
use crate::tables::Tables;

/// Reads without a lock: the file is only ever replaced as a whole.
pub fn read(path: &Path) -> Result<Tables, Error> {
    decode(&read_text(path)?)
}

/// Applies a change under the lock of [`lock`], and then releases it. Not async, so that
/// nothing can drop it halfway: a write that goes on must not meet the next one. The change
/// also gets the path, for [`sync_rename`].
pub fn update<T>(
    path: &Path,
    lock: File,
    change: impl FnOnce(&Path, &mut Tables) -> Result<T, Error>,
) -> Result<T, Error> {
    let result = update_locked(path, change);
    drop(lock);
    result
}

/// The file that a change must replace: at the end of all links, as a rename would replace
/// a link itself. That file may not exist yet.
pub async fn follow_links(path: &Path) -> io::Result<PathBuf> {
    let mut path = path.to_path_buf();
    loop {
        match tokio::fs::canonicalize(&path).await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            real => return real,
        }
        // Links in a circle do not get here: they are another error.
        let Ok(target) = tokio::fs::read_link(&path).await else {
            return Ok(path);
        };
        // A relative target starts at the directory of the link.
        path.pop();
        path.push(target);
    }
}

/// Locks a file of its own, because replacing the locked file would lose the lock. The
/// system releases it when the file closes, also after a crash.
pub async fn lock(path: &Path, retry: Duration) -> io::Result<File> {
    // Tokio's own file has no locks.
    let file = tokio::fs::File::create(beside(path, ".lock")).await?;
    let file = file.into_std().await;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            // Not `lock`, which blocks a thread that a shutdown would wait for.
            Err(TryLockError::WouldBlock) => sleep(retry).await,
            Err(TryLockError::Error(error)) => return Err(error),
        }
    }
}

/// Writes only if something changed, as most claims find nothing.
fn update_locked<T>(
    path: &Path,
    change: impl FnOnce(&Path, &mut Tables) -> Result<T, Error>,
) -> Result<T, Error> {
    let before = read_text(path)?;
    let mut tables = decode(&before)?;
    let result = change(path, &mut tables)?;
    let after = serde_json::to_string_pretty(&tables).map_err(Error::Encode)?;
    if after != before {
        replace(path, &after)?;
    }
    Ok(result)
}

/// A missing file is an empty store.
fn read_text(path: &Path) -> io::Result<String> {
    match fs::read_to_string(path) {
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
fn replace(path: &Path, text: &str) -> io::Result<()> {
    let new = beside(path, ".new");
    let mut file = File::create(&new)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(&new, path)?;
    sync_rename(path)
}

/// The rename itself survives a power failure only once the directory is synced.
pub fn sync_rename(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty());
    File::open(parent.unwrap_or(Path::new(".")))?.sync_all()
}

fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(suffix);
    name.into()
}
