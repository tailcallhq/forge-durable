use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::error::Error;
use crate::tables::Tables;

/// Reads without a lock: the file is only ever replaced as a whole.
pub fn read(path: &Path) -> Result<Tables, Error> {
    decode(&read_text(path)?)
}

/// Applies a change while no one else can, in this process or another. Writes only if
/// something changed, as most claims find nothing.
pub fn update<T>(
    path: &Path,
    change: impl FnOnce(&mut Tables) -> Result<T, Error>,
) -> Result<T, Error> {
    // A file of its own, because replacing the locked file would lose the lock. The
    // system releases it when the file closes, also after a crash.
    let lock = File::create(beside(path, ".lock"))?;
    lock.lock()?;

    let before = read_text(path)?;
    let mut tables = decode(&before)?;
    let result = change(&mut tables)?;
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

    // The rename itself survives a power failure only once the directory is synced.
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
