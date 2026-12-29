use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use durable::{AttemptUse, Backend, ClaimedTask, Commit, Instance, Lease, Outcome, Snapshot};
use tokio::task::spawn_blocking;

use crate::error::Error;
use crate::file;
use crate::tables::Tables;

/// A [`Backend`] in one JSON file, which several processes on one machine can share.
/// Every change rewrites the whole file, so keep it to small amounts of data.
#[derive(Clone)]
pub struct JsonFile {
    path: Arc<Path>,
}

impl JsonFile {
    /// Creates the file with the first change, but not its directory. Two more files
    /// appear beside it, which end in `.lock` and `.new`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        let path = path.into().into();
        Self { path }
    }

    async fn update<T: Send + 'static>(
        &self,
        change: impl FnOnce(&mut Tables) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let path = self.path.clone();
        spawn_blocking(move || file::update(&path, change))
            .await
            .expect("a change does not panic")
    }
}

impl Backend for JsonFile {
    type Error = Error;

    async fn load(&self, program: &str, instance: &Instance) -> Result<Option<Snapshot>, Error> {
        let path = self.path.clone();
        let tables = spawn_blocking(move || file::read(&path))
            .await
            .expect("reading does not panic")?;
        Ok(tables.load(program, instance))
    }

    async fn commit(&self, program: &str, commit: Commit) -> Result<Outcome, Error> {
        let program = program.to_owned();
        self.update(move |tables| tables.commit(&program, commit))
            .await
    }

    async fn claim(
        &self,
        program: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask>, Error> {
        let program = program.to_owned();
        self.update(move |tables| tables.claim(&program, limit, lease))
            .await
    }

    async fn renew(&self, lease: Lease, duration: Duration) -> Result<bool, Error> {
        self.put_back(lease, duration, AttemptUse::Counts).await
    }

    async fn put_back(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> Result<bool, Error> {
        self.update(move |tables| Ok(tables.put_back(lease, delay, attempt)))
            .await
    }

    async fn finish(&self, lease: Lease) -> Result<bool, Error> {
        self.update(move |tables| Ok(tables.finish(lease))).await
    }
}
