use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use durable::{
    AttemptUse, ClaimedTask, Commit, Instance, Lease, Outcome, ProgramId, Snapshot, Storage,
};

use crate::error::Error;
use crate::file;
use crate::tables::Tables;

/// A [`Storage`] in one JSON file, which several processes on one machine can share.
/// Every change rewrites the whole file, so keep it to small amounts of data.
#[derive(Clone)]
pub struct JsonFile {
    path: Arc<Path>,
    lock_retry: Duration,
}

impl JsonFile {
    /// Creates the file with the first change, but not its directory. Two more files
    /// appear beside it, which end in `.lock` and `.new`. While someone else has the
    /// lock, it tries again after each `lock_retry`.
    pub fn new(path: impl Into<PathBuf>, lock_retry: Duration) -> Self {
        let path = path.into().into();
        Self { path, lock_retry }
    }

    async fn update<T: Send + 'static>(
        &self,
        change: impl FnOnce(&mut Tables) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let (path, lock_retry) = (self.path.clone(), self.lock_retry);
        // A task goes on when the caller is dropped, so no change stops halfway.
        tokio::spawn(async move { file::update(&path, lock_retry, change).await })
            .await
            .expect("a change does not panic")
    }
}

impl Storage for JsonFile {
    type Error = Error;

    async fn load(
        &self,
        program: &ProgramId,
        instance: &Instance,
    ) -> Result<Option<Snapshot>, Error> {
        let tables = file::read(&self.path).await?;
        Ok(tables.load(program, instance))
    }

    async fn commit(&self, program: &ProgramId, commit: Commit) -> Result<Outcome, Error> {
        let program = program.clone();
        self.update(move |tables| tables.commit(&program, commit))
            .await
    }

    async fn register(&self, program: &ProgramId, address: &str) -> Result<(), Error> {
        let (program, address) = (program.clone(), address.to_owned());
        self.update(move |tables| {
            tables.register(&program, address);
            Ok(())
        })
        .await
    }

    async fn claim(
        &self,
        program: Option<&ProgramId>,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask>, Error> {
        let program = program.cloned();
        self.update(move |tables| tables.claim(program.as_ref(), limit, max_leftovers, lease))
            .await
    }

    async fn reschedule(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> Result<bool, Error> {
        self.update(move |tables| Ok(tables.reschedule(lease, delay, attempt)))
            .await
    }

    async fn finish(&self, lease: Lease) -> Result<bool, Error> {
        self.update(move |tables| Ok(tables.finish(lease))).await
    }
}
