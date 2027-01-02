use std::io;
use std::panic::resume_unwind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use durable::{
    AttemptUse, ClaimedTask, Commit, Instance, Lease, Outcome, ProgramId, Snapshot, Storage,
};
use tokio::task::{JoinError, spawn_blocking};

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
    /// Creates the file with the first change, but not its directory, and beside it two that
    /// end in `.lock` and `.new`. It follows symbolic links, but hard links do not work.
    /// While someone else has the lock, it tries again after each `lock_retry`.
    pub fn new(path: impl Into<PathBuf>, lock_retry: Duration) -> Self {
        let path = path.into().into();
        Self { path, lock_retry }
    }

    async fn update<T: Send + 'static>(
        &self,
        change: impl FnOnce(&Path, &mut Tables) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        // Every path to the file must lead to the same lock.
        let path = file::follow_links(&self.path).await?;
        // Not in the blocking call, which a shutdown would wait for. And a caller that gives
        // up while it waits must not change anything later, when another call may have
        // returned already.
        let lock = file::lock(&path, self.lock_retry).await?;
        // Releases the lock in any case: when it ends, or when a shutdown drops it unstarted.
        unblock(move || file::update(&path, lock, change)).await
    }
}

/// Runs code that blocks. Once started, it runs to its end, also when the caller is
/// dropped or the runtime shuts down. A shutdown before that is an error.
async fn unblock<T: Send + 'static>(
    run: impl FnOnce() -> Result<T, Error> + Send + 'static,
) -> Result<T, Error> {
    match spawn_blocking(run).await.map_err(JoinError::try_into_panic) {
        Ok(result) => result,
        Err(Ok(panic)) => resume_unwind(panic),
        Err(Err(cancelled)) => Err(io::Error::from(cancelled).into()),
    }
}

impl Storage for JsonFile {
    type Error = Error;

    async fn load(
        &self,
        program: &ProgramId,
        instance: &Instance,
    ) -> Result<Option<Snapshot>, Error> {
        let path = self.path.clone();
        let tables = unblock(move || file::read(&path)).await?;
        Ok(tables.load(program, instance))
    }

    async fn commit(&self, program: &ProgramId, commit: Commit) -> Result<Outcome, Error> {
        let program = program.clone();
        self.update(move |path, tables| {
            let outcome = tables.commit(&program, commit)?;
            // The try that stored the event may have failed or crashed before its sync.
            if outcome == Outcome::Ignored {
                file::sync_rename(path)?;
            }
            Ok(outcome)
        })
        .await
    }

    async fn stop(&self, program: &ProgramId, instance: &Instance) -> Result<bool, Error> {
        let (program, instance) = (program.clone(), instance.clone());
        self.update(move |_, tables| Ok(tables.stop(&program, &instance)))
            .await
    }

    async fn claim(
        &self,
        program: &ProgramId,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask>, Error> {
        let program = program.clone();
        self.update(move |_, tables| tables.claim(&program, limit, max_leftovers, lease))
            .await
    }

    async fn reschedule(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> Result<bool, Error> {
        self.update(move |_, tables| Ok(tables.reschedule(lease, delay, attempt)))
            .await
    }

    async fn finish(&self, lease: Lease) -> Result<bool, Error> {
        self.update(move |_, tables| Ok(tables.finish(lease))).await
    }
}
