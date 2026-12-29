use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use durable::{
    AttemptUse, ClaimedTask, Commit, Driver, Instance, Lease, Outcome, Program, Snapshot,
};

use crate::error::Error;
use crate::file;
use crate::tables::Tables;

/// A [`Driver`] in one JSON file, which several processes on one machine can share.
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
        // A task goes on when the caller is dropped, so no change stops halfway.
        tokio::spawn(async move { file::update(&path, change).await })
            .await
            .expect("a change does not panic")
    }
}

impl Driver for JsonFile {
    type Error = Error;

    async fn load<P: Program>(
        &self,
        program: &P,
        instance: &Instance,
    ) -> Result<Option<Snapshot<P::State>>, Error> {
        let tables = file::read(&self.path).await?;
        Ok(tables.load(program.name(), instance))
    }

    async fn commit<P: Program>(
        &self,
        program: &P,
        commit: Commit<P::State, P::Command>,
    ) -> Result<Outcome, Error> {
        let program = program.name().to_owned();
        self.update(move |tables| tables.commit(&program, commit))
            .await
    }

    async fn claim<P: Program>(
        &self,
        program: &P,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask<P::Command>>, Error> {
        let program = program.name().to_owned();
        self.update(move |tables| tables.claim(&program, limit, lease))
            .await
    }

    async fn has_tasks<P: Program>(
        &self,
        program: &P,
        instance: Option<&Instance>,
    ) -> Result<bool, Error> {
        let tables = file::read(&self.path).await?;
        Ok(tables.has_tasks(program.name(), instance))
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
