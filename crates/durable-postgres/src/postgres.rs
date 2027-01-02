use std::num::NonZeroU32;
use std::time::Duration;

use diesel::pg::data_types::PgInterval;
use diesel::result::Error::RollbackTransaction;
use diesel::sql_types::{Array, BigInt, Bool, Interval, Nullable, Text, Uuid as UuidSql};
use diesel::{OptionalExtension, QueryResult, QueryableByName, sql_query};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use durable::{
    AttemptUse, Cause, ClaimedTask, Commit, Instance, InstanceId, Lease, OrgId, Outcome, Owner,
    ProgramId, Snapshot, Storage, UserId,
};
use uuid::Uuid;

use crate::database::Database;
use crate::error::{Error, InvalidDatabaseUrl};
use crate::limits::Limits;

/// A [`Storage`] with a connection pool of its own, which its clones share.
#[derive(Clone)]
pub struct Postgres {
    database: Database,
}

impl Postgres {
    /// Checks the URL but does not connect; connections open on first use.
    pub fn new(url: &str, limits: Limits) -> Result<Self, InvalidDatabaseUrl> {
        let database = Database::new(url, limits)?;
        Ok(Self { database })
    }

    /// Applies pending migrations and returns their names. Safe to run more than
    /// once, also concurrently. Needs Tokio's multi-thread runtime. While it runs, it uses
    /// one of the [`Limits::max_connections`].
    pub async fn migrate(&self) -> Result<Vec<String>, Error> {
        self.database.migrate().await
    }
}

#[derive(QueryableByName)]
struct InstanceRow {
    #[diesel(sql_type = BigInt)]
    version: i64,
    #[diesel(sql_type = Text)]
    state: String,
    #[diesel(sql_type = Bool)]
    is_stopped: bool,
}

#[derive(QueryableByName)]
struct LockedRow {
    #[diesel(sql_type = Bool)]
    is_stopped: bool,
}

#[derive(QueryableByName)]
struct ClaimedRow {
    #[diesel(sql_type = UuidSql)]
    id: Uuid,
    #[diesel(sql_type = Text)]
    org_id: String,
    #[diesel(sql_type = Text)]
    user_id: String,
    #[diesel(sql_type = Text)]
    instance_id: String,
    #[diesel(sql_type = Text)]
    command: String,
    #[diesel(sql_type = BigInt)]
    attempts: i64,
    #[diesel(sql_type = Nullable<BigInt>)]
    max_attempts: Option<i64>,
    #[diesel(sql_type = Bool)]
    leftover: bool,
}

impl TryFrom<ClaimedRow> for ClaimedTask {
    type Error = Error;

    fn try_from(row: ClaimedRow) -> Result<Self, Error> {
        let invalid = || Error::InvalidStoredTask(row.id);
        let owner = Owner {
            org_id: OrgId::new(row.org_id).ok_or_else(invalid)?,
            user_id: UserId::new(row.user_id).ok_or_else(invalid)?,
        };
        let id = InstanceId::new(row.instance_id).ok_or_else(invalid)?;
        let max_attempts = row
            .max_attempts
            .map(|max| {
                let max = u32::try_from(max).ok();
                max.and_then(NonZeroU32::new).ok_or_else(invalid)
            })
            .transpose()?;
        Ok(ClaimedTask {
            id: row.id,
            instance: Instance { owner, id },
            command: row.command,
            attempt: u32::try_from(row.attempts).map_err(|_| invalid())?,
            max_attempts,
            leftover: row.leftover,
        })
    }
}

impl Storage for Postgres {
    type Error = Error;

    async fn load(
        &self,
        program: &ProgramId,
        instance: &Instance,
    ) -> Result<Option<Snapshot>, Error> {
        let (program, org_id, user_id, id) = key(program, instance);
        let query = sql_query(include_str!("../sql/load.sql"))
            .bind::<Text, _>(program)
            .bind::<Text, _>(org_id)
            .bind::<Text, _>(user_id)
            .bind::<Text, _>(id);
        let row: Option<InstanceRow> = self
            .database
            .run(async |c| query.get_result(c).await.optional())
            .await?;
        Ok(row.map(|row| Snapshot {
            version: row.version,
            state: row.state,
            is_stopped: row.is_stopped,
        }))
    }

    async fn commit(&self, program: &ProgramId, commit: Commit) -> Result<Outcome, Error> {
        self.database
            .run(async |c| {
                let written = c.transaction(async |c| write(c, program, &commit).await);
                match written.await {
                    Err(RollbackTransaction) => Ok(Outcome::Ignored),
                    written => written,
                }
            })
            .await
    }

    async fn stop(&self, program: &ProgramId, instance: &Instance) -> Result<bool, Error> {
        let key = key(program, instance);
        self.database
            .run(async |c| {
                c.transaction(async |c| {
                    let Some(locked) = lock_instance(c, key).await? else {
                        return Ok(false);
                    };
                    stop_instance(c, key).await?;
                    if !locked.is_stopped {
                        // Not one statement with the lock, which may wait for a commit
                        // and would then not see its new tasks.
                        hold_tasks(c, key).await?;
                    }
                    Ok(!locked.is_stopped)
                })
                .await
            })
            .await
    }

    async fn claim(
        &self,
        program: &ProgramId,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask>, Error> {
        let query = sql_query(include_str!("../sql/claim.sql"))
            .bind::<Text, _>(program.as_str())
            .bind::<BigInt, _>(i64::try_from(limit).unwrap_or(i64::MAX))
            .bind::<BigInt, _>(i64::try_from(max_leftovers).unwrap_or(i64::MAX))
            .bind::<Interval, _>(interval(lease));
        let rows: Vec<ClaimedRow> = self.database.run(async |c| query.load(c).await).await?;
        rows.into_iter().map(ClaimedTask::try_from).collect()
    }

    async fn reschedule(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> Result<bool, Error> {
        let unused = match attempt {
            AttemptUse::Continues | AttemptUse::Counts => 0_i64,
            AttemptUse::Unused => 1,
        };
        let query = sql_query(include_str!("../sql/reschedule.sql"))
            .bind::<UuidSql, _>(lease.task_id)
            .bind::<BigInt, _>(i64::from(lease.attempt))
            .bind::<BigInt, _>(unused)
            .bind::<Interval, _>(interval(delay))
            .bind::<Bool, _>(attempt == AttemptUse::Continues);
        let updated = self.database.run(async |c| query.execute(c).await).await?;
        Ok(updated > 0)
    }

    async fn finish(&self, lease: Lease) -> Result<bool, Error> {
        let removed = self
            .database
            .run(async |c| remove_task(c, lease).await)
            .await?;
        Ok(removed)
    }
}

type Key<'a> = (&'a str, &'a str, &'a str, &'a str);

fn key<'a>(program: &'a ProgramId, instance: &'a Instance) -> Key<'a> {
    let owner = &instance.owner;
    let (org_id, user_id) = (owner.org_id.as_str(), owner.user_id.as_str());
    (program.as_str(), org_id, user_id, instance.id.as_str())
}

/// Changes the instance before its tasks, as a stop does, so that they cannot deadlock.
/// A lock on the task while it waits for the instance would also hold up the renewal of
/// the lease. Fails with [`RollbackTransaction`] if the lease turns out to be lost.
async fn write(
    c: &mut AsyncPgConnection,
    program: &ProgramId,
    commit: &Commit,
) -> QueryResult<Outcome> {
    let key = key(program, &commit.instance);
    if let Cause::Named(id) = commit.cause
        && is_known_event(c, key, id).await?
    {
        return Ok(Outcome::Ignored);
    }
    if !write_state(c, key, commit).await? {
        return Ok(Outcome::Conflict);
    }

    match commit.cause {
        Cause::Unnamed => {}
        Cause::Named(id) => insert_event(c, key, id).await?,
        Cause::Task(lease) if !remove_task(c, lease).await? => return Err(RollbackTransaction),
        Cause::Running(lease) if !lock_task(c, lease).await? => return Err(RollbackTransaction),
        Cause::Task(_) | Cause::Running(_) => {}
        Cause::Resume => release_tasks(c, key).await?,
    }
    insert_tasks(c, key, commit).await?;
    Ok(Outcome::Applied)
}

/// Until the transaction ends, all commits and stops of the instance wait. It also waits
/// for one whose caller has given up, so that none takes effect later.
async fn lock_instance(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, id): Key<'_>,
) -> QueryResult<Option<LockedRow>> {
    sql_query(include_str!("../sql/lock_instance.sql"))
        .bind::<Text, _>(program)
        .bind::<Text, _>(org_id)
        .bind::<Text, _>(user_id)
        .bind::<Text, _>(id)
        .get_result(c)
        .await
        .optional()
}

async fn stop_instance(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, id): Key<'_>,
) -> QueryResult<()> {
    sql_query(include_str!("../sql/stop_instance.sql"))
        .bind::<Text, _>(program)
        .bind::<Text, _>(org_id)
        .bind::<Text, _>(user_id)
        .bind::<Text, _>(id)
        .execute(c)
        .await?;
    Ok(())
}

async fn hold_tasks(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, instance_id): Key<'_>,
) -> QueryResult<()> {
    sql_query(include_str!("../sql/hold_tasks.sql"))
        .bind::<Text, _>(program)
        .bind::<Text, _>(org_id)
        .bind::<Text, _>(user_id)
        .bind::<Text, _>(instance_id)
        .execute(c)
        .await?;
    Ok(())
}

async fn release_tasks(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, instance_id): Key<'_>,
) -> QueryResult<()> {
    sql_query(include_str!("../sql/release_tasks.sql"))
        .bind::<Text, _>(program)
        .bind::<Text, _>(org_id)
        .bind::<Text, _>(user_id)
        .bind::<Text, _>(instance_id)
        .execute(c)
        .await?;
    Ok(())
}

/// Whether the instance still had the base version. Its lock on the row makes all
/// other commits to the instance wait until this one ends.
async fn write_state(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, id): Key<'_>,
    commit: &Commit,
) -> QueryResult<bool> {
    let written = match commit.base {
        None => {
            sql_query(include_str!("../sql/insert_instance.sql"))
                .bind::<Text, _>(program)
                .bind::<Text, _>(org_id)
                .bind::<Text, _>(user_id)
                .bind::<Text, _>(id)
                .bind::<Text, _>(&commit.state)
                .execute(c)
                .await?
        }
        Some(base) => {
            sql_query(include_str!("../sql/update_instance.sql"))
                .bind::<Text, _>(program)
                .bind::<Text, _>(org_id)
                .bind::<Text, _>(user_id)
                .bind::<Text, _>(id)
                .bind::<Text, _>(&commit.state)
                .bind::<BigInt, _>(base)
                .execute(c)
                .await?
        }
    };
    Ok(written > 0)
}

async fn is_known_event(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, instance_id): Key<'_>,
    id: Uuid,
) -> QueryResult<bool> {
    let found = sql_query(include_str!("../sql/find_event.sql"))
        .bind::<Text, _>(program)
        .bind::<Text, _>(org_id)
        .bind::<Text, _>(user_id)
        .bind::<Text, _>(instance_id)
        .bind::<UuidSql, _>(id)
        .execute(c)
        .await?;
    Ok(found > 0)
}

async fn insert_event(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, instance_id): Key<'_>,
    id: Uuid,
) -> QueryResult<()> {
    sql_query(include_str!("../sql/insert_event.sql"))
        .bind::<Text, _>(program)
        .bind::<Text, _>(org_id)
        .bind::<Text, _>(user_id)
        .bind::<Text, _>(instance_id)
        .bind::<UuidSql, _>(id)
        .execute(c)
        .await?;
    Ok(())
}

/// Whether the lease is still held. Until the transaction ends, no one can claim it.
async fn lock_task(c: &mut AsyncPgConnection, lease: Lease) -> QueryResult<bool> {
    let locked = sql_query(include_str!("../sql/lock_task.sql"))
        .bind::<UuidSql, _>(lease.task_id)
        .bind::<BigInt, _>(i64::from(lease.attempt))
        .execute(c)
        .await?;
    Ok(locked > 0)
}

async fn remove_task(c: &mut AsyncPgConnection, lease: Lease) -> QueryResult<bool> {
    let removed = sql_query(include_str!("../sql/remove_task.sql"))
        .bind::<UuidSql, _>(lease.task_id)
        .bind::<BigInt, _>(i64::from(lease.attempt))
        .execute(c)
        .await?;
    Ok(removed > 0)
}

async fn insert_tasks(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, instance_id): Key<'_>,
    commit: &Commit,
) -> QueryResult<()> {
    let tasks = &commit.tasks;
    if tasks.is_empty() {
        return Ok(());
    }
    let ids: Vec<_> = tasks.iter().map(|task| task.id).collect();
    let commands: Vec<_> = tasks.iter().map(|task| task.command.as_str()).collect();
    let max_attempts = tasks.iter().map(|task| task.max_attempts);
    let max_attempts: Vec<_> = max_attempts
        .map(|max| max.map(|max| i64::from(max.get())))
        .collect();
    let delays: Vec<_> = tasks.iter().map(|task| interval(task.delay)).collect();
    sql_query(include_str!("../sql/insert_tasks.sql"))
        .bind::<Text, _>(program)
        .bind::<Text, _>(org_id)
        .bind::<Text, _>(user_id)
        .bind::<Text, _>(instance_id)
        .bind::<Array<UuidSql>, _>(ids)
        .bind::<Array<Text>, _>(commands)
        .bind::<Array<Nullable<BigInt>>, _>(max_attempts)
        .bind::<Array<Interval>, _>(delays)
        .execute(c)
        .await?;
    Ok(())
}

/// 290,000 years. Timestamps of Postgres end in the year 294276, so adding much more to
/// the current time is an error.
const LONGEST_INTERVAL: Duration = Duration::from_secs(290_000 * 365 * 24 * 60 * 60);

/// At most [`LONGEST_INTERVAL`].
fn interval(duration: Duration) -> PgInterval {
    let micros = duration.min(LONGEST_INTERVAL).as_micros();
    PgInterval::from_microseconds(i64::try_from(micros).unwrap_or(i64::MAX))
}
