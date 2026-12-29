use std::num::NonZeroU32;
use std::time::Duration;

use diesel::pg::data_types::PgInterval;
use diesel::sql_types::{Array, BigInt, Interval, Nullable, Text, Uuid as UuidSql};
use diesel::{OptionalExtension, QueryResult, QueryableByName, sql_query};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use durable::{
    AttemptUse, Cause, ClaimedTask, Commit, Driver, Instance, InstanceId, Json, Lease, OrgId,
    Outcome, Owner, Program, Snapshot, UserId,
};
use uuid::Uuid;

use crate::database::{Database, Limits};
use crate::error::{Error, InvalidDatabaseUrl};

/// A [`Driver`] with a connection pool of its own, which its clones share.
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
    /// once, also concurrently. Needs Tokio's multi-thread runtime.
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
}

impl<C> TryFrom<ClaimedRow> for ClaimedTask<C> {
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
            command: Json::from_stored(row.command),
            attempt: u32::try_from(row.attempts).map_err(|_| invalid())?,
            max_attempts,
        })
    }
}

impl Driver for Postgres {
    type Error = Error;

    async fn load<P: Program>(
        &self,
        program: &P,
        instance: &Instance,
    ) -> Result<Option<Snapshot<P::State>>, Error> {
        let (program, org_id, user_id, id) = key(program.name(), instance);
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
            state: Json::from_stored(row.state),
        }))
    }

    async fn commit<P: Program>(
        &self,
        program: &P,
        commit: Commit<P::State, P::Command>,
    ) -> Result<Outcome, Error> {
        self.database
            .run(async |c| {
                c.transaction(async |c| write(c, program.name(), &commit).await)
                    .await
            })
            .await
    }

    async fn claim<P: Program>(
        &self,
        program: &P,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<ClaimedTask<P::Command>>, Error> {
        let query = sql_query(include_str!("../sql/claim.sql"))
            .bind::<Text, _>(program.name())
            .bind::<BigInt, _>(i64::try_from(limit).unwrap_or(i64::MAX))
            .bind::<Interval, _>(interval(lease));
        let rows: Vec<ClaimedRow> = self.database.run(async |c| query.load(c).await).await?;
        rows.into_iter().map(ClaimedTask::try_from).collect()
    }

    async fn has_tasks<P: Program>(
        &self,
        program: &P,
        instance: Option<&Instance>,
    ) -> Result<bool, Error> {
        let found = match instance {
            Some(instance) => {
                let (program, org_id, user_id, id) = key(program.name(), instance);
                let query = sql_query(include_str!("../sql/has_instance_tasks.sql"))
                    .bind::<Text, _>(program)
                    .bind::<Text, _>(org_id)
                    .bind::<Text, _>(user_id)
                    .bind::<Text, _>(id);
                self.database.run(async |c| query.execute(c).await).await?
            }
            None => {
                let query =
                    sql_query(include_str!("../sql/has_tasks.sql")).bind::<Text, _>(program.name());
                self.database.run(async |c| query.execute(c).await).await?
            }
        };
        Ok(found > 0)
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
        let unused = match attempt {
            AttemptUse::Counts => 0_i64,
            AttemptUse::Unused => 1,
        };
        let query = sql_query(include_str!("../sql/put_back.sql"))
            .bind::<UuidSql, _>(lease.task_id)
            .bind::<BigInt, _>(i64::from(lease.attempt))
            .bind::<BigInt, _>(unused)
            .bind::<Interval, _>(interval(delay));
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

fn key<'a>(program: &'a str, instance: &'a Instance) -> Key<'a> {
    let owner = &instance.owner;
    let (org_id, user_id) = (owner.org_id.as_str(), owner.user_id.as_str());
    (program, org_id, user_id, instance.id.as_str())
}

/// Checks everything before it writes anything, so the caller can also end the
/// transaction normally when the commit does not apply.
async fn write<S, C>(
    c: &mut AsyncPgConnection,
    program: &str,
    commit: &Commit<S, C>,
) -> QueryResult<Outcome> {
    let key = key(program, &commit.instance);
    match commit.cause {
        Cause::Unnamed => {}
        Cause::Named(id) if is_known_event(c, key, id).await? => return Ok(Outcome::Duplicate),
        Cause::Named(_) => {}
        Cause::Task(lease) if !lock_task(c, lease).await? => return Ok(Outcome::LeaseLost),
        Cause::Task(_) => {}
    }
    if !write_state(c, key, commit).await? {
        return Ok(Outcome::Conflict);
    }

    match commit.cause {
        Cause::Unnamed => {}
        Cause::Named(id) => insert_event(c, key, id).await?,
        Cause::Task(lease) => {
            remove_task(c, lease).await?;
        }
    }
    insert_tasks(c, key, commit).await?;
    Ok(Outcome::Applied)
}

/// Whether the instance still had the base version. Its lock on the row makes all
/// other commits to the instance wait until this one ends.
async fn write_state<S, C>(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, id): Key<'_>,
    commit: &Commit<S, C>,
) -> QueryResult<bool> {
    let written = match commit.base {
        None => {
            sql_query(include_str!("../sql/insert_instance.sql"))
                .bind::<Text, _>(program)
                .bind::<Text, _>(org_id)
                .bind::<Text, _>(user_id)
                .bind::<Text, _>(id)
                .bind::<Text, _>(commit.state.as_str())
                .execute(c)
                .await?
        }
        Some(base) => {
            sql_query(include_str!("../sql/update_instance.sql"))
                .bind::<Text, _>(program)
                .bind::<Text, _>(org_id)
                .bind::<Text, _>(user_id)
                .bind::<Text, _>(id)
                .bind::<Text, _>(commit.state.as_str())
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

async fn insert_tasks<S, C>(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, instance_id): Key<'_>,
    commit: &Commit<S, C>,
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

fn interval(duration: Duration) -> PgInterval {
    PgInterval::from_microseconds(i64::try_from(duration.as_micros()).unwrap_or(i64::MAX))
}
