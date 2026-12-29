use std::num::NonZeroU32;
use std::time::Duration;

use diesel::dsl::{exists, now, select};
use diesel::pg::data_types::PgInterval;
use diesel::sql_types::{BigInt, Interval, Text, Timestamptz};
use diesel::{
    ExpressionMethods, IntoSql, OptionalExtension, QueryDsl, QueryResult, QueryableByName,
};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use durable::{
    AttemptUse, Cause, ClaimedTask, Commit, Driver, Instance, InstanceId, Json, Lease, OrgId,
    Outcome, Owner, Program, Snapshot, UserId,
};
use uuid::Uuid;

use crate::database::{Database, Limits};
use crate::error::{Error, InvalidDatabaseUrl};
use crate::schema::{events, instances, tasks};

/// Materialized, so that Postgres runs the subquery only once: a plan that repeats it
/// would claim more than the limit.
const CLAIM: &str = "
    WITH due AS MATERIALIZED (
        SELECT id, due_at FROM durable.tasks
        WHERE program = $1 AND due_at <= now()
        ORDER BY due_at, id
        LIMIT $2
        FOR UPDATE SKIP LOCKED
    ), claimed AS (
        UPDATE durable.tasks AS task
        SET attempts = task.attempts + 1, due_at = now() + $3
        FROM due WHERE task.id = due.id
        RETURNING task.id, task.org_id, task.user_id, task.instance_id, task.command,
            task.attempts, task.max_attempts, due.due_at
    )
    SELECT * FROM claimed ORDER BY due_at, id";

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
#[diesel(table_name = tasks)]
struct ClaimedRow {
    id: Uuid,
    org_id: String,
    user_id: String,
    instance_id: String,
    command: String,
    attempts: i64,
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
        let query = instances::table
            .find(key(program.name(), instance))
            .select((instances::version, instances::state));
        let row: Option<(i64, String)> = self
            .database
            .run(async |c| query.first(c).await.optional())
            .await?;
        Ok(row.map(|(version, state)| Snapshot {
            version,
            state: Json::from_stored(state),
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
        let query = diesel::sql_query(CLAIM)
            .bind::<Text, _>(program.name())
            .bind::<BigInt, _>(i64::try_from(limit).unwrap_or(i64::MAX))
            .bind::<Interval, _>(interval(lease));
        let rows: Vec<ClaimedRow> = self.database.run(async |c| query.load(c).await).await?;
        rows.into_iter().map(ClaimedTask::try_from).collect()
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
        let due_at = now.into_sql::<Timestamptz>() + interval(delay).into_sql::<Interval>();
        let query = diesel::update(tasks::table)
            .filter(tasks::id.eq(lease.task_id))
            .filter(tasks::attempts.eq(i64::from(lease.attempt)))
            .set((
                tasks::attempts.eq(tasks::attempts - unused),
                tasks::due_at.eq(due_at),
            ));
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
    key @ (program, org_id, user_id, id): Key<'_>,
    commit: &Commit<S, C>,
) -> QueryResult<bool> {
    let written = match commit.base {
        None => {
            diesel::insert_into(instances::table)
                .values((
                    instances::program.eq(program),
                    instances::org_id.eq(org_id),
                    instances::user_id.eq(user_id),
                    instances::id.eq(id),
                    instances::version.eq(1_i64),
                    instances::state.eq(commit.state.as_str()),
                ))
                .on_conflict_do_nothing()
                .execute(c)
                .await?
        }
        Some(base) => {
            diesel::update(instances::table.find(key))
                .filter(instances::version.eq(base))
                .set((
                    instances::version.eq(base + 1),
                    instances::state.eq(commit.state.as_str()),
                    instances::updated_at.eq(now),
                ))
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
    let event = events::table.find((program, org_id, user_id, instance_id, id));
    select(exists(event)).get_result(c).await
}

async fn insert_event(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, instance_id): Key<'_>,
    id: Uuid,
) -> QueryResult<()> {
    diesel::insert_into(events::table)
        .values((
            events::program.eq(program),
            events::org_id.eq(org_id),
            events::user_id.eq(user_id),
            events::instance_id.eq(instance_id),
            events::id.eq(id),
        ))
        .execute(c)
        .await?;
    Ok(())
}

/// Whether the lease is still held. Until the transaction ends, no one can claim it.
async fn lock_task(c: &mut AsyncPgConnection, lease: Lease) -> QueryResult<bool> {
    let task: Option<Uuid> = tasks::table
        .find(lease.task_id)
        .filter(tasks::attempts.eq(i64::from(lease.attempt)))
        .select(tasks::id)
        .for_update()
        .first(c)
        .await
        .optional()?;
    Ok(task.is_some())
}

async fn remove_task(c: &mut AsyncPgConnection, lease: Lease) -> QueryResult<bool> {
    let removed = diesel::delete(tasks::table.find(lease.task_id))
        .filter(tasks::attempts.eq(i64::from(lease.attempt)))
        .execute(c)
        .await?;
    Ok(removed > 0)
}

async fn insert_tasks<S, C>(
    c: &mut AsyncPgConnection,
    (program, org_id, user_id, instance_id): Key<'_>,
    commit: &Commit<S, C>,
) -> QueryResult<()> {
    // One statement per task: a single one would limit how many a commit can have,
    // as Postgres takes at most 65535 parameters.
    for task in &commit.tasks {
        let due_at = now.into_sql::<Timestamptz>() + interval(task.delay).into_sql::<Interval>();
        diesel::insert_into(tasks::table)
            .values((
                tasks::id.eq(task.id),
                tasks::program.eq(program),
                tasks::org_id.eq(org_id),
                tasks::user_id.eq(user_id),
                tasks::instance_id.eq(instance_id),
                tasks::command.eq(task.command.as_str()),
                tasks::max_attempts.eq(task.max_attempts.map(|max| i64::from(max.get()))),
                tasks::due_at.eq(due_at),
            ))
            .execute(c)
            .await?;
    }
    Ok(())
}

fn interval(duration: Duration) -> PgInterval {
    PgInterval::from_microseconds(i64::try_from(duration.as_micros()).unwrap_or(i64::MAX))
}
