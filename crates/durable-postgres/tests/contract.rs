//! What every `durable::Storage` must do, run against each of them. The one in
//! Postgres uses `TEST_DATABASE_URL`, which the tests write to.

use std::num::NonZeroU32;
use std::time::Duration;

use durable::{
    AttemptUse, Cause, ClaimedTask, Commit, Instance, InstanceId, Lease, Memory, NewTask, OrgId,
    Outcome, Owner, ProgramId, Snapshot, Storage, UserId,
};
use durable_json::JsonFile;
use durable_postgres::{Limits, Postgres};
use pretty_assertions::{assert_eq, assert_ne};
use uuid::Uuid;

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(5),
    connection_timeout: Duration::from_secs(5),
    max_connections: 10,
};

const LOCK_RETRY: Duration = Duration::from_millis(2);

/// Longer than any test takes.
const LONG: Duration = Duration::from_secs(600);

async fn postgres() -> Postgres {
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md");
    let postgres = Postgres::new(&url, LIMITS).unwrap();
    postgres.migrate().await.unwrap();
    postgres
}

/// Defines each test for every storage. Each one gets a program id of its own, which
/// keeps it apart from other tests and runs in the same database.
macro_rules! contract {
    ($($test:ident)*) => {
        mod memory {
            $(#[tokio::test]
            async fn $test() {
                super::$test(&super::Memory::default(), &super::program()).await;
            })*
        }

        mod json_file {
            $(#[tokio::test]
            async fn $test() {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("store.json");
                let storage = super::JsonFile::new(path, super::LOCK_RETRY);
                super::$test(&storage, &super::program()).await;
            })*
        }

        mod postgres {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $test() {
                super::$test(&super::postgres().await, &super::program()).await;
            })*
        }
    };
}

contract! {
    loads_what_was_committed
    refuses_a_commit_on_an_old_version
    takes_a_named_event_once
    keeps_owners_and_programs_apart
    claims_each_task_once_in_order
    claims_tasks_of_every_registered_program
    claims_a_delayed_task_only_when_due
    gives_a_task_to_another_worker_when_its_lease_ends
    renewing_extends_a_lease
    reschedules_a_task
    limits_leftovers_and_claims_them_first
    only_a_task_whose_lease_ended_is_a_leftover
    a_commit_completes_its_task
    a_refused_commit_changes_nothing
    finishes_a_task
    concurrent_commits_apply_one_at_a_time
    concurrent_claims_share_no_task
}

fn program() -> ProgramId {
    ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap()
}

fn instance(org: &str, user: &str, id: &str) -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new(org.into()).unwrap(),
            user_id: UserId::new(user.into()).unwrap(),
        },
        id: InstanceId::new(id.into()).unwrap(),
    }
}

fn commit(base: Option<i64>, state: &str) -> Commit {
    Commit {
        instance: instance("org", "user", "1"),
        base,
        state: state.into(),
        tasks: Vec::new(),
        cause: Cause::Unnamed,
    }
}

fn task(command: &str) -> NewTask {
    NewTask {
        id: Uuid::now_v7(),
        command: command.into(),
        delay: Duration::ZERO,
        max_attempts: None,
    }
}

/// Starts the instance of [`commit`] with these tasks.
async fn queue<S: Storage>(storage: &S, program: &ProgramId, tasks: Vec<NewTask>) {
    let commit = Commit {
        tasks,
        ..commit(None, "0")
    };
    let outcome = storage.commit(program, commit).await.unwrap();
    assert_eq!(outcome, Outcome::Applied);
}

async fn claim_one<S: Storage>(storage: &S, program: &ProgramId, lease: Duration) -> ClaimedTask {
    let mut tasks = storage.claim(Some(program), 10, 10, lease).await.unwrap();
    assert_eq!(tasks.len(), 1);
    tasks.remove(0)
}

async fn renew<S: Storage>(storage: &S, lease: Lease) -> bool {
    let renewed = storage.reschedule(lease, LONG, AttemptUse::Continues);
    renewed.await.unwrap()
}

async fn state<S: Storage>(storage: &S, program: &ProgramId) -> Option<Snapshot> {
    let instance = instance("org", "user", "1");
    storage.load(program, &instance).await.unwrap()
}

async fn loads_what_was_committed<S: Storage>(storage: &S, program: &ProgramId) {
    assert_eq!(state(storage, program).await, None);

    // Kept byte for byte: JSONB would refuse the first and reorder the second.
    for json in [r#"{"text":"\u0000"}"#, r#"{"b":1, "a":1.10}"#] {
        let base = state(storage, program).await.map(|s| s.version);
        let outcome = storage.commit(program, commit(base, json)).await.unwrap();
        assert_eq!(outcome, Outcome::Applied);

        let stored = state(storage, program).await.unwrap();
        assert_eq!(stored.state.as_str(), json);
        assert_ne!(Some(stored.version), base);
    }
}

async fn refuses_a_commit_on_an_old_version<S: Storage>(storage: &S, program: &ProgramId) {
    storage.commit(program, commit(None, "1")).await.unwrap();
    let old = state(storage, program).await.unwrap().version;
    storage
        .commit(program, commit(Some(old), "2"))
        .await
        .unwrap();

    for base in [None, Some(old), Some(old + 100)] {
        let outcome = storage.commit(program, commit(base, "3")).await.unwrap();
        assert_eq!(outcome, Outcome::Conflict, "{base:?}");
    }
    assert_eq!(state(storage, program).await.unwrap().state.as_str(), "2");
}

async fn takes_a_named_event_once<S: Storage>(storage: &S, program: &ProgramId) {
    let named = |base, state: &str| Commit {
        cause: Cause::Named(Uuid::nil()),
        ..commit(base, state)
    };
    let first = storage.commit(program, named(None, "1")).await.unwrap();
    assert_eq!(first, Outcome::Applied);

    let stored = state(storage, program).await.unwrap();
    let repeat = named(Some(stored.version), "2");
    let repeated = storage.commit(program, repeat.clone()).await.unwrap();
    assert_eq!(repeated, Outcome::Ignored);
    assert_eq!(state(storage, program).await, Some(stored));

    let other = Commit {
        instance: instance("org", "user", "2"),
        base: None,
        ..repeat
    };
    let other = storage.commit(program, other).await.unwrap();
    assert_eq!(other, Outcome::Applied);
}

async fn keeps_owners_and_programs_apart<S: Storage>(storage: &S, program: &ProgramId) {
    let other_program = ProgramId::new(format!("{}-2", program.as_str())).unwrap();
    let cases = [
        (program, instance("org", "user", "1")),
        (program, instance("org", "user", "2")),
        (program, instance("org", "user2", "1")),
        (program, instance("org2", "user", "1")),
        (&other_program, instance("org", "user", "1")),
    ];
    for (n, &(program, ref instance)) in cases.iter().enumerate() {
        assert_eq!(storage.load(program, instance).await.unwrap(), None);
        let commit = Commit {
            instance: instance.clone(),
            tasks: vec![task(&n.to_string())],
            ..commit(None, &n.to_string())
        };
        let outcome = storage.commit(program, commit).await.unwrap();
        assert_eq!(outcome, Outcome::Applied);
    }

    for (n, &(program, ref instance)) in cases.iter().enumerate() {
        let stored = storage.load(program, instance).await.unwrap().unwrap();
        assert_eq!(stored.state.as_str(), n.to_string());
    }
    let mut claimed = storage.claim(Some(program), 10, 10, LONG).await.unwrap();
    claimed.sort_by(|a, b| a.command.as_str().cmp(b.command.as_str()));
    let instances: Vec<_> = claimed.into_iter().map(|task| task.instance).collect();
    let expected: Vec<_> = cases[..4].iter().map(|(_, i)| i.clone()).collect();
    assert_eq!(instances, expected);
    let other = claim_one(storage, &other_program, LONG).await;
    assert_eq!(other.command.as_str(), "4");
}

async fn claims_each_task_once_in_order<S: Storage>(storage: &S, program: &ProgramId) {
    let max_attempts = NonZeroU32::new(1);
    let first = NewTask {
        max_attempts,
        ..task(r#""\u0000""#)
    };
    let id = first.id;
    queue(storage, program, vec![first, task("2"), task("3")]).await;

    let claimed = storage.claim(Some(program), 2, 2, LONG).await.unwrap();
    let expected = ClaimedTask {
        id,
        program: program.clone(),
        address: None,
        instance: instance("org", "user", "1"),
        command: r#""\u0000""#.into(),
        attempt: 1,
        max_attempts,
        leftover: false,
    };
    assert_eq!(claimed[0], expected);
    assert_eq!(claimed[1].command.as_str(), "2");
    assert_eq!(claimed[1].max_attempts, None);
    assert_eq!(claimed.len(), 2);

    assert_eq!(
        claim_one(storage, program, LONG).await.command.as_str(),
        "3"
    );
    assert_eq!(
        storage.claim(Some(program), 10, 10, LONG).await.unwrap(),
        Vec::new()
    );
}

/// The only test that claims for every program, as it would take the tasks of others.
async fn claims_tasks_of_every_registered_program<S: Storage>(storage: &S, program: &ProgramId) {
    let [second, unregistered] =
        [2, 3].map(|n| ProgramId::new(format!("{}-{n}", program.as_str())).unwrap());
    for program in [program, &second, &unregistered] {
        queue(storage, program, vec![task("1")]).await;
    }
    storage.register(program, "old").await.unwrap();
    storage.register(program, "first").await.unwrap();
    storage.register(&second, "second").await.unwrap();

    let claimed = storage.claim(None, 1_000, 1_000, LONG).await.unwrap();
    let addresses: Vec<_> = claimed
        .iter()
        .filter(|task| task.program.as_str().starts_with(program.as_str()))
        .map(|task| (&task.program, task.address.as_deref()))
        .collect();
    let expected = [(program, Some("first")), (&second, Some("second"))];
    assert_eq!(addresses, expected);
    claim_one(storage, &unregistered, LONG).await;
}

async fn claims_a_delayed_task_only_when_due<S: Storage>(storage: &S, program: &ProgramId) {
    let delay = Duration::from_millis(300);
    let delayed = NewTask { delay, ..task("1") };
    queue(storage, program, vec![delayed]).await;

    assert_eq!(
        storage.claim(Some(program), 10, 10, LONG).await.unwrap(),
        Vec::new()
    );
    tokio::time::sleep(delay).await;
    claim_one(storage, program, LONG).await;
}

async fn gives_a_task_to_another_worker_when_its_lease_ends<S: Storage>(
    storage: &S,
    program: &ProgramId,
) {
    queue(storage, program, vec![task("1")]).await;
    let first = claim_one(storage, program, Duration::ZERO).await;
    let second = claim_one(storage, program, LONG).await;
    assert_eq!(second.id, first.id);
    assert_eq!(second.attempt, 2);

    let lease = first.lease();
    assert!(!storage.finish(lease).await.unwrap());
    let rescheduled = storage.reschedule(lease, Duration::ZERO, AttemptUse::Counts);
    assert!(!rescheduled.await.unwrap());
    let late = complete(storage, program, lease).await;
    assert_eq!(late, Outcome::Ignored);

    assert!(renew(storage, second.lease()).await);
}

async fn renewing_extends_a_lease<S: Storage>(storage: &S, program: &ProgramId) {
    queue(storage, program, vec![task("1")]).await;
    let task = claim_one(storage, program, Duration::ZERO).await;

    assert!(renew(storage, task.lease()).await);
    assert_eq!(
        storage.claim(Some(program), 10, 10, LONG).await.unwrap(),
        Vec::new()
    );
}

async fn reschedules_a_task<S: Storage>(storage: &S, program: &ProgramId) {
    queue(storage, program, vec![task("1")]).await;

    for (attempt, usage) in [
        (1, AttemptUse::Counts),
        (2, AttemptUse::Unused),
        (2, AttemptUse::Counts),
    ] {
        let task = claim_one(storage, program, LONG).await;
        assert_eq!(task.attempt, attempt);
        let rescheduled = storage.reschedule(task.lease(), Duration::ZERO, usage);
        assert!(rescheduled.await.unwrap());
    }

    let task = claim_one(storage, program, LONG).await;
    let rescheduled = storage.reschedule(task.lease(), LONG, AttemptUse::Counts);
    assert!(rescheduled.await.unwrap());
    assert_eq!(
        storage.claim(Some(program), 10, 10, LONG).await.unwrap(),
        Vec::new()
    );
}

async fn limits_leftovers_and_claims_them_first<S: Storage>(storage: &S, program: &ProgramId) {
    let tasks = ["1", "2", "3", "4", "5", "6"].map(task);
    queue(storage, program, tasks.into()).await;
    let left = storage
        .claim(Some(program), 3, 0, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(left.len(), 3);

    for (limit, max_leftovers, expected) in [
        (1, 0, &[("4", false)][..]),
        (2, 1, &[("1", true), ("5", false)]),
        (1, 2, &[("2", true)]),
        (10, 0, &[("6", false)]),
        (10, 10, &[("3", true)]),
    ] {
        let claimed = storage.claim(Some(program), limit, max_leftovers, LONG);
        let claimed = claimed.await.unwrap();
        let claimed: Vec<_> = claimed
            .iter()
            .map(|task| (task.command.as_str(), task.leftover))
            .collect();
        assert_eq!(claimed, expected);
    }
}

async fn only_a_task_whose_lease_ended_is_a_leftover<S: Storage>(storage: &S, program: &ProgramId) {
    queue(storage, program, vec![task("1")]).await;

    for (usage, leftover) in [
        (AttemptUse::Counts, false),
        (AttemptUse::Unused, false),
        (AttemptUse::Continues, true),
    ] {
        let task = claim_one(storage, program, LONG).await;
        let rescheduled = storage.reschedule(task.lease(), Duration::ZERO, usage);
        assert!(rescheduled.await.unwrap());
        let task = claim_one(storage, program, LONG).await;
        assert_eq!(task.leftover, leftover, "{usage:?}");
        let rescheduled = storage.reschedule(task.lease(), Duration::ZERO, AttemptUse::Counts);
        assert!(rescheduled.await.unwrap());
    }
}

/// Commits the outcome of a task, which also queues the task "4".
async fn complete<S: Storage>(storage: &S, program: &ProgramId, lease: Lease) -> Outcome {
    let base = state(storage, program).await.map(|s| s.version);
    let commit = Commit {
        cause: Cause::Task(lease),
        tasks: vec![task("4")],
        ..commit(base, "1")
    };
    storage.commit(program, commit).await.unwrap()
}

async fn a_commit_completes_its_task<S: Storage>(storage: &S, program: &ProgramId) {
    queue(storage, program, vec![task("1")]).await;
    let lease = claim_one(storage, program, Duration::ZERO).await.lease();

    let first = complete(storage, program, lease).await;
    assert_eq!(first, Outcome::Applied);
    assert_eq!(state(storage, program).await.unwrap().state.as_str(), "1");
    let repeated = complete(storage, program, lease).await;
    assert_eq!(repeated, Outcome::Ignored);

    // The completed task is gone, and the next one is there once.
    assert_eq!(
        claim_one(storage, program, LONG).await.command.as_str(),
        "4"
    );
}

async fn a_refused_commit_changes_nothing<S: Storage>(storage: &S, program: &ProgramId) {
    queue(storage, program, vec![task("1")]).await;
    let stored = state(storage, program).await;
    let lease = claim_one(storage, program, LONG).await.lease();

    let conflicting = Commit {
        cause: Cause::Task(lease),
        tasks: vec![task("2")],
        ..commit(None, "1")
    };
    let conflict = storage.commit(program, conflicting.clone()).await.unwrap();
    assert_eq!(conflict, Outcome::Conflict);
    let named = Commit {
        cause: Cause::Named(Uuid::nil()),
        ..conflicting
    };
    let conflict = storage.commit(program, named.clone()).await.unwrap();
    assert_eq!(conflict, Outcome::Conflict);

    assert_eq!(state(storage, program).await, stored);
    assert_eq!(
        storage.claim(Some(program), 10, 10, LONG).await.unwrap(),
        Vec::new()
    );
    assert!(renew(storage, lease).await);
    let base = stored.map(|s| s.version);
    let retried = storage.commit(program, Commit { base, ..named });
    assert_eq!(retried.await.unwrap(), Outcome::Applied);
}

async fn finishes_a_task<S: Storage>(storage: &S, program: &ProgramId) {
    queue(storage, program, vec![task("1")]).await;
    let lease = claim_one(storage, program, Duration::ZERO).await.lease();

    assert!(storage.finish(lease).await.unwrap());
    assert!(!storage.finish(lease).await.unwrap());
    assert_eq!(
        storage.claim(Some(program), 10, 10, LONG).await.unwrap(),
        Vec::new()
    );
}

async fn concurrent_commits_apply_one_at_a_time<S: Storage>(storage: &S, program: &ProgramId) {
    // The first round creates the instance, the second updates it.
    for _ in 0..2 {
        let base = state(storage, program).await.map(|s| s.version);
        let commits = (0..10).map(|n| {
            let (storage, program) = (storage.clone(), program.clone());
            tokio::spawn(async move {
                let commit = commit(base, &n.to_string());
                storage.commit(&program, commit).await.unwrap()
            })
        });
        let mut applied = 0;
        for commit in commits.collect::<Vec<_>>() {
            match commit.await.unwrap() {
                Outcome::Applied => applied += 1,
                outcome => assert_eq!(outcome, Outcome::Conflict),
            }
        }
        assert_eq!(applied, 1);
    }
}

async fn concurrent_claims_share_no_task<S: Storage>(storage: &S, program: &ProgramId) {
    let tasks: Vec<_> = (0..50).map(|n| task(&n.to_string())).collect();
    let mut expected: Vec<_> = tasks.iter().map(|task| task.id).collect();
    queue(storage, program, tasks).await;

    let claims = (0..10).map(|_| {
        let (storage, program) = (storage.clone(), program.clone());
        tokio::spawn(async move {
            let mut ids = Vec::new();
            loop {
                let tasks = storage.claim(Some(&program), 3, 3, LONG).await.unwrap();
                assert!(tasks.len() <= 3);
                if tasks.is_empty() {
                    return ids;
                }
                ids.extend(tasks.into_iter().map(|task| task.id));
            }
        })
    });
    let mut claimed = Vec::new();
    for claim in claims.collect::<Vec<_>>() {
        claimed.extend(claim.await.unwrap());
    }
    claimed.sort();
    expected.sort();
    assert_eq!(claimed, expected);
}
