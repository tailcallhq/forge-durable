//! What every `durable::Backend` must do, run against each of them. The one in
//! Postgres uses `TEST_DATABASE_URL`, which the tests write to.

use std::num::NonZeroU32;
use std::time::Duration;

use durable::{
    AttemptUse, Backend, Cause, ClaimedTask, Commit, Instance, InstanceId, Lease, Memory, NewTask,
    OrgId, Outcome, Owner, Snapshot, UserId,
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

/// Longer than any test takes.
const LONG: Duration = Duration::from_secs(600);

async fn postgres() -> Postgres {
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md");
    let postgres = Postgres::new(&url, LIMITS).unwrap();
    postgres.migrate().await.unwrap();
    postgres
}

/// Defines each test for every backend. Each one gets a program name of its own, which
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
                let backend = super::JsonFile::new(dir.path().join("store.json"));
                super::$test(&backend, &super::program()).await;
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
    claims_a_delayed_task_only_when_due
    gives_a_task_to_another_worker_when_its_lease_ends
    renewing_extends_a_lease
    puts_a_task_back
    a_commit_completes_its_task
    a_refused_commit_changes_nothing
    finishes_a_task
    concurrent_commits_apply_one_at_a_time
    concurrent_claims_share_no_task
}

fn program() -> String {
    format!("test-{}", Uuid::new_v4())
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
async fn queue<B: Backend>(backend: &B, program: &str, tasks: Vec<NewTask>) {
    let commit = Commit {
        tasks,
        ..commit(None, "0")
    };
    let outcome = backend.commit(program, commit).await.unwrap();
    assert_eq!(outcome, Outcome::Applied);
}

async fn claim_one<B: Backend>(backend: &B, program: &str, lease: Duration) -> ClaimedTask {
    let mut tasks = backend.claim(program, 10, lease).await.unwrap();
    assert_eq!(tasks.len(), 1);
    tasks.remove(0)
}

async fn state<B: Backend>(backend: &B, program: &str) -> Option<Snapshot> {
    let instance = instance("org", "user", "1");
    backend.load(program, &instance).await.unwrap()
}

async fn loads_what_was_committed<B: Backend>(backend: &B, program: &str) {
    assert_eq!(state(backend, program).await, None);

    // Kept byte for byte: JSONB would refuse the first and reorder the second.
    for json in [r#"{"text":"\u0000"}"#, r#"{"b":1, "a":1.10}"#] {
        let base = state(backend, program).await.map(|s| s.version);
        let outcome = backend.commit(program, commit(base, json)).await.unwrap();
        assert_eq!(outcome, Outcome::Applied);

        let stored = state(backend, program).await.unwrap();
        assert_eq!(stored.state, json);
        assert_ne!(Some(stored.version), base);
    }
}

async fn refuses_a_commit_on_an_old_version<B: Backend>(backend: &B, program: &str) {
    backend.commit(program, commit(None, "1")).await.unwrap();
    let old = state(backend, program).await.unwrap().version;
    backend
        .commit(program, commit(Some(old), "2"))
        .await
        .unwrap();

    for base in [None, Some(old), Some(old + 100)] {
        let outcome = backend.commit(program, commit(base, "3")).await.unwrap();
        assert_eq!(outcome, Outcome::Conflict, "{base:?}");
    }
    assert_eq!(state(backend, program).await.unwrap().state, "2");
}

async fn takes_a_named_event_once<B: Backend>(backend: &B, program: &str) {
    let named = |base, state: &str| Commit {
        cause: Cause::Named(Uuid::nil()),
        ..commit(base, state)
    };
    let first = backend.commit(program, named(None, "1")).await.unwrap();
    assert_eq!(first, Outcome::Applied);

    let stored = state(backend, program).await.unwrap();
    let repeat = named(Some(stored.version), "2");
    let repeated = backend.commit(program, repeat.clone()).await.unwrap();
    assert_eq!(repeated, Outcome::Duplicate);
    assert_eq!(state(backend, program).await, Some(stored));

    let other = Commit {
        instance: instance("org", "user", "2"),
        base: None,
        ..repeat
    };
    let other = backend.commit(program, other).await.unwrap();
    assert_eq!(other, Outcome::Applied);
}

async fn keeps_owners_and_programs_apart<B: Backend>(backend: &B, program: &str) {
    let other_program = format!("{program}-2");
    let cases = [
        (program, instance("org", "user", "1")),
        (program, instance("org", "user", "2")),
        (program, instance("org", "user2", "1")),
        (program, instance("org2", "user", "1")),
        (&other_program, instance("org", "user", "1")),
    ];
    for (n, (program, instance)) in cases.iter().enumerate() {
        assert_eq!(backend.load(program, instance).await.unwrap(), None);
        let commit = Commit {
            instance: instance.clone(),
            tasks: vec![task(&n.to_string())],
            ..commit(None, &n.to_string())
        };
        let outcome = backend.commit(program, commit).await.unwrap();
        assert_eq!(outcome, Outcome::Applied);
    }

    for (n, (program, instance)) in cases.iter().enumerate() {
        let stored = backend.load(program, instance).await.unwrap().unwrap();
        assert_eq!(stored.state, n.to_string());
    }
    let mut claimed = backend.claim(program, 10, LONG).await.unwrap();
    claimed.sort_by(|a, b| a.command.cmp(&b.command));
    let instances: Vec<_> = claimed.into_iter().map(|task| task.instance).collect();
    let expected: Vec<_> = cases[..4].iter().map(|(_, i)| i.clone()).collect();
    assert_eq!(instances, expected);
    let other = claim_one(backend, &other_program, LONG).await;
    assert_eq!(other.command, "4");
}

async fn claims_each_task_once_in_order<B: Backend>(backend: &B, program: &str) {
    let max_attempts = NonZeroU32::new(1);
    let first = NewTask {
        max_attempts,
        ..task(r#""\u0000""#)
    };
    let id = first.id;
    queue(backend, program, vec![first, task("2"), task("3")]).await;

    let claimed = backend.claim(program, 2, LONG).await.unwrap();
    let expected = ClaimedTask {
        id,
        instance: instance("org", "user", "1"),
        command: r#""\u0000""#.into(),
        attempt: 1,
        max_attempts,
    };
    assert_eq!(claimed[0], expected);
    assert_eq!(claimed[1].command, "2");
    assert_eq!(claimed[1].max_attempts, None);
    assert_eq!(claimed.len(), 2);

    assert_eq!(claim_one(backend, program, LONG).await.command, "3");
    assert_eq!(backend.claim(program, 10, LONG).await.unwrap(), Vec::new());
}

async fn claims_a_delayed_task_only_when_due<B: Backend>(backend: &B, program: &str) {
    let delay = Duration::from_millis(300);
    let delayed = NewTask { delay, ..task("1") };
    queue(backend, program, vec![delayed]).await;

    assert_eq!(backend.claim(program, 10, LONG).await.unwrap(), Vec::new());
    tokio::time::sleep(delay).await;
    claim_one(backend, program, LONG).await;
}

async fn gives_a_task_to_another_worker_when_its_lease_ends<B: Backend>(
    backend: &B,
    program: &str,
) {
    queue(backend, program, vec![task("1")]).await;
    let first = claim_one(backend, program, Duration::ZERO).await;
    let second = claim_one(backend, program, LONG).await;
    assert_eq!(second.id, first.id);
    assert_eq!(second.attempt, 2);

    let lease = first.lease();
    assert!(!backend.renew(lease, LONG).await.unwrap());
    assert!(!backend.finish(lease).await.unwrap());
    let put_back = backend.put_back(lease, Duration::ZERO, AttemptUse::Counts);
    assert!(!put_back.await.unwrap());
    let late = complete(backend, program, lease).await;
    assert_eq!(late, Outcome::LeaseLost);

    assert!(backend.renew(second.lease(), LONG).await.unwrap());
}

async fn renewing_extends_a_lease<B: Backend>(backend: &B, program: &str) {
    queue(backend, program, vec![task("1")]).await;
    let task = claim_one(backend, program, Duration::ZERO).await;

    assert!(backend.renew(task.lease(), LONG).await.unwrap());
    assert_eq!(backend.claim(program, 10, LONG).await.unwrap(), Vec::new());
}

async fn puts_a_task_back<B: Backend>(backend: &B, program: &str) {
    queue(backend, program, vec![task("1")]).await;

    for (attempt, usage) in [
        (1, AttemptUse::Counts),
        (2, AttemptUse::Unused),
        (2, AttemptUse::Counts),
    ] {
        let task = claim_one(backend, program, LONG).await;
        assert_eq!(task.attempt, attempt);
        let put_back = backend.put_back(task.lease(), Duration::ZERO, usage);
        assert!(put_back.await.unwrap());
    }

    let task = claim_one(backend, program, LONG).await;
    let put_back = backend.put_back(task.lease(), LONG, AttemptUse::Counts);
    assert!(put_back.await.unwrap());
    assert_eq!(backend.claim(program, 10, LONG).await.unwrap(), Vec::new());
}

/// Commits the outcome of a task, which also queues the task "4".
async fn complete<B: Backend>(backend: &B, program: &str, lease: Lease) -> Outcome {
    let base = state(backend, program).await.map(|s| s.version);
    let commit = Commit {
        cause: Cause::Task(lease),
        tasks: vec![task("4")],
        ..commit(base, "1")
    };
    backend.commit(program, commit).await.unwrap()
}

async fn a_commit_completes_its_task<B: Backend>(backend: &B, program: &str) {
    queue(backend, program, vec![task("1")]).await;
    let lease = claim_one(backend, program, Duration::ZERO).await.lease();

    let first = complete(backend, program, lease).await;
    assert_eq!(first, Outcome::Applied);
    assert_eq!(state(backend, program).await.unwrap().state, "1");
    let repeated = complete(backend, program, lease).await;
    assert_eq!(repeated, Outcome::LeaseLost);

    // The completed task is gone, and the next one is there once.
    assert_eq!(claim_one(backend, program, LONG).await.command, "4");
}

async fn a_refused_commit_changes_nothing<B: Backend>(backend: &B, program: &str) {
    queue(backend, program, vec![task("1")]).await;
    let stored = state(backend, program).await;
    let lease = claim_one(backend, program, LONG).await.lease();

    let conflicting = Commit {
        cause: Cause::Task(lease),
        tasks: vec![task("2")],
        ..commit(None, "1")
    };
    let conflict = backend.commit(program, conflicting.clone()).await.unwrap();
    assert_eq!(conflict, Outcome::Conflict);
    let named = Commit {
        cause: Cause::Named(Uuid::nil()),
        ..conflicting
    };
    let conflict = backend.commit(program, named.clone()).await.unwrap();
    assert_eq!(conflict, Outcome::Conflict);

    assert_eq!(state(backend, program).await, stored);
    assert_eq!(backend.claim(program, 10, LONG).await.unwrap(), Vec::new());
    assert!(backend.renew(lease, LONG).await.unwrap());
    let base = stored.map(|s| s.version);
    let retried = backend.commit(program, Commit { base, ..named });
    assert_eq!(retried.await.unwrap(), Outcome::Applied);
}

async fn finishes_a_task<B: Backend>(backend: &B, program: &str) {
    queue(backend, program, vec![task("1")]).await;
    let lease = claim_one(backend, program, Duration::ZERO).await.lease();

    assert!(backend.finish(lease).await.unwrap());
    assert!(!backend.finish(lease).await.unwrap());
    assert_eq!(backend.claim(program, 10, LONG).await.unwrap(), Vec::new());
}

async fn concurrent_commits_apply_one_at_a_time<B: Backend>(backend: &B, program: &str) {
    // The first round creates the instance, the second updates it.
    for _ in 0..2 {
        let base = state(backend, program).await.map(|s| s.version);
        let commits = (0..10).map(|n| {
            let (backend, program) = (backend.clone(), program.to_owned());
            tokio::spawn(async move {
                let commit = commit(base, &n.to_string());
                backend.commit(&program, commit).await.unwrap()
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

async fn concurrent_claims_share_no_task<B: Backend>(backend: &B, program: &str) {
    let tasks: Vec<_> = (0..50).map(|n| task(&n.to_string())).collect();
    let mut expected: Vec<_> = tasks.iter().map(|task| task.id).collect();
    queue(backend, program, tasks).await;

    let claims = (0..10).map(|_| {
        let (backend, program) = (backend.clone(), program.to_owned());
        tokio::spawn(async move {
            let mut ids = Vec::new();
            loop {
                let tasks = backend.claim(&program, 3, LONG).await.unwrap();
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
