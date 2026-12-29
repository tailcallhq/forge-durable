//! What is special about the file. The contract tests in `durable-postgres` cover what
//! every driver must do.

use std::fs;
use std::sync::mpsc;
use std::thread::{sleep, spawn};
use std::time::Duration;

use durable::{
    Cause, Cmd, Commit, Driver, Failure, Instance, InstanceId, Json, NewTask, OrgId, Outcome,
    Owner, Program, UserId,
};
use durable_json::{Error, JsonFile};
use pretty_assertions::assert_eq;
use serde_json::Value;
use tempfile::tempdir;
use tokio::runtime::Runtime;
use tokio::time::timeout;
use uuid::Uuid;

/// A program that does nothing, as drivers never look into states and commands.
struct Test;

impl Program for Test {
    type State = Value;
    type Event = ();
    type Command = Value;

    fn name(&self) -> &str {
        "test"
    }

    fn update(&self, (): (), state: Value) -> (Cmd<Value>, Value) {
        (Cmd::none(), state)
    }

    fn failed(&self, _: Value, _: Failure) {}
}

fn commit(state: &str) -> Commit<Value, Value> {
    let owner = Owner {
        org_id: OrgId::new("org".into()).unwrap(),
        user_id: UserId::new("user".into()).unwrap(),
    };
    let id = InstanceId::new("1".into()).unwrap();
    let task = NewTask {
        id: Uuid::new_v4(),
        command: Json::from_stored(r#""work""#.into()),
        delay: Duration::ZERO,
        max_attempts: None,
    };
    Commit {
        instance: Instance { owner, id },
        base: None,
        state: Json::from_stored(state.into()),
        tasks: vec![task],
        cause: Cause::Unnamed,
    }
}

#[tokio::test]
async fn another_process_finds_the_state_and_the_tasks() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("store.json");
    let commit = commit(r#"{"count":1}"#);
    let instance = commit.instance.clone();
    let outcome = JsonFile::new(&path).commit(&Test, commit).await.unwrap();
    assert_eq!(outcome, Outcome::Applied);

    let reopened = JsonFile::new(&path);
    let stored = reopened.load(&Test, &instance).await.unwrap().unwrap();
    assert_eq!(stored.state.as_str(), r#"{"count":1}"#);
    let tasks = reopened.claim(&Test, 10, Duration::ZERO).await.unwrap();
    assert_eq!(tasks[0].command.as_str(), r#""work""#);
    assert_eq!(tasks.len(), 1);
}

#[tokio::test]
async fn a_damaged_file_is_an_error_and_is_kept() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("store.json");
    fs::write(&path, r#"{"instances": ["#).unwrap();

    let error = JsonFile::new(&path).commit(&Test, commit("1")).await;
    assert!(matches!(error, Err(Error::Decode(_))), "{error:?}");
    assert_eq!(fs::read_to_string(&path).unwrap(), r#"{"instances": ["#);
}

#[tokio::test]
async fn a_state_that_is_not_json_is_refused() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("store.json");

    let error = JsonFile::new(&path).commit(&Test, commit("{")).await;
    assert!(matches!(error, Err(Error::NotJson(_))), "{error:?}");
    assert!(!path.exists());
}

/// Large, so that a change can be interrupted in the middle of a write.
fn large_commit(id: u64) -> Commit<Value, Value> {
    let mut commit = commit(&format!("\"{}\"", "x".repeat(200_000)));
    commit.instance.id = InstanceId::new(id.to_string()).unwrap();
    commit
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_gives_up_halfway_does_not_keep_the_lock() {
    let dir = tempdir().unwrap();
    let store = JsonFile::new(dir.path().join("store.json"));
    let mut stored = 0;
    for n in 0..60 {
        let patience = Duration::from_micros(n * 400);
        let write = store.commit(&Test, large_commit(n));
        if let Ok(outcome) = timeout(patience, write).await {
            assert_eq!(outcome.unwrap(), Outcome::Applied);
            stored += 1;
        }
    }

    let claim = store.claim(&Test, 100, Duration::ZERO);
    let tasks = timeout(Duration::from_secs(30), claim).await.unwrap();
    let found = tasks.unwrap().len();
    assert!(found >= stored, "{found} of {stored}");
}

#[test]
fn a_shutdown_in_the_middle_of_changes_ends_and_leaves_a_readable_file() {
    for delay in 0..30 {
        let dir = tempdir().unwrap();
        let store = JsonFile::new(dir.path().join("store.json"));
        let runtime = Runtime::new().unwrap();
        for n in 0..10 {
            let store = store.clone();
            runtime.spawn(async move { store.commit(&Test, large_commit(n)).await });
        }
        sleep(Duration::from_millis(delay));
        let (ended, wait) = mpsc::channel();
        spawn(move || {
            drop(runtime);
            ended.send(()).unwrap();
        });
        wait.recv_timeout(Duration::from_secs(30)).unwrap();

        let load = async { store.load(&Test, &large_commit(0).instance).await };
        Runtime::new().unwrap().block_on(load).unwrap();
    }
}
