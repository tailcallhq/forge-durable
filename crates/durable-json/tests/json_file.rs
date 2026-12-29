//! What is special about the file. The contract tests in `durable-postgres` cover what
//! every backend must do.

use std::fs;
use std::time::Duration;

use durable::{
    Backend, Cause, Commit, Instance, InstanceId, NewTask, OrgId, Outcome, Owner, UserId,
};
use durable_json::{Error, JsonFile};
use pretty_assertions::assert_eq;
use tempfile::tempdir;
use uuid::Uuid;

fn commit(state: &str) -> Commit {
    let owner = Owner {
        org_id: OrgId::new("org".into()).unwrap(),
        user_id: UserId::new("user".into()).unwrap(),
    };
    let id = InstanceId::new("1".into()).unwrap();
    let task = NewTask {
        id: Uuid::new_v4(),
        command: r#""work""#.into(),
        delay: Duration::ZERO,
        max_attempts: None,
    };
    Commit {
        instance: Instance { owner, id },
        base: None,
        state: state.into(),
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
    let outcome = JsonFile::new(&path).commit("p", commit).await.unwrap();
    assert_eq!(outcome, Outcome::Applied);

    let reopened = JsonFile::new(&path);
    let stored = reopened.load("p", &instance).await.unwrap().unwrap();
    assert_eq!(stored.state, r#"{"count":1}"#);
    let tasks = reopened.claim("p", 10, Duration::ZERO).await.unwrap();
    assert_eq!(tasks[0].command, r#""work""#);
    assert_eq!(tasks.len(), 1);
}

#[tokio::test]
async fn a_damaged_file_is_an_error_and_is_kept() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("store.json");
    fs::write(&path, r#"{"instances": ["#).unwrap();

    let error = JsonFile::new(&path).commit("p", commit("1")).await;
    assert!(matches!(error, Err(Error::Decode(_))), "{error:?}");
    assert_eq!(fs::read_to_string(&path).unwrap(), r#"{"instances": ["#);
}

#[tokio::test]
async fn a_state_that_is_not_json_is_refused() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("store.json");

    let error = JsonFile::new(&path).commit("p", commit("{")).await;
    assert!(matches!(error, Err(Error::NotJson(_))), "{error:?}");
    assert!(!path.exists());
}
