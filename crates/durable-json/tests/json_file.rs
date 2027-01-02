//! What is special about the file. The contract tests in `durable-postgres` cover what
//! every storage must do.

use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::mpsc;
use std::thread::{sleep, spawn};
use std::time::Duration;

use durable::{
    Cause, ClaimedTask, Commit, Instance, InstanceId, NewTask, OrgId, Outcome, Owner, ProgramId,
    Snapshot, Storage, UserId,
};
use durable_json::{Error, JsonFile};
use pretty_assertions::assert_eq;
use tempfile::{TempDir, tempdir};
use tokio::runtime::Runtime;
use tokio::time::timeout;
use uuid::Uuid;

const LOCK_RETRY: Duration = Duration::from_millis(2);

const DAMAGED: &str = r#"{"instances": ["#;

fn program() -> ProgramId {
    ProgramId::new("test".into()).unwrap()
}

fn instance(id: &str) -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new(id.into()).unwrap(),
    }
}

/// Starts an instance with a task.
fn commit(state: &str) -> Commit {
    let task = NewTask {
        id: Uuid::new_v4(),
        command: r#""work""#.into(),
        delay: Duration::ZERO,
        max_attempts: None,
    };
    Commit {
        instance: instance("1"),
        base: None,
        state: state.into(),
        tasks: vec![task],
        cause: Cause::Unnamed,
    }
}

/// A directory with a file in it, which every storage of the setup shares like other
/// processes do.
struct Setup {
    dir: TempDir,
}

impl Setup {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        Self { dir }
    }

    fn content(self, content: &str) -> Self {
        fs::write(self.path(), content).unwrap();
        self
    }

    async fn commit(self, state: &str) -> Self {
        let outcome = self.storage().commit(&program(), commit(state)).await;
        outcome.unwrap();
        self
    }

    fn path(&self) -> PathBuf {
        self.dir.path().join("store.json")
    }

    fn storage(&self) -> JsonFile {
        JsonFile::new(self.path(), LOCK_RETRY)
    }

    async fn load(&self) -> Option<Snapshot> {
        let loaded = self.storage().load(&program(), &instance("1")).await;
        loaded.unwrap()
    }

    async fn claim(&self) -> Vec<ClaimedTask> {
        let (storage, program) = (self.storage(), program());
        let claim = storage.claim(&program, 100, 100, Duration::ZERO);
        let claimed = timeout(Duration::from_secs(30), claim).await;
        claimed.expect("nothing keeps the lock").unwrap()
    }

    /// Drops a stop while another process has the lock. Returns long after that released it.
    async fn give_up_a_stop_while_locked(&self) {
        let lock = fs::File::create(self.dir.path().join("store.json.lock")).unwrap();
        lock.lock().unwrap();
        let (storage, program, instance) = (self.storage(), program(), instance("1"));
        let stop = storage.stop(&program, &instance);
        timeout(LOCK_RETRY * 10, stop).await.unwrap_err();
        drop(lock);
        // Long enough for many more tries to get the lock.
        tokio::time::sleep(LOCK_RETRY * 50).await;
    }

    /// The content of the file, if there is one.
    fn read(&self) -> Option<String> {
        fs::read_to_string(self.path()).ok()
    }
}

#[tokio::test]
async fn another_process_finds_the_state() {
    let setup = Setup::new().commit(r#"{"count":1}"#).await;

    let actual = setup.load().await.unwrap().state;

    let expected = r#"{"count":1}"#;
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn another_process_finds_the_tasks() {
    let setup = Setup::new().commit("1").await;

    let claimed = setup.claim().await.into_iter();
    let actual: Vec<_> = claimed.map(|task| task.command).collect();

    let expected = [r#""work""#];
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn a_damaged_file_is_an_error() {
    let setup = Setup::new().content(DAMAGED);

    let actual = setup.storage().commit(&program(), commit("1")).await;

    assert!(matches!(actual, Err(Error::Decode(_))), "{actual:?}");
}

#[tokio::test]
async fn a_damaged_file_is_kept() {
    let setup = Setup::new().content(DAMAGED);
    let refused = setup.storage().commit(&program(), commit("1")).await;
    refused.unwrap_err();

    let actual = setup.read();

    let expected = Some(DAMAGED.to_owned());
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn a_state_that_is_not_json_is_refused() {
    let setup = Setup::new();

    let actual = setup.storage().commit(&program(), commit("{")).await;

    assert!(matches!(actual, Err(Error::NotJson(_))), "{actual:?}");
}

#[tokio::test]
async fn a_refused_state_writes_no_file() {
    let setup = Setup::new();
    let refused = setup.storage().commit(&program(), commit("{")).await;
    refused.unwrap_err();

    let actual = setup.read();

    let expected = None;
    assert_eq!(actual, expected);
}

/// Always the same event. Returns `None` after an error.
#[cfg(unix)]
async fn send_once(setup: &Setup) -> Option<Outcome> {
    let commit = Commit {
        cause: Cause::Named(Uuid::from_u128(1)),
        ..commit("1")
    };
    setup.storage().commit(&program(), commit).await.ok()
}

/// Without read permission, files in the directory can be replaced, but it cannot be opened
/// and so not synced. That does not stop root, so this test fails for that user.
#[cfg(unix)]
#[tokio::test]
async fn a_repeated_event_is_confirmed_only_once_it_is_synced() {
    let setup = Setup::new();
    let allow = |mode| fs::set_permissions(setup.dir.path(), fs::Permissions::from_mode(mode));
    allow(0o300).unwrap();
    let first = send_once(&setup).await;
    let unsynced = send_once(&setup).await;
    allow(0o700).unwrap();
    let synced = send_once(&setup).await;

    let actual = [first, unsynced, synced];

    let expected = [None, None, Some(Outcome::Ignored)];
    assert_eq!(actual, expected);
}

/// Large, so that a change can be interrupted in the middle of a write.
fn large_commit(id: u64) -> Commit {
    Commit {
        instance: instance(&id.to_string()),
        ..commit(&format!("\"{}\"", "x".repeat(200_000)))
    }
}

/// Commits with a little more patience each time. Returns how many it saw succeed.
async fn commit_impatiently(storage: &JsonFile) -> usize {
    let program = program();
    let mut stored = 0;
    for n in 0..60 {
        let patience = Duration::from_micros(n * 400);
        let write = storage.commit(&program, large_commit(n));
        if let Ok(outcome) = timeout(patience, write).await {
            outcome.unwrap();
            stored += 1;
        }
    }
    stored
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_gives_up_halfway_does_not_keep_the_lock() {
    let setup = Setup::new();
    let stored = commit_impatiently(&setup.storage()).await;

    let actual = setup.claim().await.len();

    // A commit can succeed after its caller gave up.
    assert!(actual >= stored, "{actual} of {stored}");
}

#[derive(Debug, Clone, PartialEq)]
struct Shutdown {
    ended: bool,
    left_a_readable_file: bool,
}

/// Shuts a runtime down this long after it started ten commits to a new file.
fn shut_down_while_committing(delay: Duration) -> Shutdown {
    let setup = Setup::new();
    let runtime = Runtime::new().unwrap();
    for n in 0..10 {
        let storage = setup.storage();
        runtime.spawn(async move { storage.commit(&program(), large_commit(n)).await });
    }
    sleep(delay);
    let (ended, wait) = mpsc::channel();
    spawn(move || {
        drop(runtime);
        ended.send(()).unwrap();
    });
    let ended = wait.recv_timeout(Duration::from_secs(30)).is_ok();
    let load = async { setup.storage().load(&program(), &instance("0")).await };
    Shutdown {
        ended,
        left_a_readable_file: Runtime::new().unwrap().block_on(load).is_ok(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_gives_up_before_it_has_the_lock_changes_nothing() {
    let setup = Setup::new().commit("1").await;
    setup.give_up_a_stop_while_locked().await;

    let actual = setup.load().await.unwrap().is_stopped;

    let expected = false;
    assert_eq!(actual, expected);
}

#[test]
fn a_shutdown_in_the_middle_of_changes_ends_and_leaves_a_readable_file() {
    let delays = (0..30).map(Duration::from_millis);

    let actual: Vec<_> = delays.map(shut_down_while_committing).collect();

    let shutdown = Shutdown {
        ended: true,
        left_a_readable_file: true,
    };
    let expected = vec![shutdown; 30];
    assert_eq!(actual, expected);
}

/// Starts an instance of its own, so that every commit writes.
fn small_commit(id: u64) -> Commit {
    Commit {
        instance: instance(&id.to_string()),
        ..commit("1")
    }
}

/// Commits one after another, so that a change is always under way.
async fn commit_until_it_fails(storage: JsonFile) -> Error {
    let mut n = 1;
    loop {
        if let Err(error) = storage.commit(&program(), small_commit(n)).await {
            return error;
        }
        n += 1;
    }
}

/// Ends runtimes in the middle of changes, each a little later. Returns for each one
/// whether another runtime can change the file afterwards.
fn can_change_after(end: fn(Runtime)) -> Vec<bool> {
    let can_change = |delay| {
        let setup = Setup::new();
        let runtime = Runtime::new().unwrap();
        runtime.spawn(commit_until_it_fails(setup.storage()));
        sleep(delay);
        end(runtime);
        let (storage, program) = (setup.storage(), program());
        let commit = storage.commit(&program, small_commit(0));
        let commit = async { timeout(Duration::from_secs(5), commit).await };
        let in_time = Runtime::new().unwrap().block_on(commit);
        in_time.is_ok_and(|outcome| outcome.is_ok())
    };
    let delays = (20..40).map(Duration::from_millis);
    delays.map(can_change).collect()
}

#[test]
fn a_dropped_runtime_does_not_keep_the_lock() {
    let actual = can_change_after(drop);

    let expected = vec![true; 20];
    assert_eq!(actual, expected);
}

#[test]
fn a_runtime_that_does_not_wait_for_its_changes_does_not_keep_the_lock() {
    let actual = can_change_after(Runtime::shutdown_background);

    let expected = vec![true; 20];
    assert_eq!(actual, expected);
}

#[test]
fn a_change_on_a_runtime_that_is_gone_is_an_error() {
    let setup = Setup::new();
    let runtime = Runtime::new().unwrap();
    let handle = runtime.handle().clone();
    let commits = commit_until_it_fails(setup.storage());
    // Outside the runtime, so that the shutdown does not drop the caller.
    let caller = spawn(move || handle.block_on(commits));
    sleep(Duration::from_millis(20));
    drop(runtime);

    let actual = caller.join().expect("the caller does not panic");

    assert!(matches!(actual, Error::Io(_)), "{actual:?}");
}
