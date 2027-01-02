//! The path of the JSON file is a symbolic link.
#![cfg(unix)]

use std::fs;
use std::num::NonZeroU32;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::time::Duration;

use durable::{
    Cmd, Engine, Failure, Instance, InstanceId, OrgId, Owner, Program, ProgramId, Storage, UserId,
};
use durable_json::JsonFile;
use pretty_assertions::assert_eq;
use tempfile::{TempDir, tempdir};

/// Collects its events. `start` also queues a command that may start only once.
struct Collect;

impl Program for Collect {
    type State = Vec<String>;
    type Event = String;
    type Command = ();

    fn id(&self) -> ProgramId {
        ProgramId::new("collect".into()).unwrap()
    }

    fn update(&self, event: String, mut state: Vec<String>) -> (Cmd<()>, Vec<String>) {
        let cmd = match event.as_str() {
            "start" => Cmd::run(()).max_attempts(NonZeroU32::MIN),
            _ => Cmd::none(),
        };
        state.push(event);
        (cmd, state)
    }

    fn failed(&self, (): (), _: Failure) -> String {
        "failed".into()
    }

    fn resumed(&self) -> String {
        "resumed".into()
    }
}

fn instance() -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("1".into()).unwrap(),
    }
}

/// A storage of its own for each call, as in another process.
fn storage(path: &Path) -> JsonFile {
    JsonFile::new(path, Duration::from_millis(2))
}

async fn send(path: &Path, event: &str) {
    let engine = Engine::new(Collect, storage(path));
    engine.send(&instance(), event.into()).await.unwrap();
}

async fn state(path: &Path) -> Vec<String> {
    let engine = Engine::new(Collect, storage(path));
    engine.state(&instance()).await.unwrap().unwrap_or_default()
}

/// How many tasks a worker gets, with a lease of an hour.
async fn claim(path: &Path) -> usize {
    let lease = Duration::from_secs(3600);
    let tasks = storage(path).claim(&Collect.id(), 10, 10, lease).await;
    tasks.unwrap().len()
}

/// `data/store.json`, which does not exist yet, and two links: `link.json` points to
/// `next.json`, which points to the file. Both targets are relative.
struct Setup {
    dir: TempDir,
}

impl Setup {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        fs::create_dir(dir.path().join("data")).unwrap();
        symlink("data/store.json", dir.path().join("next.json")).unwrap();
        symlink("next.json", dir.path().join("link.json")).unwrap();
        Self { dir }
    }

    /// The file exists before anyone uses the link.
    async fn with_file() -> Self {
        let setup = Self::new();
        send(&setup.file(), "first").await;
        setup
    }

    fn file(&self) -> PathBuf {
        self.dir.path().join("data/store.json")
    }

    fn link(&self) -> PathBuf {
        self.dir.path().join("link.json")
    }

    /// The names in a directory of the setup, sorted.
    fn names(&self, dir: &str) -> Vec<String> {
        let entries = fs::read_dir(self.dir.path().join(dir)).unwrap();
        let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        let mut names: Vec<_> = names.collect();
        names.sort();
        names
    }
}

#[tokio::test]
async fn a_change_through_a_link_reaches_the_file() {
    let setup = Setup::with_file().await;
    send(&setup.link(), "through the link").await;

    let actual = state(&setup.file()).await;

    let expected = ["first", "through the link"];
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn processes_with_both_paths_share_the_file() {
    let setup = Setup::with_file().await;
    send(&setup.link(), "through the link").await;
    send(&setup.file(), "to the file").await;

    let actual = (state(&setup.link()).await, state(&setup.file()).await);

    let all = ["first", "through the link", "to the file"].map(String::from);
    let expected = (all.to_vec(), all.to_vec());
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn a_task_is_claimed_once_with_both_paths() {
    let setup = Setup::with_file().await;
    send(&setup.file(), "start").await;

    let actual = (claim(&setup.link()).await, claim(&setup.file()).await);

    let expected = (1, 0);
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn a_link_to_a_missing_file_creates_that_file() {
    let setup = Setup::new();
    send(&setup.link(), "through the link").await;

    let actual = state(&setup.file()).await;

    let expected = ["through the link"];
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn the_lock_is_beside_the_real_file() {
    let setup = Setup::new();
    send(&setup.link(), "creates the file").await;
    send(&setup.link(), "changes the file").await;

    let actual = (setup.names("."), setup.names("data"));

    let links = ["data", "link.json", "next.json"].map(String::from);
    let files = ["store.json", "store.json.lock"].map(String::from);
    let expected = (links.to_vec(), files.to_vec());
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn links_in_a_circle_are_an_error() {
    let dir = tempdir().unwrap();
    let (one, two) = (dir.path().join("one.json"), dir.path().join("two.json"));
    symlink(&two, &one).unwrap();
    symlink(&one, &two).unwrap();

    let actual = storage(&one).stop(&Collect.id(), &instance()).await;

    assert!(
        matches!(actual, Err(durable_json::Error::Io(_))),
        "{actual:?}"
    );
}
