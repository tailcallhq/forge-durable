//! Plays the real game, and kills it in the middle.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use pretty_assertions::assert_eq;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::TcpListener;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::time::timeout;

const ONE_PROCESS: &str = env!("CARGO_BIN_EXE_guess-number");
const SERVICE: &str = env!("CARGO_BIN_EXE_guess-number-service");
const WORKER: &str = env!("CARGO_BIN_EXE_guess-number-worker");

struct Player {
    process: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
}

impl Player {
    fn start(command: &mut Command, dir: &Path) -> Self {
        let mut process = command
            .current_dir(dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self {
            input: process.stdin.take().unwrap(),
            output: BufReader::new(process.stdout.take().unwrap()).lines(),
            process,
        }
    }

    async fn reads(&mut self) -> String {
        let line = timeout(Duration::from_secs(20), self.output.next_line());
        line.await.unwrap().unwrap().unwrap()
    }

    async fn types(&mut self, line: &str) {
        let line = format!("{line}\n");
        self.input.write_all(line.as_bytes()).await.unwrap();
    }
}

#[tokio::test]
async fn a_killed_game_goes_on_where_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let question = "Dear Ada, please guess a number from 1 to 5:";

    let mut player = Player::start(&mut Command::new(ONE_PROCESS), dir.path());
    assert_eq!(player.reads().await, "What is your name?");
    player.types("Ada").await;
    assert_eq!(player.reads().await, question);
    player.process.kill().await.unwrap();

    let mut player = Player::start(&mut Command::new(ONE_PROCESS), dir.path());
    assert_eq!(player.reads().await, question);
    player.types("9").await;
    let result = player.reads().await;
    assert!(result.starts_with("You guessed wrong, Ada!"), "{result}");
    assert_eq!(player.reads().await, "Do you want to continue, Ada? (y/n)");
    player.types("n").await;
    let ended = timeout(Duration::from_secs(20), player.process.wait());
    assert!(ended.await.unwrap().unwrap().success());
}

/// An address that nothing listens on once this has returned.
async fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().to_string()
}

#[tokio::test]
async fn a_game_in_two_processes_survives_the_loss_of_either() {
    let (service_dir, worker_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (service, worker) = (free_address().await, free_address().await);
    let start_worker = || {
        Command::new(WORKER)
            .args([&worker, &format!("guess-number=http://{service}/callbacks")])
            .current_dir(worker_dir.path())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let start_service = || {
        let mut command = Command::new(SERVICE);
        command.args([&service, &format!("http://{worker}")]);
        Player::start(&mut command, service_dir.path())
    };
    let question = "Dear Ada, please guess a number from 1 to 5:";

    let mut player = start_service();
    let mut worker_process = start_worker();
    assert_eq!(player.reads().await, "What is your name?");
    worker_process.kill().await.unwrap();
    let _worker_process = start_worker();
    assert_eq!(player.reads().await, "What is your name?");
    player.types("Ada").await;
    assert_eq!(player.reads().await, question);
    player.process.kill().await.unwrap();

    let mut player = start_service();
    assert_eq!(player.reads().await, question);
    player.types("9").await;
    let result = player.reads().await;
    assert!(result.starts_with("You guessed wrong, Ada!"), "{result}");
    assert_eq!(player.reads().await, "Do you want to continue, Ada? (y/n)");
    player.types("n").await;
    let ended = timeout(Duration::from_secs(20), player.process.wait());
    assert!(ended.await.unwrap().unwrap().success());

    // Only the worker has the store.
    let files = std::fs::read_dir(service_dir.path()).unwrap();
    assert_eq!(files.count(), 0);
    assert!(worker_dir.path().join("guess-number.json").exists());
}
