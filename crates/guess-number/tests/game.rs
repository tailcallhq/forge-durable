//! Plays the real game, and kills it in the middle.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use pretty_assertions::assert_eq;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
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
    fn start(binary: &str, dir: &Path) -> Self {
        let mut process = Command::new(binary)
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

fn start_worker(dir: &Path) -> Child {
    Command::new(WORKER)
        .current_dir(dir)
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

#[tokio::test]
async fn a_killed_game_goes_on_where_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let question = "Dear Ada, please guess a number from 1 to 5:";

    let mut player = Player::start(ONE_PROCESS, dir.path());
    assert_eq!(player.reads().await, "What is your name?");
    player.types("Ada").await;
    assert_eq!(player.reads().await, question);
    player.process.kill().await.unwrap();

    let mut player = Player::start(ONE_PROCESS, dir.path());
    assert_eq!(player.reads().await, question);
    player.types("9").await;
    let result = player.reads().await;
    assert!(result.starts_with("You guessed wrong, Ada!"), "{result}");
    assert_eq!(player.reads().await, "Do you want to continue, Ada? (y/n)");
    player.types("n").await;
    let ended = timeout(Duration::from_secs(20), player.process.wait());
    assert!(ended.await.unwrap().unwrap().success());
}

#[tokio::test]
async fn a_game_in_two_processes_survives_the_loss_of_either() {
    let dir = tempfile::tempdir().unwrap();
    let question = "Dear Ada, please guess a number from 1 to 5:";

    let mut worker = start_worker(dir.path());
    let mut player = Player::start(SERVICE, dir.path());
    assert_eq!(player.reads().await, "What is your name?");
    worker.kill().await.unwrap();
    player.types("Ada").await;

    let _worker = start_worker(dir.path());
    assert_eq!(player.reads().await, question);
    player.process.kill().await.unwrap();

    let mut player = Player::start(SERVICE, dir.path());
    assert_eq!(player.reads().await, question);
    player.types("9").await;
    let result = player.reads().await;
    assert!(result.starts_with("You guessed wrong, Ada!"), "{result}");
    assert_eq!(player.reads().await, "Do you want to continue, Ada? (y/n)");
    player.types("n").await;
    let ended = timeout(Duration::from_secs(20), player.process.wait());
    assert!(ended.await.unwrap().unwrap().success());
}
