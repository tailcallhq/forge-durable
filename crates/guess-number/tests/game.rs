//! Plays the real game, and kills it in the middle.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use pretty_assertions::assert_eq;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::time::{sleep, timeout};

struct Player {
    process: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
}

impl Player {
    fn start(dir: &Path) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_guess-number"))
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

    let mut player = Player::start(dir.path());
    assert_eq!(player.reads().await, "What is your name?");
    player.types("Ada").await;
    assert_eq!(player.reads().await, question);
    player.process.kill().await.unwrap();

    let mut player = Player::start(dir.path());
    assert_eq!(player.reads().await, question);
    player.types("9").await;
    let result = player.reads().await;
    assert!(result.starts_with("You guessed wrong, Ada!"), "{result}");
    assert_eq!(player.reads().await, "Do you want to continue, Ada? (y/n)");
    player.types("n").await;
    let ended = timeout(Duration::from_secs(20), player.process.wait());
    assert!(ended.await.unwrap().unwrap().success());

    // The next game outlives the exit of this one, whose lease ends after a second.
    let mut player = Player::start(dir.path());
    assert_eq!(player.reads().await, "What is your name?");
    sleep(Duration::from_secs(3)).await;
    player.types("Bob").await;
    let question = "Dear Bob, please guess a number from 1 to 5:";
    assert_eq!(player.reads().await, question);
}
