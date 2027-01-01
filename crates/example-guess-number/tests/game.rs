//! Plays the real game, and kills it in the middle.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use pretty_assertions::assert_eq;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::time::timeout;

struct Player {
    process: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
}

impl Player {
    fn start(dir: &Path) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_example-guess-number"))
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

#[derive(Clone, Copy)]
enum Step {
    /// Reads a line, and then types this.
    Answer(&'static str),
    Read,
    /// Kills the game once it has asked, and starts it again.
    Kill,
    /// Waits until the game ends by itself.
    End,
}

/// What a player does, in order.
#[derive(Default)]
struct Setup {
    steps: Vec<Step>,
}

impl Setup {
    fn step(mut self, step: Step) -> Self {
        self.steps.push(step);
        self
    }

    fn answer(self, line: &'static str) -> Self {
        self.step(Step::Answer(line))
    }

    fn read(self) -> Self {
        self.step(Step::Read)
    }

    fn kill(self) -> Self {
        self.step(Step::Kill)
    }

    fn end(self) -> Self {
        self.step(Step::End)
    }

    /// Plays the game, and returns every line that the player has read.
    async fn execute(&self) -> Vec<String> {
        let dir = tempfile::tempdir().unwrap();
        let mut player = Player::start(dir.path());
        let mut lines = Vec::new();
        for step in &self.steps {
            match step {
                Step::Answer(line) => {
                    lines.push(player.reads().await);
                    player.types(line).await;
                }
                Step::Read => lines.push(player.reads().await),
                Step::Kill => {
                    lines.push(player.reads().await);
                    player.process.kill().await.unwrap();
                    player = Player::start(dir.path());
                }
                Step::End => {
                    let ended = timeout(Duration::from_secs(20), player.process.wait());
                    lines.push(format!("{}", ended.await.unwrap().unwrap()));
                }
            }
        }
        lines
    }
}

#[tokio::test]
async fn a_killed_game_goes_on_where_it_was() {
    // No number is 9, so the guess is always wrong.
    let setup = Setup::default()
        .answer("Ada")
        .kill()
        .answer("9")
        .read()
        .answer("n")
        .end();

    let mut actual = setup.execute().await;

    // The number is random.
    actual[3].pop();
    let expected = [
        "What is your name?",
        "Dear Ada, please guess a number from 1 to 5:",
        "Dear Ada, please guess a number from 1 to 5:",
        "You guessed wrong, Ada! The number was: ",
        "Do you want to continue, Ada? (y/n)",
        "exit status: 0",
    ];
    assert_eq!(actual, expected);
}
