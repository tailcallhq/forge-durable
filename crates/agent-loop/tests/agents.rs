//! Runs the real agents, and kills them in the middle.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use pretty_assertions::assert_eq;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(20);

fn start(dir: &Path) -> Child {
    Command::new(env!("CARGO_BIN_EXE_agent-loop"))
        .current_dir(dir)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

#[tokio::test]
async fn killed_agents_go_on_where_they_were() {
    let dir = tempfile::tempdir().unwrap();

    let mut killed = start(dir.path());
    let mut output = BufReader::new(killed.stdout.take().unwrap()).lines();
    // Every agent has written its file, and none has an answer yet.
    let mut written = 0;
    while written < 4 {
        let line = timeout(LIMIT, output.next_line()).await.unwrap().unwrap();
        written += usize::from(line.unwrap().contains("ToolResult(\"Wrote"));
    }
    killed.kill().await.unwrap();

    let resumed = timeout(LIMIT, start(dir.path()).wait_with_output());
    let resumed = resumed.await.unwrap().unwrap();
    assert!(resumed.status.success());
    let output = String::from_utf8(resumed.stdout).unwrap();
    let mut answers: Vec<_> = output.lines().filter(|l| l.contains("Answer")).collect();
    answers.sort_unstable();
    let expected = ["chess", "rust", "tea", "whales"]
        .map(|topic| format!("{topic}: Answer(\"{topic}.txt says: All about {topic}.\")"));
    assert_eq!(answers, expected);
}
