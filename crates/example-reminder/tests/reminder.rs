//! Runs the real program, and kills it between two reminders.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use pretty_assertions::assert_eq;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::time::timeout;

/// Reads two reminders, and then kills the program.
async fn two_reminders(dir: &Path) -> [String; 2] {
    let mut process = Command::new(env!("CARGO_BIN_EXE_example-reminder"))
        .current_dir(dir)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = BufReader::new(process.stdout.take().unwrap()).lines();
    let mut read = async || {
        let line = timeout(Duration::from_secs(20), output.next_line());
        line.await.unwrap().unwrap().unwrap()
    };
    let reminders = [read().await, read().await];
    // Time to store the last one, long before the next.
    tokio::time::sleep(Duration::from_millis(500)).await;
    process.kill().await.unwrap();
    reminders
}

#[tokio::test]
async fn reminders_start_with_the_first() {
    let setup = tempfile::tempdir().unwrap();

    let actual = two_reminders(setup.path()).await;

    let expected = [1, 2].map(|number| format!("Reminder {number}: time to stretch!"));
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn killed_reminders_go_on_where_they_were() {
    let setup = tempfile::tempdir().unwrap();
    two_reminders(setup.path()).await;

    let actual = two_reminders(setup.path()).await;

    let expected = [3, 4].map(|number| format!("Reminder {number}: time to stretch!"));
    assert_eq!(actual, expected);
}
