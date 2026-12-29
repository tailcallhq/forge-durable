use std::io;

use durable::{Handler, Task};
use tokio::io::{AsyncBufReadExt, BufReader, Lines, Stdin, stdin};
use tokio::sync::Mutex;

use crate::program::{Command, Event, GuessNumber};

pub struct GameHandler {
    input: Mutex<Lines<BufReader<Stdin>>>,
}

impl GameHandler {
    pub fn new() -> Self {
        let input = Mutex::new(BufReader::new(stdin()).lines());
        Self { input }
    }
}

impl Handler<GuessNumber> for GameHandler {
    type Error = io::Error;

    async fn handle(&self, task: Task<Command>) -> io::Result<Option<Event>> {
        let event = match task.command {
            Command::Say(message) => {
                println!("{message}");
                Event::Said
            }
            Command::Ask(question) => {
                println!("{question}");
                match self.input.lock().await.next_line().await? {
                    Some(answer) => Event::Answered(answer.trim().into()),
                    None => Event::Left,
                }
            }
            Command::PickNumber => Event::Picked(rand::random_range(1..=5)),
            Command::Exit => std::process::exit(0),
        };
        Ok(Some(event))
    }
}
