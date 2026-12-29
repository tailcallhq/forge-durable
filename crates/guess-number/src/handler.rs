use std::io;
use std::sync::Arc;

use durable::{Context, Handler, Task};
use tokio::io::{AsyncBufReadExt, BufReader, Lines, Stdin, stdin};
use tokio::sync::{Mutex, Notify};

use crate::program::{Command, Event, GuessNumber};

pub struct GameHandler {
    input: Mutex<Lines<BufReader<Stdin>>>,
    exit: Arc<Notify>,
}

impl GameHandler {
    /// Notifies `exit` when the player wants to leave.
    pub fn new(exit: Arc<Notify>) -> Self {
        let input = Mutex::new(BufReader::new(stdin()).lines());
        Self { input, exit }
    }
}

impl Handler<GuessNumber> for GameHandler {
    type Error = io::Error;

    async fn handle(&self, task: Task<Command>, ctx: &mut Context<Event>) -> io::Result<()> {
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
            Command::Exit => {
                self.exit.notify_one();
                Event::Exited
            }
        };
        ctx.dispatch(event);
        Ok(())
    }
}
