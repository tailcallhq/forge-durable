use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

use durable::{Handler, Instance, InstanceId, OrgId, Owner, Seed, Task, UserId};
use tokio::io::{AsyncBufReadExt, BufReader, Lines, Stdin, stdin};
use tokio::sync::Mutex;

use crate::program::{Command, Event, GuessNumber};

pub struct GameHandler {
    started: AtomicBool,
    input: Mutex<Lines<BufReader<Stdin>>>,
}

impl GameHandler {
    pub fn new() -> Self {
        Self {
            started: AtomicBool::new(false),
            input: Mutex::new(BufReader::new(stdin()).lines()),
        }
    }
}

impl Handler<GuessNumber> for GameHandler {
    type Error = io::Error;

    async fn seed(&self) -> io::Result<Option<Seed<Event>>> {
        // One game, and then no more events.
        let started = self.started.swap(true, Ordering::Relaxed);
        Ok((!started).then(|| Seed::sequence(game(), Event::Started)))
    }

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
        };
        Ok(Some(event))
    }
}

/// There is only one game. A service would have one for each player.
fn game() -> Instance {
    let owner = Owner {
        org_id: OrgId::new("example".into()).expect("a valid id"),
        user_id: UserId::new("player".into()).expect("a valid id"),
    };
    let id = InstanceId::new("game".into()).expect("a valid id");
    Instance { owner, id }
}
