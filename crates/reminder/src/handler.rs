use std::convert::Infallible;

use durable::{Context, Handler, Task};

use crate::program::{Command, Event, Reminder};

pub struct Console;

impl Handler<Reminder> for Console {
    type Error = Infallible;

    async fn handle(&self, ctx: &Context<Event>, task: Task<Command>) -> Result<(), Infallible> {
        let Command::Remind { number } = task.command;
        println!("Reminder {number}: time to stretch!");
        ctx.dispatch(Event::Shown);
        Ok(())
    }
}
