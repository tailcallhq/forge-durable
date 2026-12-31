use durable::{Cmd, Failure, Program, ProgramId, Schedule};
use serde::{Deserialize, Serialize};

pub struct Reminder {
    pub schedule: Schedule,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Reminders {
    is_running: bool,
    shown: u32,
}

#[derive(Debug, Clone)]
pub enum Event {
    Started,
    Shown,
    Missed,
    Resumed,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Command {
    Remind { number: u32 },
}

impl Program for Reminder {
    type State = Reminders;
    type Event = Event;
    type Command = Command;

    fn id(&self) -> ProgramId {
        ProgramId::new("reminder".into()).expect("the id is valid")
    }

    fn update(&self, event: Event, mut state: Reminders) -> (Cmd<Command>, Reminders) {
        match event {
            // The next reminder of an earlier start is still queued.
            Event::Started if state.is_running => return (Cmd::none(), state),
            // So is the next reminder from before the stop.
            Event::Resumed => return (Cmd::none(), state),
            Event::Started => state.is_running = true,
            Event::Shown => state.shown += 1,
            Event::Missed => {}
        }
        // Each reminder leads to the next one, so to stop them, return no command.
        let number = state.shown + 1;
        let next = Cmd::run(Command::Remind { number }).at_next(&self.schedule);
        (next, state)
    }

    fn failed(&self, _: Command, _: Failure) -> Event {
        Event::Missed
    }

    fn resumed(&self) -> Event {
        Event::Resumed
    }
}
