//! Keeps a float with all its digits in a state and in a command. Both are stored as JSON,
//! and must come back as the same number.

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use durable::{
    Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, Memory, OrgId, Owner, Program,
    ProgramId, Task, UserId, Worker, WorkerOptions,
};
use pretty_assertions::assert_eq;
use serde::{Deserialize, Serialize};
use tokio::time::sleep;

/// A fast but inexact parser reads this as 956.906660553622.
const READING: f64 = 956.9066605536221;

/// Shows each reading of a sensor, and ignores a repeat of the last one.
struct Sensor;

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
struct Readings {
    last: Option<f64>,
    count: u32,
}

impl Program for Sensor {
    type State = Readings;
    type Event = f64;
    type Command = f64;

    fn id(&self) -> ProgramId {
        ProgramId::new("sensor".into()).unwrap()
    }

    fn update(&self, reading: f64, state: Readings) -> (Cmd<f64>, Readings) {
        if state.last == Some(reading) {
            return (Cmd::none(), state);
        }
        let last = Some(reading);
        let count = state.count + 1;
        (Cmd::run(reading), Readings { last, count })
    }

    fn failed(&self, _: f64, _: Failure) -> f64 {
        0.0
    }

    fn resumed(&self) -> f64 {
        0.0
    }
}

/// The readings that the handler got.
#[derive(Clone, Default)]
struct Display(Arc<Mutex<Vec<f64>>>);

impl Handler<Sensor> for Display {
    type Error = Infallible;

    async fn handle(&self, _: &Context<f64>, task: Task<f64>) -> Result<(), Infallible> {
        self.0.lock().unwrap().push(task.command);
        Ok(())
    }
}

fn instance() -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("1".into()).unwrap(),
    }
}

#[tokio::test]
async fn a_float_in_a_state_stays_the_same() {
    let engine = Engine::new(Sensor, Memory::default());
    engine.send(&instance(), READING).await.unwrap();
    engine.send(&instance(), READING).await.unwrap();

    let actual = engine.state(&instance()).await.unwrap();

    let expected = Some(Readings {
        last: Some(READING),
        count: 1,
    });
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_float_in_a_command_stays_the_same() {
    let engine = Engine::new(Sensor, Memory::default());
    engine.send(&instance(), READING).await.unwrap();
    let display = Display::default();
    let worker = Worker::new(engine, display.clone(), WorkerOptions::builder().build());
    worker.run(sleep(Duration::from_secs(1))).await;

    let actual = display.0.lock().unwrap().clone();

    let expected = vec![READING];
    assert_eq!(actual, expected);
}
