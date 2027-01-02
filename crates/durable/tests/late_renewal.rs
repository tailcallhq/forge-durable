//! A renewal that reaches the storage late, after another worker has claimed the task with
//! the same attempt number. On a paused clock.

use std::convert::Infallible;
use std::future::pending;
use std::num::NonZeroU32;
use std::time::Duration;

use durable::{
    AttemptUse, Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, Memory, OrgId, Owner,
    Program, ProgramId, Storage, Task, UserId, Worker, WorkerOptions,
};
use pretty_assertions::assert_eq;
use tokio::time::sleep;

const SECOND: Duration = Duration::from_secs(1);

/// Its state is the events so far. The first one starts a command.
struct Orders;

impl Program for Orders {
    type State = Vec<String>;
    type Event = String;
    type Command = ();

    fn id(&self) -> ProgramId {
        ProgramId::new("orders".into()).unwrap()
    }

    fn update(&self, event: String, mut state: Vec<String>) -> (Cmd<()>, Vec<String>) {
        let cmd = if event == "start" {
            Cmd::run(()).max_attempts(NonZeroU32::MIN)
        } else {
            Cmd::none()
        };
        state.push(event);
        (cmd, state)
    }

    fn failed(&self, _: (), failure: Failure) -> String {
        format!("{failure:?}")
    }

    fn resumed(&self) -> String {
        "resumed".into()
    }
}

/// Takes longer than a worker waits for its first renewal.
struct Pay;

impl Handler<Orders> for Pay {
    type Error = Infallible;

    async fn handle(&self, ctx: &Context<String>, _: Task<()>) -> Result<(), Infallible> {
        sleep(12 * SECOND).await;
        ctx.dispatch("paid".into());
        Ok(())
    }
}

/// An old worker with this lease cannot read the state and gives the attempt back. Its
/// renewal arrives once one of two new workers, with a lease of 30 s, runs the command.
async fn state_after_a_late_renewal(old_lease: Duration) -> Vec<String> {
    let engine = Engine::new(Orders, Memory::default());
    let instance = Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("order".into()).unwrap(),
    };
    engine.send(&instance, "start".into()).await.unwrap();

    // The calls of the old worker, in the order in which they reach the storage.
    let storage = engine.storage();
    let claimed = storage.claim(&Orders.id(), 1, 0, old_lease).await.unwrap();
    let lease = claimed[0].lease();
    let given_back = storage.reschedule(lease, 60 * SECOND, AttemptUse::Unused);
    assert!(given_back.await.unwrap());

    for _ in 0..2 {
        let worker = Worker::new(engine.clone(), Pay, WorkerOptions::builder().build());
        tokio::spawn(async move { worker.run(pending()).await });
    }
    sleep(62 * SECOND).await;
    let renewal = storage.reschedule(lease, old_lease, AttemptUse::Continues);
    assert!(renewal.await.unwrap(), "the attempt number is the same");

    sleep(30 * SECOND).await;
    engine.state(&instance).await.unwrap().unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_late_renewal_with_a_shorter_lease_does_not_interrupt_a_command() {
    let state = state_after_a_late_renewal(5 * SECOND).await;

    assert_eq!(state, ["start", "paid"]);
}

#[tokio::test(start_paused = true)]
async fn a_late_renewal_with_the_same_lease_does_not_interrupt_a_command() {
    let state = state_after_a_late_renewal(30 * SECOND).await;

    assert_eq!(state, ["start", "paid"]);
}
