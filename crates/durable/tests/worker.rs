//! Runs a program on [`Memory`] with paused time, which jumps to the next timer as
//! soon as everything waits. So the times in these tests are exact.

use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use durable::{
    AttemptUse, ClaimedTask, Cmd, Commit, Driver, Engine, EngineOptions, Error, Failure, Handler,
    Instance, InstanceId, Lease, Memory, OrgId, Outcome, Owner, Program, ProgramId, Snapshot, Task,
    UserId,
};
use pretty_assertions::assert_eq;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};
use uuid::Uuid;

const OPTIONS: EngineOptions = EngineOptions {
    concurrency: NonZeroUsize::new(2).unwrap(),
    lease: Duration::from_secs(30),
    poll_interval: Duration::from_secs(1),
    max_attempts: NonZeroU32::new(4).unwrap(),
    min_backoff: Duration::from_secs(10),
    max_backoff: Duration::from_secs(25),
};

const ONCE: NonZeroU32 = NonZeroU32::new(1).unwrap();

/// Starts the commands it is told to, and keeps what became of them.
struct Recorder;

#[derive(Clone)]
enum Event {
    Start(Cmd<String>),
    Done(String),
    Failed(String, Failure),
}

impl Program for Recorder {
    type State = Vec<String>;
    type Event = Event;
    type Command = String;

    fn id(&self) -> ProgramId {
        ProgramId::new("recorder".into()).unwrap()
    }

    fn update(&self, event: Event, mut state: Vec<String>) -> (Cmd<String>, Vec<String>) {
        match event {
            Event::Start(cmd) => (cmd, state),
            Event::Done(command) => {
                // `a>b` runs `b` once `a` is done.
                let next = command.split_once('>').map(|(_, next)| next.to_owned());
                state.push(format!("{command} done"));
                (next.map_or_else(Cmd::none, Cmd::run), state)
            }
            Event::Failed(command, failure) => {
                state.push(format!("{command} {failure:?}"));
                (Cmd::none(), state)
            }
        }
    }

    fn failed(&self, command: String, failure: Failure) -> Event {
        Event::Failed(command, failure)
    }
}

/// Does what the name of a command says, and notes when each attempt starts.
struct Actor {
    start: Instant,
    attempts: Arc<Mutex<Vec<String>>>,
}

impl Handler<Recorder> for Actor {
    type Error = io::Error;

    async fn handle(&self, task: Task<String>) -> Result<Option<Event>, io::Error> {
        let (command, seconds) = (task.command, self.start.elapsed().as_secs());
        self.attempts
            .lock()
            .unwrap()
            .push(format!("{command} at {seconds}s"));
        match command.as_str() {
            "fail" => return Err(io::Error::other(format!("no luck {}", task.attempt))),
            "panic" => panic!("simulated crash"),
            "silent" => return Ok(None),
            "slow" => sleep(Duration::from_secs(100)).await,
            _ => {}
        }
        Ok(Some(Event::Done(command)))
    }
}

/// [`Memory`] with a switch that makes it fail.
#[derive(Clone, Default)]
struct Unreliable {
    memory: Memory,
    down: Arc<AtomicBool>,
}

impl Unreliable {
    fn up(&self) -> io::Result<&Memory> {
        if self.down.load(Ordering::Relaxed) {
            return Err(io::Error::other("down"));
        }
        Ok(&self.memory)
    }
}

impl Driver for Unreliable {
    type Error = io::Error;

    async fn load(&self, program: &ProgramId, instance: &Instance) -> io::Result<Option<Snapshot>> {
        Ok(self.up()?.load(program, instance).await.unwrap())
    }

    async fn commit(&self, program: &ProgramId, commit: Commit) -> io::Result<Outcome> {
        Ok(self.up()?.commit(program, commit).await.unwrap())
    }

    async fn claim(
        &self,
        program: &ProgramId,
        limit: usize,
        lease: Duration,
    ) -> io::Result<Vec<ClaimedTask>> {
        Ok(self.up()?.claim(program, limit, lease).await.unwrap())
    }

    async fn reschedule(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> io::Result<bool> {
        Ok(self.up()?.reschedule(lease, delay, attempt).await.unwrap())
    }

    async fn finish(&self, lease: Lease) -> io::Result<bool> {
        Ok(self.up()?.finish(lease).await.unwrap())
    }
}

struct Setup {
    engine: Engine<Recorder, Actor, Unreliable>,
    driver: Unreliable,
    attempts: Arc<Mutex<Vec<String>>>,
}

impl Setup {
    fn new() -> Self {
        let (driver, start) = (Unreliable::default(), Instant::now());
        let attempts = Arc::default();
        let actor = Actor {
            start,
            attempts: Arc::clone(&attempts),
        };
        Self {
            engine: Engine::new(Recorder, actor, driver.clone(), OPTIONS),
            driver,
            attempts,
        }
    }

    /// Runs the engine with an event that changes nothing, until it is aborted.
    fn worker(&self) -> JoinHandle<()> {
        let engine = self.engine.clone();
        tokio::spawn(async move {
            let Err(error) = engine.run(&instance(), Event::Start(Cmd::none())).await;
            panic!("{error}");
        })
    }

    async fn start(&self, cmd: Cmd<String>) {
        let event = Event::Start(cmd);
        self.engine.send(&instance(), event).await.unwrap();
    }

    fn set_down(&self, down: bool) {
        self.driver.down.store(down, Ordering::Relaxed);
    }

    async fn assert_state(&self, expected: &[&str]) {
        let state = self.engine.state(&instance()).await.unwrap();
        assert_eq!(state.unwrap(), expected);
    }

    fn assert_attempts(&self, expected: &[&str]) {
        assert_eq!(*self.attempts.lock().unwrap(), expected);
    }

    /// Whether the queue is empty, also of delayed and leased tasks.
    async fn assert_no_tasks_left(&self) {
        sleep(Duration::from_secs(1_000)).await;
        let id = Recorder.id();
        let tasks = self.driver.claim(&id, 1, OPTIONS.lease);
        assert_eq!(tasks.await.unwrap(), Vec::new());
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

fn run(command: &str) -> Cmd<String> {
    Cmd::run(command.to_owned())
}

async fn seconds(seconds: u64) {
    sleep(Duration::from_secs(seconds)).await;
}

#[tokio::test(start_paused = true)]
async fn an_instance_starts_with_its_first_event() {
    let setup = Setup::new();
    assert_eq!(setup.engine.state(&instance()).await.unwrap(), None);
    setup.start(Cmd::none()).await;
    setup.assert_state(&[]).await;
}

#[tokio::test(start_paused = true)]
async fn applies_an_event_with_the_same_id_once() {
    let setup = Setup::new();
    let instance = instance();
    for _ in 0..2 {
        let event = Event::Done("a".into());
        let sent = setup.engine.send_once(&instance, Uuid::nil(), event);
        sent.await.unwrap();
    }
    setup.assert_state(&["a done"]).await;
}

#[tokio::test(start_paused = true)]
async fn a_result_can_start_the_next_command() {
    let setup = Setup::new();
    setup.worker();
    seconds(5).await;
    setup.start(run("a>b")).await;

    // Less than the poll interval: a new task wakes the worker.
    sleep(Duration::from_millis(1)).await;
    setup.assert_attempts(&["a>b at 5s", "b at 5s"]);
    setup.assert_state(&["a>b done", "b done"]).await;
    setup.assert_no_tasks_left().await;
}

#[tokio::test(start_paused = true)]
async fn a_delay_outlives_the_worker() {
    let setup = Setup::new();
    let worker = setup.worker();
    setup
        .start(run("later").after(Duration::from_secs(3600)))
        .await;
    seconds(1800).await;
    worker.abort();
    setup.worker();

    seconds(1790).await;
    setup.assert_attempts(&[]);
    seconds(20).await;
    setup.assert_attempts(&["later at 3600s"]);
}

#[tokio::test(start_paused = true)]
async fn tells_the_program_after_the_last_failed_attempt() {
    let setup = Setup::new();
    setup.start(run("fail")).await;
    setup.worker();

    setup.assert_no_tasks_left().await;
    // Waits 10 s, then 20 s, then the maximum of 25 s instead of 40 s.
    setup.assert_attempts(&["fail at 0s", "fail at 10s", "fail at 30s", "fail at 55s"]);
    setup.assert_state(&[r#"fail Failed("no luck 4")"#]).await;
}

#[tokio::test(start_paused = true)]
async fn a_command_with_one_attempt_never_starts_twice() {
    let setup = Setup::new();
    let cmds = [run("fail"), run("panic")];
    setup.start(Cmd::batch(cmds).max_attempts(ONCE)).await;
    setup.worker();

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["fail at 0s", "panic at 0s"]);
    let expected = [r#"fail Failed("no luck 1")"#, "panic Interrupted"];
    setup.assert_state(&expected).await;
}

#[tokio::test(start_paused = true)]
async fn another_worker_takes_over_after_a_crash() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    let crashed = setup.worker();
    seconds(5).await;
    crashed.abort();
    setup.worker();

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 0s", "slow at 30s"]);
    setup.assert_state(&["slow done"]).await;
}

#[tokio::test(start_paused = true)]
async fn a_command_can_take_longer_than_a_lease() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    setup.worker();
    setup.worker();

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 0s"]);
    setup.assert_state(&["slow done"]).await;
}

#[tokio::test(start_paused = true)]
async fn a_command_without_an_event_is_done_too() {
    let setup = Setup::new();
    setup.start(run("silent")).await;
    setup.worker();

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["silent at 0s"]);
    setup.assert_state(&[]).await;
}

#[tokio::test(start_paused = true)]
async fn runs_no_more_commands_at_once_than_allowed() {
    let setup = Setup::new();
    setup.start(Cmd::batch(["slow"; 3].map(run))).await;
    setup.worker();

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 0s", "slow at 0s", "slow at 100s"]);
}

#[tokio::test(start_paused = true)]
async fn runs_what_its_event_and_others_have_queued() {
    let setup = Setup::new();
    setup.start(run("earlier")).await;
    let instance = instance();
    let running = setup.engine.run(&instance, Event::Start(run("own")));
    timeout(Duration::from_secs(5), running).await.unwrap_err();

    setup.assert_attempts(&["earlier at 0s", "own at 0s"]);
    setup.assert_state(&["earlier done", "own done"]).await;
}

#[tokio::test(start_paused = true)]
async fn does_not_run_when_its_event_cannot_be_sent() {
    let setup = Setup::new();
    setup.set_down(true);
    let instance = instance();
    let running = setup.engine.run(&instance, Event::Start(run("own")));
    let Err(error) = running.await;
    assert!(matches!(error, Error::Driver(_)), "{error:?}");
}

#[tokio::test(start_paused = true)]
async fn a_short_outage_does_not_repeat_work() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    setup.worker();

    // From before the result until after it, but shorter than a lease.
    seconds(95).await;
    setup.set_down(true);
    seconds(15).await;
    setup.set_down(false);

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 0s"]);
    setup.assert_state(&["slow done"]).await;
}

#[tokio::test(start_paused = true)]
async fn stops_a_command_when_its_lease_may_be_lost() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    setup.worker();

    // The last renewal is at 10 s, so by 40 s another worker may have the task.
    seconds(15).await;
    setup.set_down(true);
    seconds(45).await;
    setup.set_down(false);

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 0s", "slow at 60s"]);
    setup.assert_state(&["slow done"]).await;
}

/// The same program in a newer release, whose commands are no longer strings.
struct NewerRecorder;

impl Program for NewerRecorder {
    type State = Vec<String>;
    type Event = ();
    type Command = u32;

    fn id(&self) -> ProgramId {
        Recorder.id()
    }

    fn update(&self, (): (), state: Vec<String>) -> (Cmd<u32>, Vec<String>) {
        (Cmd::run(7).max_attempts(ONCE), state)
    }

    fn failed(&self, _: u32, _: Failure) {}
}

struct NewerActor;

impl Handler<NewerRecorder> for NewerActor {
    type Error = io::Error;

    async fn handle(&self, _: Task<u32>) -> Result<Option<()>, io::Error> {
        Ok(None)
    }
}

#[tokio::test(start_paused = true)]
async fn leaves_a_command_that_it_cannot_read_to_another_release() {
    let setup = Setup::new();
    let newer = Engine::new(NewerRecorder, NewerActor, setup.driver.clone(), OPTIONS);
    newer.send(&instance(), ()).await.unwrap();
    let older = setup.worker();
    seconds(200).await;
    older.abort();
    setup.assert_attempts(&[]);

    seconds(OPTIONS.max_backoff.as_secs()).await;
    let id = NewerRecorder.id();
    let claimed = setup.driver.claim(&id, 1, OPTIONS.lease);
    let claimed = claimed.await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!((claimed[0].command.as_str(), claimed[0].attempt), ("7", 1));
}
