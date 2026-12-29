//! Runs a program on [`Memory`] with paused time, which jumps to the next timer as
//! soon as everything waits. So the times in these tests are exact.

use std::collections::VecDeque;
use std::future::pending;
use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use durable::{
    AttemptUse, ClaimedTask, Cmd, Commit, Driver, Engine, Failure, Handler, Instance, InstanceId,
    Lease, Memory, OrgId, Outcome, Owner, Program, Seed, Snapshot, Task, UserId, Worker,
    WorkerOptions,
};
use pretty_assertions::assert_eq;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

const OPTIONS: WorkerOptions = WorkerOptions {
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

    fn name(&self) -> &str {
        "recorder"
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

type Seeds = VecDeque<io::Result<Seed<Event>>>;

/// Does what the name of a command says, and notes when each attempt starts.
struct Actor {
    start: Instant,
    attempts: Arc<Mutex<Vec<String>>>,
    /// Without any, it only serves events that others send.
    seeds: Option<Mutex<Seeds>>,
}

impl Handler<Recorder> for Actor {
    type Error = io::Error;

    async fn seed(&self) -> io::Result<Option<Seed<Event>>> {
        match &self.seeds {
            Some(seeds) => seeds.lock().unwrap().pop_front().transpose(),
            None => pending().await,
        }
    }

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

    async fn load<P: Program>(
        &self,
        program: &P,
        instance: &Instance,
    ) -> io::Result<Option<Snapshot<P::State>>> {
        Ok(self.up()?.load(program, instance).await.unwrap())
    }

    async fn commit<P: Program>(
        &self,
        program: &P,
        commit: Commit<P::State, P::Command>,
    ) -> io::Result<Outcome> {
        Ok(self.up()?.commit(program, commit).await.unwrap())
    }

    async fn claim<P: Program>(
        &self,
        program: &P,
        limit: usize,
        lease: Duration,
    ) -> io::Result<Vec<ClaimedTask<P::Command>>> {
        Ok(self.up()?.claim(program, limit, lease).await.unwrap())
    }

    async fn has_tasks<P: Program>(
        &self,
        program: &P,
        instance: Option<&Instance>,
    ) -> io::Result<bool> {
        Ok(self.up()?.has_tasks(program, instance).await.unwrap())
    }

    async fn renew(&self, lease: Lease, duration: Duration) -> io::Result<bool> {
        Ok(self.up()?.renew(lease, duration).await.unwrap())
    }

    async fn put_back(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> io::Result<bool> {
        Ok(self.up()?.put_back(lease, delay, attempt).await.unwrap())
    }

    async fn finish(&self, lease: Lease) -> io::Result<bool> {
        Ok(self.up()?.finish(lease).await.unwrap())
    }
}

struct Setup {
    engine: Engine<Recorder, Unreliable>,
    start: Instant,
    attempts: Arc<Mutex<Vec<String>>>,
}

impl Setup {
    fn new() -> Self {
        Self {
            engine: Engine::new(Recorder, Unreliable::default()),
            start: Instant::now(),
            attempts: Arc::default(),
        }
    }

    /// A worker that runs until the shutdown completes.
    fn worker(&self, shutdown: impl Future<Output = ()> + Send + 'static) -> JoinHandle<()> {
        self.spawn(None, shutdown)
    }

    /// A worker that reads these events, and runs until nothing is left to do.
    fn seeded<const N: usize>(&self, seeds: [io::Result<Seed<Event>>; N]) -> JoinHandle<()> {
        self.spawn(Some(Mutex::new(seeds.into())), pending())
    }

    fn spawn(
        &self,
        seeds: Option<Mutex<Seeds>>,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> JoinHandle<()> {
        let actor = Actor {
            start: self.start,
            attempts: self.attempts.clone(),
            seeds,
        };
        let worker = Worker::new(self.engine.clone(), actor, OPTIONS);
        tokio::spawn(async move { worker.run(shutdown).await })
    }

    async fn start(&self, cmd: Cmd<String>) {
        let event = Event::Start(cmd);
        self.engine.send(&instance(), event).await.unwrap();
    }

    fn set_down(&self, down: bool) {
        self.engine.driver().down.store(down, Ordering::Relaxed);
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
        let tasks = self.engine.driver().claim(&Recorder, 1, OPTIONS.lease);
        assert_eq!(tasks.await.unwrap(), Vec::new());
    }
}

fn instance() -> Instance {
    instance_named("1")
}

fn instance_named(id: &str) -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new(id.into()).unwrap(),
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
    setup.worker(pending());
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
    let worker = setup.worker(pending());
    setup
        .start(run("later").after(Duration::from_secs(3600)))
        .await;
    seconds(1800).await;
    worker.abort();
    setup.worker(pending());

    seconds(1790).await;
    setup.assert_attempts(&[]);
    seconds(20).await;
    setup.assert_attempts(&["later at 3600s"]);
}

#[tokio::test(start_paused = true)]
async fn tells_the_program_after_the_last_failed_attempt() {
    let setup = Setup::new();
    setup.start(run("fail")).await;
    setup.worker(pending());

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
    setup.worker(pending());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["fail at 0s", "panic at 0s"]);
    let expected = [r#"fail Failed("no luck 1")"#, "panic Interrupted"];
    setup.assert_state(&expected).await;
}

#[tokio::test(start_paused = true)]
async fn another_worker_takes_over_after_a_crash() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    let crashed = setup.worker(pending());
    seconds(5).await;
    crashed.abort();
    setup.worker(pending());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 0s", "slow at 30s"]);
    setup.assert_state(&["slow done"]).await;
}

#[tokio::test(start_paused = true)]
async fn a_command_can_take_longer_than_a_lease() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    setup.worker(pending());
    setup.worker(pending());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 0s"]);
    setup.assert_state(&["slow done"]).await;
}

#[tokio::test(start_paused = true)]
async fn a_command_without_an_event_is_done_too() {
    let setup = Setup::new();
    setup.start(run("silent")).await;
    setup.worker(pending());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["silent at 0s"]);
    setup.assert_state(&[]).await;
}

#[tokio::test(start_paused = true)]
async fn runs_no_more_commands_at_once_than_allowed() {
    let setup = Setup::new();
    setup.start(Cmd::batch(["slow"; 3].map(run))).await;
    setup.worker(pending());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 0s", "slow at 0s", "slow at 100s"]);
}

#[tokio::test(start_paused = true)]
async fn shutting_down_finishes_what_has_started() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    let worker = setup.worker(seconds(5));
    seconds(10).await;
    setup.start(run("late")).await;

    worker.await.unwrap();
    assert_eq!(setup.start.elapsed().as_secs(), 100);
    setup.assert_state(&["slow done"]).await;
    setup.assert_attempts(&["slow at 0s"]);
}

#[tokio::test(start_paused = true)]
async fn a_short_outage_does_not_repeat_work() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    setup.worker(pending());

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
    setup.worker(pending());

    // The last renewal is at 10 s, so by 40 s another worker may have the task.
    seconds(15).await;
    setup.set_down(true);
    seconds(45).await;
    setup.set_down(false);

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 0s", "slow at 60s"]);
    setup.assert_state(&["slow done"]).await;
}

#[tokio::test(start_paused = true)]
async fn parallel_executions_overlap() {
    let setup = Setup::new();
    let seeds = ["1", "2"].map(|id| {
        let event = Event::Start(run("slow"));
        Ok(Seed::parallel(instance_named(id), event))
    });

    setup.seeded(seeds).await.unwrap();
    assert_eq!(setup.start.elapsed().as_secs(), 100);
    setup.assert_attempts(&["slow at 0s", "slow at 0s"]);
}

#[tokio::test(start_paused = true)]
async fn an_execution_in_sequence_ends_before_the_next_starts() {
    let setup = Setup::new();
    let later = run("a>b").after(Duration::from_secs(50));
    let seeds = [("1", later), ("2", run("slow")), ("3", run("c"))].map(|(id, cmd)| {
        let event = Event::Start(cmd);
        Ok(Seed::sequence(instance_named(id), event))
    });

    setup.seeded(seeds).await.unwrap();
    setup.assert_attempts(&["a>b at 50s", "b at 50s", "slow at 50s", "c at 150s"]);
    assert_eq!(setup.start.elapsed().as_secs(), 150);
}

#[tokio::test(start_paused = true)]
async fn a_sequence_does_not_wait_for_other_instances() {
    let setup = Setup::new();
    let slow = Seed::parallel(instance_named("1"), Event::Start(run("slow")));
    let seeds = ["a", "b"].map(|command| {
        let event = Event::Start(run(command));
        Ok(Seed::sequence(instance_named("2"), event))
    });
    let [a, b] = seeds;

    setup.seeded([Ok(slow), a, b]).await.unwrap();
    setup.assert_attempts(&["slow at 0s", "a at 0s", "b at 0s"]);
    assert_eq!(setup.start.elapsed().as_secs(), 100);
}

#[tokio::test(start_paused = true)]
async fn without_more_events_it_ends_once_no_tasks_are_left() {
    let setup = Setup::new();
    setup
        .start(run("a>slow").after(Duration::from_secs(50)))
        .await;

    setup.seeded([]).await.unwrap();
    assert_eq!(setup.start.elapsed().as_secs(), 150);
    setup.assert_state(&["a>slow done", "slow done"]).await;
}

#[tokio::test(start_paused = true)]
async fn an_event_that_is_read_again_applies_once() {
    let setup = Setup::new();
    let seed = Seed::sequence(instance(), Event::Start(run("slow")));
    let crashed = setup.seeded([Ok(seed.clone())]);
    seconds(5).await;
    crashed.abort();

    // The next one still waits for the execution of the first.
    let next = Seed::parallel(instance(), Event::Start(run("a")));
    setup.seeded([Ok(seed), Ok(next)]).await.unwrap();
    setup.assert_attempts(&["slow at 0s", "slow at 30s", "a at 130s"]);
    setup.assert_state(&["slow done", "a done"]).await;
}

#[tokio::test(start_paused = true)]
async fn tries_again_to_read_and_to_store_an_event() {
    let setup = Setup::new();
    let seed = Seed::parallel(instance(), Event::Start(run("a")));
    let worker = setup.seeded([Err(io::Error::other("unreadable")), Ok(seed)]);

    // The second read is at 10 s, and the second store at 20 s.
    seconds(5).await;
    setup.set_down(true);
    seconds(10).await;
    setup.set_down(false);

    worker.await.unwrap();
    setup.assert_attempts(&["a at 20s"]);
    setup.assert_state(&["a done"]).await;
}

#[tokio::test(start_paused = true)]
async fn shutting_down_reads_no_more_events() {
    let setup = Setup::new();
    let seeds = ["slow", "a"].map(|command| {
        let event = Event::Start(run(command));
        Ok(Seed::sequence(instance(), event))
    });
    let worker = setup.spawn(Some(Mutex::new(seeds.into())), seconds(5));

    worker.await.unwrap();
    assert_eq!(setup.start.elapsed().as_secs(), 100);
    setup.assert_attempts(&["slow at 0s"]);
}

/// The same program in a newer release, whose commands are no longer strings.
struct NewerRecorder;

impl Program for NewerRecorder {
    type State = Vec<String>;
    type Event = ();
    type Command = u32;

    fn name(&self) -> &str {
        Recorder.name()
    }

    fn update(&self, (): (), state: Vec<String>) -> (Cmd<u32>, Vec<String>) {
        (Cmd::run(7).max_attempts(ONCE), state)
    }

    fn failed(&self, _: u32, _: Failure) {}
}

#[tokio::test(start_paused = true)]
async fn leaves_a_command_that_it_cannot_read_to_another_release() {
    let setup = Setup::new();
    let newer = Engine::new(NewerRecorder, setup.engine.driver().clone());
    newer.send(&instance(), ()).await.unwrap();
    let older = setup.worker(pending());
    seconds(200).await;
    older.abort();
    setup.assert_attempts(&[]);

    seconds(OPTIONS.max_backoff.as_secs()).await;
    let claimed = newer.driver().claim(newer.program(), 1, OPTIONS.lease);
    let claimed = claimed.await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!((claimed[0].command.as_str(), claimed[0].attempt), ("7", 1));
}
