//! Runs a program on [`Memory`] with paused time, which jumps to the next timer as
//! soon as everything waits. So the times in these tests are exact.

use std::future::pending;
use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use durable::{
    AttemptUse, Cause, ClaimedTask, Cmd, Commit, Context, Engine, Error, Failure, Handler,
    Instance, InstanceId, Lease, Memory, NewTask, OrgId, Outcome, Owner, Program, ProgramId,
    Schedule, Snapshot, Storage, Task, UserId, Worker, WorkerOptions,
};
use pretty_assertions::assert_eq;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio::time::{Instant, advance, sleep};
use uuid::Uuid;

const OPTIONS: WorkerOptions = WorkerOptions::builder()
    .concurrency(NonZeroUsize::new(2).unwrap())
    .takeover_interval(Duration::ZERO)
    .takeover_jitter(Duration::ZERO)
    .max_attempts(NonZeroU32::new(4).unwrap())
    .min_backoff(Duration::from_secs(10))
    .max_backoff(Duration::from_secs(25))
    .unreadable_delay(Duration::from_secs(40))
    .build();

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
                if command.ends_with("tick") {
                    return (Cmd::run(command).at_next(&every_10_seconds()), state);
                }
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

    fn resumed(&self) -> Event {
        Event::Done("resumed".into())
    }
}

/// Does what the name of a command says, and notes when each attempt starts.
struct Actor {
    start: Instant,
    attempts: Arc<Mutex<Vec<String>>>,
}

impl Handler<Recorder> for Actor {
    type Error = io::Error;

    async fn handle(&self, ctx: &Context<Event>, task: Task<String>) -> io::Result<()> {
        let (command, seconds) = (task.command, self.start.elapsed().as_secs());
        self.attempts
            .lock()
            .unwrap()
            .push(format!("{command} at {seconds}s"));
        match command.as_str() {
            "fail" => return Err(io::Error::other(format!("no luck {}", task.attempt))),
            "panic" => panic!("simulated crash"),
            "silent" => return Ok(()),
            "steps" => {
                ctx.dispatch(Event::Done("one>next".into()));
                ctx.dispatch(Event::Done("two".into()));
            }
            "fail once" => {
                ctx.dispatch(Event::Done(format!("try {}", task.attempt)));
                if task.attempt == 1 {
                    return Err(io::Error::other("no luck"));
                }
            }
            "stream" => {
                ctx.dispatch(Event::Done("begin>next".into()));
                sleep(Duration::from_secs(50)).await;
                ctx.dispatch(Event::Done("middle".into()));
                sleep(Duration::from_secs(50)).await;
            }
            "burst" => {
                for event in ["x", "y", "z"] {
                    ctx.dispatch(Event::Done(event.into()));
                }
                sleep(Duration::from_secs(1)).await;
            }
            "slow" | "slow tick" => sleep(Duration::from_secs(100)).await,
            _ => {}
        }
        ctx.dispatch(Event::Done(command));
        Ok(())
    }
}

/// [`Memory`] with a switch that makes it fail, and one that makes it slow.
#[derive(Clone, Default)]
struct Unreliable {
    memory: Memory,
    down: Arc<AtomicBool>,
    /// Whether only loading an instance fails.
    no_loads: Arc<AtomicBool>,
    /// Whether the commit of a result takes longer than a lease.
    slow_results: Arc<AtomicBool>,
}

impl Unreliable {
    fn up(&self) -> io::Result<&Memory> {
        if self.down.load(Ordering::Relaxed) {
            return Err(io::Error::other("down"));
        }
        Ok(&self.memory)
    }
}

impl Storage for Unreliable {
    type Error = io::Error;

    fn now(&self) -> SystemTime {
        self.memory.now()
    }

    async fn load(&self, program: &ProgramId, instance: &Instance) -> io::Result<Option<Snapshot>> {
        if self.no_loads.load(Ordering::Relaxed) {
            return Err(io::Error::other("no loads"));
        }
        Ok(self.up()?.load(program, instance).await.unwrap())
    }

    async fn commit(&self, program: &ProgramId, commit: Commit) -> io::Result<Outcome> {
        let is_result = matches!(commit.cause, Cause::Task(_));
        if is_result && self.slow_results.load(Ordering::Relaxed) {
            sleep(OPTIONS.lease * 3).await;
        }
        Ok(self.up()?.commit(program, commit).await.unwrap())
    }

    async fn stop(&self, program: &ProgramId, instance: &Instance) -> io::Result<bool> {
        Ok(self.up()?.stop(program, instance).await.unwrap())
    }

    async fn claim(
        &self,
        program: &ProgramId,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> io::Result<Vec<ClaimedTask>> {
        let claimed = self.up()?.claim(program, limit, max_leftovers, lease);
        Ok(claimed.await.unwrap())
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
        self.worker_with(OPTIONS, shutdown)
    }

    fn worker_with(
        &self,
        options: WorkerOptions,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> JoinHandle<()> {
        let actor = Actor {
            start: self.start,
            attempts: self.attempts.clone(),
        };
        let worker = Worker::new(self.engine.clone(), actor, options);
        tokio::spawn(async move { worker.run(shutdown).await })
    }

    /// An engine that shares only the storage, like one in another process.
    fn other_process(&self) -> Engine<Recorder, Unreliable> {
        Engine::new(Recorder, self.engine.storage().clone())
    }

    async fn start(&self, cmd: Cmd<String>) {
        let event = Event::Start(cmd);
        self.engine.send(&instance(), event).await.unwrap();
    }

    fn set_down(&self, down: bool) {
        self.engine.storage().down.store(down, Ordering::Relaxed);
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
        let tasks = self.engine.storage().claim(&id, 1, 1, OPTIONS.lease);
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

fn every_10_seconds() -> Schedule {
    Schedule::cron("*/10 * * * * *", "UTC").unwrap()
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
async fn repeats_a_command_on_a_schedule() {
    let setup = Setup::new();
    setup.worker(pending());
    seconds(5).await;
    setup.start(run("tick").at_next(&every_10_seconds())).await;
    seconds(30).await;
    setup.assert_attempts(&["tick at 10s", "tick at 20s", "tick at 30s"]);
}

/// Moves the clock by hand and looks into the queue, without a worker.
#[tokio::test(start_paused = true)]
async fn a_scheduled_command_is_due_exactly_at_its_time() {
    let hours = |hours: u64| Duration::from_secs(hours * 3600);
    let millisecond = Duration::from_millis(1);
    let setup = Setup::new();
    let (id, storage) = (Recorder.id(), setup.engine.storage());
    let nine = Schedule::cron("0 9 * * *", "UTC").unwrap();

    // At nine o'clock, the next time is a day later.
    for wait in [hours(9), hours(24), hours(24)] {
        setup.start(run("backup").at_next(&nine)).await;
        advance(wait - millisecond).await;
        assert_eq!(storage.claim(&id, 1, 1, hours(1)).await.unwrap(), []);

        advance(millisecond).await;
        let claimed = storage.claim(&id, 1, 1, hours(1)).await.unwrap();
        assert_eq!(claimed.len(), 1);
        assert!(storage.finish(claimed[0].lease()).await.unwrap());
    }
    assert_eq!(storage.now(), UNIX_EPOCH + hours(9 + 24 + 24));
}

#[tokio::test(start_paused = true)]
async fn a_scheduled_command_skips_the_times_that_pass_while_it_runs() {
    let setup = Setup::new();
    setup.worker(pending());
    let cmd = run("slow tick").at_next(&every_10_seconds());
    setup.start(cmd).await;
    seconds(125).await;
    setup.assert_attempts(&["slow tick at 10s", "slow tick at 120s"]);
}

#[tokio::test(start_paused = true)]
async fn makes_up_once_for_the_times_that_pass_without_a_worker() {
    let setup = Setup::new();
    setup.start(run("tick").at_next(&every_10_seconds())).await;
    seconds(35).await;
    setup.worker(pending());
    seconds(10).await;
    setup.assert_attempts(&["tick at 35s", "tick at 40s"]);
}

#[tokio::test(start_paused = true)]
async fn a_delay_moves_a_scheduled_command_to_a_later_time() {
    let setup = Setup::new();
    setup.worker(pending());
    let (schedule, delay) = (every_10_seconds(), Duration::from_secs(15));
    let cmds = [
        run("a").after(delay).at_next(&schedule),
        run("b").at_next(&schedule).after(delay),
        run("c").after(delay),
    ];
    setup.start(Cmd::batch(cmds)).await;
    setup.assert_no_tasks_left().await;
    let mut attempts = setup.attempts.lock().unwrap().clone();
    attempts.sort();
    assert_eq!(attempts, ["a at 20s", "b at 20s", "c at 15s"]);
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

/// Leaves four tasks behind whose leases end at 30 s.
async fn crash_with_four_tasks(setup: &Setup) {
    setup.start(Cmd::batch(["slow"; 4].map(run))).await;
    let crashed = setup.worker_with(PACED, pending());
    seconds(5).await;
    crashed.abort();
    setup.assert_attempts(&["slow at 0s"; 4]);
    setup.attempts.lock().unwrap().clear();
}

const PACED: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::new(10).unwrap(),
    takeover_interval: Duration::from_secs(7),
    ..OPTIONS
};

#[tokio::test(start_paused = true)]
async fn takes_over_leftover_tasks_one_at_a_time() {
    let setup = Setup::new();
    crash_with_four_tasks(&setup).await;
    setup.worker_with(PACED, pending());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 30s", "slow at 37s", "slow at 44s", "slow at 51s"]);
    setup.assert_state(&["slow done"; 4]).await;
}

#[tokio::test(start_paused = true)]
async fn a_takeover_does_not_wait_for_the_next_poll() {
    let setup = Setup::new();
    crash_with_four_tasks(&setup).await;
    let options = WorkerOptions {
        poll_interval: Duration::from_secs(20),
        ..PACED
    };
    setup.worker_with(options, pending());

    // It looks at 5 s, 25 s and 45 s, and after that whenever it may take one over.
    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 45s", "slow at 52s", "slow at 59s", "slow at 66s"]);
}

#[tokio::test(start_paused = true)]
async fn the_longest_interval_stops_only_further_takeovers() {
    let setup = Setup::new();
    crash_with_four_tasks(&setup).await;
    let options = WorkerOptions {
        takeover_interval: Duration::MAX,
        takeover_jitter: Duration::from_secs(1),
        ..PACED
    };
    let worker = setup.worker_with(options, pending());

    seconds(995).await;
    setup.start(run("a")).await;
    seconds(1).await;
    assert!(!worker.is_finished());
    setup.assert_attempts(&["slow at 30s", "a at 1000s"]);
}

#[tokio::test(start_paused = true)]
async fn takes_over_all_at_once_without_an_interval() {
    let setup = Setup::new();
    crash_with_four_tasks(&setup).await;
    let options = WorkerOptions {
        takeover_interval: Duration::ZERO,
        takeover_jitter: Duration::from_secs(100),
        ..PACED
    };
    setup.worker_with(options, pending());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 30s"; 4]);
}

#[tokio::test(start_paused = true)]
async fn new_tasks_and_retries_do_not_wait_for_leftover_tasks() {
    let setup = Setup::new();
    crash_with_four_tasks(&setup).await;
    setup.worker_with(PACED, pending());

    seconds(26).await;
    let cmds = ["a", "b", "fail once"].map(run);
    setup.start(Cmd::batch(cmds)).await;
    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&[
        "slow at 30s",
        "a at 31s",
        "b at 31s",
        "fail once at 31s",
        "slow at 37s",
        "fail once at 41s",
        "slow at 44s",
        "slow at 51s",
    ]);
}

#[tokio::test(start_paused = true)]
async fn the_jitter_only_makes_a_takeover_later() {
    let mut waits = Vec::new();
    for _ in 0..20 {
        let setup = Setup::new();
        crash_with_four_tasks(&setup).await;
        let options = WorkerOptions {
            takeover_jitter: Duration::from_secs(5),
            ..PACED
        };
        setup.worker_with(options, pending());
        setup.assert_no_tasks_left().await;

        let attempts = setup.attempts.lock().unwrap();
        let starts: Vec<u64> = attempts
            .iter()
            .map(|attempt| {
                let start = attempt.strip_prefix("slow at ").unwrap();
                start.strip_suffix('s').unwrap().parse().unwrap()
            })
            .collect();
        assert_eq!(starts.len(), 4);
        assert_eq!(starts[0], 30);
        waits.extend(starts.windows(2).map(|pair| pair[1] - pair[0]));
    }
    // The starts are in whole seconds, so a wait can seem up to one second off.
    assert!(
        waits.iter().all(|wait| (6..=13).contains(wait)),
        "{waits:?}"
    );
    assert!(waits.iter().any(|wait| *wait != waits[0]), "{waits:?}");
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
async fn storing_a_result_can_take_longer_than_a_lease() {
    let setup = Setup::new();
    let storage = setup.engine.storage();
    storage.slow_results.store(true, Ordering::Relaxed);
    setup.worker(pending());
    setup.worker(pending());
    setup.start(run("a").max_attempts(ONCE)).await;
    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["a at 0s"]);
    setup.assert_state(&["a done"]).await;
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
async fn a_command_can_dispatch_several_events() {
    let setup = Setup::new();
    setup.start(run("steps")).await;
    setup.worker(pending());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["steps at 0s", "next at 0s"]);
    let expected = ["one>next done", "two done", "steps done", "next done"];
    setup.assert_state(&expected).await;

    // One commit each for the start, for `next`, and for all events of `steps`, which
    // returns without waiting after them.
    let storage = setup.engine.storage();
    let snapshot = storage.load(&Recorder.id(), &instance()).await.unwrap();
    assert_eq!(snapshot.unwrap().version, 3);
}

#[tokio::test(start_paused = true)]
async fn events_are_applied_while_the_command_runs() {
    let setup = Setup::new();
    setup.start(run("stream")).await;
    setup.worker(pending());

    seconds(1).await;
    setup.assert_attempts(&["stream at 0s", "next at 0s"]);
    setup.assert_state(&["begin>next done", "next done"]).await;
    seconds(50).await;
    let expected = ["begin>next done", "next done", "middle done"];
    setup.assert_state(&expected).await;

    setup.assert_no_tasks_left().await;
    let expected = [&expected[..], &["stream done"]].concat();
    setup.assert_state(&expected).await;
}

#[tokio::test(start_paused = true)]
async fn applied_events_survive_a_crash_and_can_repeat() {
    let setup = Setup::new();
    setup.start(run("stream")).await;
    let crashed = setup.worker(pending());
    seconds(5).await;
    crashed.abort();
    setup.assert_state(&["begin>next done", "next done"]).await;
    setup.worker(pending());

    setup.assert_no_tasks_left().await;
    let again = ["begin>next done", "next done", "middle done", "stream done"];
    let expected = [&again[..2], &again[..]].concat();
    setup.assert_state(&expected).await;
}

#[tokio::test(start_paused = true)]
async fn events_wait_for_a_short_outage_while_the_command_runs() {
    let setup = Setup::new();
    setup.start(run("stream")).await;
    setup.worker(pending());

    // The event at 50 s comes during the outage, the end at 100 s after it.
    seconds(45).await;
    setup.set_down(true);
    seconds(10).await;
    setup.set_down(false);
    seconds(5).await;
    let expected = ["begin>next done", "next done", "middle done"];
    setup.assert_state(&expected).await;

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["stream at 0s", "next at 0s"]);
}

#[tokio::test(start_paused = true)]
async fn the_events_of_a_failed_attempt_count() {
    let setup = Setup::new();
    setup.start(run("fail once")).await;
    setup.worker(pending());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["fail once at 0s", "fail once at 10s"]);
    setup
        .assert_state(&["try 1 done", "try 2 done", "fail once done"])
        .await;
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
async fn the_backoff_grows_by_the_configured_factor() {
    let setup = Setup::new();
    setup.start(run("fail")).await;
    let options = WorkerOptions {
        backoff_factor: NonZeroU32::new(3).unwrap(),
        max_backoff: Duration::from_secs(1_000),
        ..OPTIONS
    };
    setup.worker_with(options, pending());

    // Waits 10 s, then 30 s, then 90 s.
    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["fail at 0s", "fail at 10s", "fail at 40s", "fail at 130s"]);
}

#[tokio::test(start_paused = true)]
async fn more_renewals_survive_a_longer_outage() {
    // During the outage the lease of the start ends, but not that of a renewal at 8 s.
    for (renewals, attempts) in [
        (1, &["slow at 0s", "slow at 37s"][..]),
        (29, &["slow at 0s"][..]),
    ] {
        let setup = Setup::new();
        setup.start(run("slow")).await;
        let options = WorkerOptions {
            lease_renewals: NonZeroU32::new(renewals).unwrap(),
            ..OPTIONS
        };
        setup.worker_with(options, pending());
        sleep(Duration::from_millis(8_500)).await;
        setup.set_down(true);
        seconds(28).await;
        setup.set_down(false);

        setup.assert_no_tasks_left().await;
        setup.assert_attempts(attempts);
    }
}

#[tokio::test(start_paused = true)]
async fn applies_no_more_events_in_one_commit_than_allowed() {
    for (max, commits) in [(1, 5), (2, 4), (3, 3)] {
        let setup = Setup::new();
        setup.start(run("burst")).await;
        let options = WorkerOptions {
            max_event_batch: NonZeroUsize::new(max).unwrap(),
            ..OPTIONS
        };
        setup.worker_with(options, pending());

        // One commit each for the start and the end, and the rest for the burst.
        setup.assert_no_tasks_left().await;
        let storage = setup.engine.storage();
        let snapshot = storage.load(&Recorder.id(), &instance()).await.unwrap();
        assert_eq!(snapshot.unwrap().version, commits);
    }
}

#[tokio::test(start_paused = true)]
async fn gives_up_on_a_result_after_the_store_timeout() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    let options = WorkerOptions {
        store_timeout: Duration::from_secs(5),
        store_retry_interval: Duration::from_secs(2),
        ..OPTIONS
    };
    let worker = setup.worker_with(options, seconds(5));
    seconds(95).await;
    setup.set_down(true);

    // It tries at 100 s, 102 s, 104 s, and for the last time after the timeout.
    worker.await.unwrap();
    assert_eq!(setup.start.elapsed().as_secs(), 106);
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

    fn resumed(&self) {}
}

#[tokio::test(start_paused = true)]
async fn leaves_a_command_that_it_cannot_read_to_another_release() {
    let setup = Setup::new();
    let newer = Engine::new(NewerRecorder, setup.engine.storage().clone());
    newer.send(&instance(), ()).await.unwrap();
    let older = setup.worker(pending());
    seconds(200).await;
    older.abort();
    setup.assert_attempts(&[]);

    seconds(OPTIONS.unreadable_delay.as_secs()).await;
    let id = newer.program().id();
    let claimed = newer.storage().claim(&id, 1, 1, OPTIONS.lease);
    let claimed = claimed.await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!((claimed[0].command.as_str(), claimed[0].attempt), ("7", 1));
}

#[tokio::test(start_paused = true)]
async fn a_stop_interrupts_a_running_command_until_the_resume() {
    let setup = Setup::new();
    let later = run("later").after(Duration::from_secs(300));
    setup.start(Cmd::batch([run("slow"), later])).await;
    let worker = setup.worker(seconds(50));

    seconds(50).await;
    assert!(setup.engine.stop(&instance()).await.unwrap());
    // It finishes what it started, so it ends at once only if the command was dropped.
    worker.await.unwrap();
    assert_eq!(setup.start.elapsed().as_secs(), 50);

    setup.worker(pending());
    seconds(350).await;
    setup.assert_attempts(&["slow at 0s"]);
    setup.assert_state(&[]).await;

    assert!(setup.engine.resume(&instance()).await.unwrap());
    setup.assert_no_tasks_left().await;
    // The delay of the other command was over during the stop.
    let mut attempts = setup.attempts.lock().unwrap().clone();
    attempts.sort();
    assert_eq!(attempts, ["later at 400s", "slow at 0s", "slow at 400s"]);
    let expected = ["resumed done", "later done", "slow done"];
    setup.assert_state(&expected).await;
}

#[tokio::test(start_paused = true)]
async fn another_process_can_interrupt_a_command() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    let worker = setup.worker(seconds(1));

    seconds(5).await;
    assert!(setup.other_process().stop(&instance()).await.unwrap());
    // The worker notices when it renews the lease.
    worker.await.unwrap();
    assert_eq!(setup.start.elapsed().as_secs(), 10);
}

#[tokio::test(start_paused = true)]
async fn an_interrupted_command_reports_nothing_after_a_quick_resume() {
    let setup = Setup::new();
    setup.start(run("stream")).await;
    // Notices nothing by itself before the command dispatches its second event.
    let options = WorkerOptions {
        lease: Duration::from_secs(600),
        ..OPTIONS
    };
    setup.worker_with(options, pending());
    seconds(20).await;

    let other = setup.other_process();
    assert!(other.stop(&instance()).await.unwrap());
    assert!(other.resume(&instance()).await.unwrap());
    setup.assert_no_tasks_left().await;
    // The first attempt keeps its slot until its next event is refused.
    setup.assert_attempts(&["stream at 0s", "next at 0s", "stream at 20s", "next at 50s"]);
    let first = ["begin>next done", "next done", "resumed done"];
    let second = ["begin>next done", "next done", "middle done", "stream done"];
    setup.assert_state(&[&first[..], &second].concat()).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_refuses_a_result_that_is_being_stored() {
    let setup = Setup::new();
    let storage = setup.engine.storage();
    storage.slow_results.store(true, Ordering::Relaxed);
    setup.worker(pending());
    setup.start(run("a")).await;
    seconds(10).await;
    assert!(setup.engine.stop(&instance()).await.unwrap());
    seconds(10).await;
    assert!(setup.engine.resume(&instance()).await.unwrap());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["a at 0s", "a at 20s"]);
    setup.assert_state(&["resumed done", "a done"]).await;
}

#[tokio::test(start_paused = true)]
async fn a_command_with_one_attempt_does_not_start_again_after_a_stop() {
    let setup = Setup::new();
    setup.start(run("slow").max_attempts(ONCE)).await;
    setup.worker(pending());
    seconds(5).await;
    assert!(setup.engine.stop(&instance()).await.unwrap());
    assert!(setup.engine.resume(&instance()).await.unwrap());

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["slow at 0s"]);
    setup
        .assert_state(&["resumed done", "slow Interrupted"])
        .await;
}

#[tokio::test(start_paused = true)]
async fn a_stopped_instance_refuses_events() {
    let setup = Setup::new();
    let (engine, instance) = (&setup.engine, instance());
    let send = || engine.send_once(&instance, Uuid::nil(), Event::Done("a".into()));

    assert!(!engine.stop(&instance).await.unwrap());
    assert!(!engine.resume(&instance).await.unwrap());
    assert_eq!(engine.state(&instance).await.unwrap(), None);

    setup.start(Cmd::none()).await;
    assert!(engine.stop(&instance).await.unwrap());
    assert!(!engine.stop(&instance).await.unwrap());
    let refused = engine.send(&instance, Event::Done("b".into())).await;
    assert!(matches!(refused, Err(Error::Stopped)));
    assert!(matches!(send().await, Err(Error::Stopped)));

    assert!(engine.resume(&instance).await.unwrap());
    assert!(!engine.resume(&instance).await.unwrap());
    // Its id was not used up by the refusal.
    send().await.unwrap();
    setup.assert_state(&["resumed done", "a done"]).await;
}

/// The same program in a newer release, whose state is no longer a list.
struct NewerState;

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
struct Log {
    log: Vec<String>,
}

impl Program for NewerState {
    type State = Log;
    type Event = Event;
    type Command = String;

    fn id(&self) -> ProgramId {
        Recorder.id()
    }

    fn update(&self, event: Event, state: Log) -> (Cmd<String>, Log) {
        let (cmd, log) = Recorder.update(event, state.log);
        (cmd, Log { log })
    }

    fn failed(&self, command: String, failure: Failure) -> Event {
        Recorder.failed(command, failure)
    }

    fn resumed(&self) -> Event {
        Recorder.resumed()
    }
}

impl Handler<NewerState> for Actor {
    type Error = io::Error;

    async fn handle(&self, ctx: &Context<Event>, task: Task<String>) -> io::Result<()> {
        Handler::<Recorder>::handle(self, ctx, task).await
    }
}

fn instance_of(org: &str) -> Instance {
    let mut instance = instance();
    instance.owner.org_id = OrgId::new(org.into()).unwrap();
    instance
}

/// Stores a state that [`Recorder`] cannot read, as a newer release does.
async fn store_newer_state(setup: &Setup, instance: Instance, tasks: Vec<NewTask>) {
    let storage = setup.engine.storage();
    let snapshot = storage.load(&Recorder.id(), &instance).await.unwrap();
    let commit = Commit {
        instance,
        base: snapshot.map(|snapshot| snapshot.version),
        state: r#"{"log":[]}"#.into(),
        tasks,
        cause: Cause::Unnamed,
    };
    let outcome = storage.commit(&Recorder.id(), commit).await.unwrap();
    assert_eq!(outcome, Outcome::Applied);
}

/// Stores an instance with one command, and a state that [`Recorder`] cannot read.
async fn start_unreadable(setup: &Setup, org: &str, command: &str) {
    let task = NewTask {
        id: Uuid::now_v7(),
        command: format!("{command:?}"),
        delay: Duration::ZERO,
        max_attempts: Some(ONCE),
    };
    store_newer_state(setup, instance_of(org), vec![task]).await;
}

#[tokio::test(start_paused = true)]
async fn unreadable_states_do_not_hold_up_other_instances() {
    let setup = Setup::new();
    for n in 0..20 {
        start_unreadable(&setup, &format!("org-{n}"), "a").await;
    }
    setup.worker_with(WorkerOptions::builder().build(), pending());
    seconds(3_600).await;

    let mut waits = Vec::new();
    for n in 0..10 {
        let start = Instant::now();
        let command = format!("healthy {n}");
        setup.start(run(&command)).await;
        let has_started = |attempts: &[String]| attempts.iter().any(|a| a.starts_with(&command));
        while !has_started(&setup.attempts.lock().unwrap()) {
            sleep(Duration::from_millis(100)).await;
        }
        waits.push(start.elapsed().as_secs());
    }
    assert!(waits.iter().all(|wait| *wait < 5), "waited {waits:?} s");
}

#[tokio::test(start_paused = true)]
async fn leaves_an_instance_that_it_cannot_read_to_another_release() {
    let setup = Setup::new();
    start_unreadable(&setup, "org", "a").await;
    setup.worker(pending());
    seconds(100).await;
    setup.assert_attempts(&[]);
}

#[tokio::test(start_paused = true)]
async fn a_newer_release_runs_what_an_older_one_beside_it_cannot_read() {
    let setup = Setup::new();
    let newer = Engine::new(NewerState, setup.engine.storage().clone());
    let once = run("a").max_attempts(ONCE);
    newer.send(&instance(), Event::Start(once)).await.unwrap();

    // The older release is alone at first, and then works beside the newer one.
    setup.worker(seconds(130));
    seconds(60).await;
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let actor = Actor {
        start: setup.start,
        attempts: attempts.clone(),
    };
    let worker = Worker::new(newer.clone(), actor, OPTIONS);
    tokio::spawn(async move { worker.run(pending()).await });

    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&[]);
    assert_eq!(attempts.lock().unwrap().len(), 1);
    let expected = Log {
        log: vec!["a done".into()],
    };
    assert_eq!(newer.state(&instance()).await.unwrap(), Some(expected));
}

#[tokio::test(start_paused = true)]
async fn frees_the_slot_if_the_state_becomes_unreadable_while_the_command_runs() {
    let setup = Setup::new();
    setup.start(run("slow")).await;
    let options = WorkerOptions {
        concurrency: NonZeroUsize::new(1).unwrap(),
        ..OPTIONS
    };
    let worker = setup.worker_with(options, pending());
    seconds(50).await;
    store_newer_state(&setup, instance(), Vec::new()).await;
    let healthy = Event::Start(run("healthy"));
    let other = instance_of("other");
    setup.engine.send(&other, healthy).await.unwrap();

    seconds(350).await;
    setup.assert_attempts(&["slow at 0s", "healthy at 100s"]);

    // The command did start, so that attempt counts.
    worker.abort();
    seconds(OPTIONS.unreadable_delay.as_secs()).await;
    let id = Recorder.id();
    let claimed = setup.engine.storage().claim(&id, 1, 1, OPTIONS.lease);
    let attempts: Vec<_> = claimed.await.unwrap().iter().map(|t| t.attempt).collect();
    assert_eq!(attempts, [2]);
}

#[tokio::test(start_paused = true)]
async fn a_short_outage_before_a_command_starts_uses_no_attempt() {
    let setup = Setup::new();
    setup.start(run("a").max_attempts(ONCE)).await;
    let no_loads = setup.engine.storage().no_loads.clone();
    no_loads.store(true, Ordering::Relaxed);
    setup.worker(pending());
    seconds(5).await;
    setup.assert_attempts(&[]);

    no_loads.store(false, Ordering::Relaxed);
    setup.assert_no_tasks_left().await;
    assert_eq!(setup.attempts.lock().unwrap().len(), 1);
    setup.assert_state(&["a done"]).await;
}

#[tokio::test(start_paused = true)]
async fn stores_a_result_without_a_time_limit() {
    let setup = Setup::new();
    let options = WorkerOptions {
        store_timeout: Duration::MAX,
        ..OPTIONS
    };
    setup.worker_with(options, pending());
    setup.start(run("a")).await;
    setup.assert_no_tasks_left().await;
    setup.assert_attempts(&["a at 0s"]);
    setup.assert_state(&["a done"]).await;
}
