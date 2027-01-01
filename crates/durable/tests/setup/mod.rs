//! Tells a story step by step, such as a crash or an outage, and reports what came of it.
//! It runs on [`Memory`] with paused time, so the times are exact. [`Setup::race`] tells it
//! many times, with other delays of the storage that follow from a seed.

use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use durable::{
    AttemptUse, Cause, ClaimedTask, Cmd, Commit, Context, Engine, Failure, Handler, Instance,
    InstanceId, Lease, Memory, NewTask, OrgId, Outcome, Owner, Program, ProgramId, Schedule,
    Snapshot, Storage, Task, UserId, Worker, WorkerOptions,
};
use pretty_assertions::assert_eq;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

pub const OPTIONS: WorkerOptions = WorkerOptions::builder()
    .concurrency(NonZeroUsize::new(2).unwrap())
    .takeover_interval(Duration::ZERO)
    .takeover_jitter(Duration::ZERO)
    .max_attempts(NonZeroU32::new(4).unwrap())
    .min_backoff(seconds(10))
    .max_backoff(seconds(25))
    .unreadable_delay(seconds(40))
    .build();

pub const ONCE: NonZeroU32 = NonZeroU32::new(1).unwrap();

/// Longer than any story takes, so nothing is still running or delayed.
pub const TO_THE_END: Duration = seconds(1_000);

/// Of a request or an answer in a race.
const MAX_DELAY: Duration = Duration::from_millis(50);

/// How many times a race is run.
const RACES: u64 = 200;

pub const fn seconds(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

pub fn run(command: &str) -> Cmd<String> {
    Cmd::run(command.to_owned())
}

pub fn every_10_seconds() -> Schedule {
    Schedule::cron("*/10 * * * * *", "UTC").unwrap()
}

/// Starts the commands it is told to, and keeps what became of them.
pub struct Recorder;

#[derive(Clone)]
pub enum Event {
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
    /// Whether only renewing a lease fails.
    no_renewals: Arc<AtomicBool>,
    /// Whether the commit of a result takes longer than a lease.
    slow_results: Arc<AtomicBool>,
    /// In a race, decides how long each request and each answer takes.
    delays: Option<Arc<Mutex<StdRng>>>,
}

impl Unreliable {
    fn up(&self) -> io::Result<&Memory> {
        if self.down.load(Ordering::Relaxed) {
            return Err(io::Error::other("down"));
        }
        Ok(&self.memory)
    }

    /// Lets others go first, for up to this long. Does nothing outside of a race.
    async fn delay(&self, max: Duration) {
        if let Some(delays) = &self.delays {
            let delay = delays.lock().unwrap().random_range(Duration::ZERO..=max);
            sleep(delay).await;
        }
    }

    /// Takes a while to reach the storage, and again to come back with the answer.
    async fn call<T>(&self, operation: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        self.delay(MAX_DELAY).await;
        let answer = operation.await;
        self.delay(MAX_DELAY).await;
        answer
    }
}

impl Storage for Unreliable {
    type Error = io::Error;

    fn now(&self) -> SystemTime {
        self.memory.now()
    }

    async fn load(&self, program: &ProgramId, instance: &Instance) -> io::Result<Option<Snapshot>> {
        self.call(async {
            if self.no_loads.load(Ordering::Relaxed) {
                return Err(io::Error::other("no loads"));
            }
            Ok(self.up()?.load(program, instance).await.unwrap())
        })
        .await
    }

    async fn commit(&self, program: &ProgramId, commit: Commit) -> io::Result<Outcome> {
        self.call(async {
            let is_result = matches!(commit.cause, Cause::Task(_));
            if is_result && self.slow_results.load(Ordering::Relaxed) {
                sleep(OPTIONS.lease * 3).await;
            }
            Ok(self.up()?.commit(program, commit).await.unwrap())
        })
        .await
    }

    async fn stop(&self, program: &ProgramId, instance: &Instance) -> io::Result<bool> {
        self.call(async { Ok(self.up()?.stop(program, instance).await.unwrap()) })
            .await
    }

    async fn claim(
        &self,
        program: &ProgramId,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> io::Result<Vec<ClaimedTask>> {
        self.call(async {
            let claimed = self.up()?.claim(program, limit, max_leftovers, lease);
            Ok(claimed.await.unwrap())
        })
        .await
    }

    async fn reschedule(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> io::Result<bool> {
        self.call(async {
            let is_renewal = attempt == AttemptUse::Continues;
            if is_renewal && self.no_renewals.load(Ordering::Relaxed) {
                return Err(io::Error::other("no renewals"));
            }
            Ok(self.up()?.reschedule(lease, delay, attempt).await.unwrap())
        })
        .await
    }

    async fn finish(&self, lease: Lease) -> io::Result<bool> {
        self.call(async { Ok(self.up()?.finish(lease).await.unwrap()) })
            .await
    }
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

/// The same program in a newer release, whose state is no longer a list.
struct NewerState;

#[derive(Default, Serialize, Deserialize)]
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

    async fn handle(&self, ctx: &Context<Event>, mut task: Task<String>) -> io::Result<()> {
        // Tells its attempts from those of the older release.
        task.command.push_str(" in the newer release");
        Handler::<Recorder>::handle(self, ctx, task).await
    }
}

/// What is left of a story. By default, nothing has happened.
#[derive(Debug, Default, PartialEq)]
pub struct Report {
    /// When each attempt at a command started, such as `slow at 30s`.
    attempts: Vec<String>,
    /// Only its JSON, if this release cannot read it.
    state: Option<Vec<String>>,
    /// The commands that a worker could start now, and which attempt that would be.
    queue: Vec<String>,
    /// When each worker that was shut down has ended, in seconds.
    ended: Vec<u64>,
    /// The answers to the steps that start with `try`.
    answers: Vec<String>,
    commits: Option<i64>,
}

impl Report {
    pub fn attempts<const N: usize>(mut self, attempts: [&str; N]) -> Self {
        self.attempts = attempts.map(str::to_owned).into();
        self
    }

    pub fn state<const N: usize>(mut self, state: [&str; N]) -> Self {
        self.state = Some(state.map(str::to_owned).into());
        self
    }

    pub fn queue<const N: usize>(mut self, queue: [&str; N]) -> Self {
        self.queue = queue.map(str::to_owned).into();
        self
    }

    pub fn worker_ended_at(mut self, second: u64) -> Self {
        self.ended.push(second);
        self
    }

    pub fn answers<const N: usize>(mut self, answers: [&str; N]) -> Self {
        self.answers = answers.map(str::to_owned).into();
        self
    }

    pub fn commits(mut self, commits: i64) -> Self {
        self.commits = Some(commits);
        self
    }

    /// For a story in which it is open which worker comes first.
    pub fn without_times(mut self) -> Self {
        for attempt in &mut self.attempts {
            let end = attempt.rfind(" at ").unwrap();
            attempt.truncate(end);
        }
        self
    }

    /// For a race that also decides which of several commands comes first.
    pub fn in_any_order(mut self) -> Self {
        self.attempts.sort();
        self.state.iter_mut().for_each(|state| state.sort());
        self
    }

    /// For a race that also decides how many attempts there are.
    pub fn without_attempts(mut self) -> Self {
        self.attempts.clear();
        self
    }

    /// For a race that also decides what the resume comes before.
    pub fn without_the_resume(mut self) -> Self {
        let state = self.state.iter_mut();
        state.for_each(|state| state.retain(|entry| entry != "resumed done"));
        self
    }

    /// Of only this command.
    pub fn attempts_at(mut self, command: &str) -> Self {
        let prefix = format!("{command} at ");
        self.attempts.retain(|attempt| attempt.starts_with(&prefix));
        self
    }

    /// The second in which each attempt started.
    pub fn starts(&self) -> Vec<u64> {
        let start = |attempt: &String| {
            let (_, start) = attempt.rsplit_once(" at ").unwrap();
            start.strip_suffix('s').unwrap().parse::<u64>().unwrap()
        };
        self.attempts.iter().map(start).collect()
    }

    /// The seconds from the start of each attempt to that of the next one.
    pub fn waits(&self) -> Vec<u64> {
        let starts = self.starts();
        starts.windows(2).map(|pair| pair[1] - pair[0]).collect()
    }
}

#[derive(Clone)]
enum Step {
    Start(Cmd<String>),
    StartIn(&'static str, Cmd<String>),
    StartUnreadable,
    StartWithNewerState(Cmd<String>),
    StoreNewerState(String, Vec<NewTask>),
    SendOnce(&'static str),
    Worker(WorkerOptions),
    WorkerOfNewerRelease,
    Crash,
    ShutDown,
    Wait(Duration),
    SetDown(bool),
    SetNoLoads(bool),
    NoRenewals,
    SlowResults,
    Moment,
    Stop,
    StopFromAnotherProcess,
    Resume,
    ResumeFromAnotherProcess,
    TrySend(&'static str),
    TrySendOnce(&'static str),
    TryStop,
    TryResume,
    CountCommits,
}

/// The steps of a story about one instance, in order.
#[derive(Clone, Default)]
pub struct Setup {
    steps: Vec<Step>,
}

impl Setup {
    pub fn new() -> Self {
        Self::default()
    }

    fn step(mut self, step: Step) -> Self {
        self.steps.push(step);
        self
    }

    /// Sends an event that runs these commands.
    pub fn start(self, cmd: Cmd<String>) -> Self {
        self.step(Step::Start(cmd))
    }

    /// Like [`Self::start`], for an instance in another Org.
    pub fn start_in(self, org: &'static str, cmd: Cmd<String>) -> Self {
        self.step(Step::StartIn(org, cmd))
    }

    /// A newer release queues the command `7`, which this one cannot read.
    pub fn start_unreadable_command(self) -> Self {
        self.step(Step::StartUnreadable)
    }

    /// Like [`Self::start`], by a newer release whose state this one cannot read.
    pub fn start_with_newer_state(self, cmd: Cmd<String>) -> Self {
        self.step(Step::StartWithNewerState(cmd))
    }

    /// A newer release overwrites the state, so that this one cannot read it any more.
    pub fn store_newer_state(self) -> Self {
        self.step(Step::StoreNewerState("org".into(), Vec::new()))
    }

    /// This many instances in other Orgs, each with a command and a state that this release
    /// cannot read.
    pub fn unreadable_instances(mut self, count: usize) -> Self {
        for n in 0..count {
            let task = NewTask {
                id: Uuid::now_v7(),
                command: r#""a""#.into(),
                delay: Duration::ZERO,
                max_attempts: Some(ONCE),
            };
            self = self.step(Step::StoreNewerState(format!("org-{n}"), vec![task]));
        }
        self
    }

    /// Always uses the same event id.
    pub fn send_once(self, event: &'static str) -> Self {
        self.step(Step::SendOnce(event))
    }

    /// Starts one more worker, which the following steps are about.
    pub fn worker(self) -> Self {
        self.worker_with(OPTIONS)
    }

    pub fn worker_with(self, options: WorkerOptions) -> Self {
        self.step(Step::Worker(options))
    }

    pub fn worker_of_newer_release(self) -> Self {
        self.step(Step::WorkerOfNewerRelease)
    }

    /// The worker disappears without a trace.
    pub fn crash(self) -> Self {
        self.step(Step::Crash)
    }

    /// The worker starts nothing more, and ends once its commands are done.
    pub fn shut_down(self) -> Self {
        self.step(Step::ShutDown)
    }

    pub fn wait(self, duration: Duration) -> Self {
        self.step(Step::Wait(duration))
    }

    pub fn storage_goes_down(self) -> Self {
        self.step(Step::SetDown(true))
    }

    pub fn outage(self, duration: Duration) -> Self {
        let down = self.storage_goes_down().wait(duration);
        down.step(Step::SetDown(false))
    }

    /// An outage of nothing but loading an instance.
    pub fn no_loads_for(self, duration: Duration) -> Self {
        let down = self.step(Step::SetNoLoads(true)).wait(duration);
        down.step(Step::SetNoLoads(false))
    }

    /// From now on, no lease can be renewed.
    pub fn no_renewals(self) -> Self {
        self.step(Step::NoRenewals)
    }

    /// In a race, lets up to a few operations of the storage pass.
    pub fn moment(self) -> Self {
        self.step(Step::Moment)
    }

    /// From now on, storing the result of a command takes longer than a lease.
    pub fn slow_results(self) -> Self {
        self.step(Step::SlowResults)
    }

    pub fn stop(self) -> Self {
        self.step(Step::Stop)
    }

    pub fn stop_from_another_process(self) -> Self {
        self.step(Step::StopFromAnotherProcess)
    }

    pub fn resume(self) -> Self {
        self.step(Step::Resume)
    }

    pub fn resume_from_another_process(self) -> Self {
        self.step(Step::ResumeFromAnotherProcess)
    }

    pub fn try_send(self, event: &'static str) -> Self {
        self.step(Step::TrySend(event))
    }

    pub fn try_send_once(self, event: &'static str) -> Self {
        self.step(Step::TrySendOnce(event))
    }

    pub fn try_stop(self) -> Self {
        self.step(Step::TryStop)
    }

    pub fn try_resume(self) -> Self {
        self.step(Step::TryResume)
    }

    /// Adds the number of commits so far to the report.
    pub fn count_commits(self) -> Self {
        self.step(Step::CountCommits)
    }

    /// Plays all steps, lets this much more time pass, and reports.
    pub async fn execute(&self, rest: Duration) -> Report {
        self.tell(None, rest).await
    }

    /// Executes it with many seeds. Returns the distinct outcomes, as `outcome` sees them,
    /// each with the first seed that leads to it.
    pub async fn race(
        &self,
        rest: Duration,
        outcome: impl Fn(Report) -> Report,
    ) -> Vec<(u64, Report)> {
        let mut outcomes: Vec<(u64, Report)> = Vec::new();
        for seed in 0..RACES {
            let report = outcome(self.tell(Some(seed), rest).await);
            if outcomes.iter().all(|(_, known)| *known != report) {
                outcomes.push((seed, report));
            }
        }
        outcomes
    }

    async fn tell(&self, seed: Option<u64>, rest: Duration) -> Report {
        let mut story = Story::new(seed);
        for step in self.steps.clone() {
            story.play(step).await;
        }
        sleep(rest).await;
        story.end().await
    }
}

struct RunningWorker {
    task: JoinHandle<()>,
    shutdown: Option<oneshot::Sender<()>>,
}

/// One execution of a [`Setup`].
struct Story {
    engine: Engine<Recorder, Unreliable>,
    start: Instant,
    attempts: Arc<Mutex<Vec<String>>>,
    ended: Arc<Mutex<Vec<u64>>>,
    workers: Vec<RunningWorker>,
    answers: Vec<String>,
    commits: Option<i64>,
}

impl Story {
    fn new(seed: Option<u64>) -> Self {
        let delays = seed.map(|seed| Arc::new(Mutex::new(StdRng::seed_from_u64(seed))));
        let storage = Unreliable {
            delays,
            ..Unreliable::default()
        };
        Self {
            engine: Engine::new(Recorder, storage),
            start: Instant::now(),
            attempts: Arc::default(),
            ended: Arc::default(),
            workers: Vec::new(),
            answers: Vec::new(),
            commits: None,
        }
    }

    /// An engine that shares only the storage, like one in another process.
    fn other_process(&self) -> Engine<Recorder, Unreliable> {
        Engine::new(Recorder, self.engine.storage().clone())
    }

    fn start_worker<P>(&mut self, engine: Engine<P, Unreliable>, options: WorkerOptions)
    where
        P: Program,
        Actor: Handler<P>,
    {
        let (start, ended) = (self.start, self.ended.clone());
        let attempts = self.attempts.clone();
        let worker = Worker::new(engine, Actor { start, attempts }, options);
        let (shutdown, until) = oneshot::channel();
        let task = tokio::spawn(async move {
            worker.run(async { until.await.unwrap() }).await;
            ended.lock().unwrap().push(start.elapsed().as_secs());
        });
        let shutdown = Some(shutdown);
        self.workers.push(RunningWorker { task, shutdown });
    }

    /// The newer release, on the same storage.
    fn newer_release(&self) -> Engine<NewerState, Unreliable> {
        Engine::new(NewerState, self.engine.storage().clone())
    }

    async fn store_newer_state(&self, instance: Instance, tasks: Vec<NewTask>) {
        let (id, storage) = (Recorder.id(), self.engine.storage());
        let snapshot = storage.load(&id, &instance).await.unwrap();
        let commit = Commit {
            instance,
            base: snapshot.map(|snapshot| snapshot.version),
            state: r#"{"log":[]}"#.into(),
            tasks,
            cause: Cause::Unnamed,
        };
        let outcome = storage.commit(&id, commit).await.unwrap();
        assert_eq!(outcome, Outcome::Applied);
    }

    async fn play(&mut self, step: Step) {
        let (engine, instance) = (self.engine.clone(), instance());
        let done = |event: &str| Event::Done(event.into());
        match step {
            Step::Start(cmd) => engine.send(&instance, Event::Start(cmd)).await.unwrap(),
            Step::StartIn(org, cmd) => {
                let sent = engine.send(&instance_in(org), Event::Start(cmd)).await;
                sent.unwrap();
            }
            Step::StartWithNewerState(cmd) => {
                let newer = self.newer_release();
                newer.send(&instance, Event::Start(cmd)).await.unwrap();
            }
            Step::StoreNewerState(org, tasks) => {
                self.store_newer_state(instance_in(&org), tasks).await;
            }
            Step::StartUnreadable => {
                let newer = Engine::new(NewerRecorder, engine.storage().clone());
                newer.send(&instance, ()).await.unwrap();
            }
            Step::SendOnce(event) => {
                let sent = engine.send_once(&instance, Uuid::nil(), done(event));
                sent.await.unwrap();
            }
            Step::Worker(options) => self.start_worker(engine, options),
            Step::WorkerOfNewerRelease => self.start_worker(self.newer_release(), OPTIONS),
            Step::Crash => self.workers.pop().unwrap().task.abort(),
            Step::ShutDown => {
                let worker = self.workers.last_mut().unwrap();
                worker.shutdown.take().unwrap().send(()).unwrap();
            }
            Step::Wait(duration) => sleep(duration).await,
            Step::SetDown(down) => engine.storage().down.store(down, Ordering::Relaxed),
            Step::SetNoLoads(no_loads) => {
                engine.storage().no_loads.store(no_loads, Ordering::Relaxed);
            }
            Step::NoRenewals => {
                let no_renewals = &engine.storage().no_renewals;
                no_renewals.store(true, Ordering::Relaxed);
            }
            Step::Moment => engine.storage().delay(MAX_DELAY * 6).await,
            Step::SlowResults => {
                let slow_results = &engine.storage().slow_results;
                slow_results.store(true, Ordering::Relaxed);
            }
            Step::Stop => assert!(engine.stop(&instance).await.unwrap()),
            Step::StopFromAnotherProcess => {
                assert!(self.other_process().stop(&instance).await.unwrap());
            }
            Step::Resume => assert!(engine.resume(&instance).await.unwrap()),
            Step::ResumeFromAnotherProcess => {
                assert!(self.other_process().resume(&instance).await.unwrap());
            }
            Step::TrySend(event) => {
                let sent = engine.send(&instance, done(event)).await;
                self.answers.push(format!("send {event}: {sent:?}"));
            }
            Step::TrySendOnce(event) => {
                let sent = engine.send_once(&instance, Uuid::nil(), done(event));
                let sent = sent.await;
                self.answers.push(format!("send {event} once: {sent:?}"));
            }
            Step::TryStop => {
                let stopped = engine.stop(&instance).await;
                self.answers.push(format!("stop: {stopped:?}"));
            }
            Step::TryResume => {
                let resumed = engine.resume(&instance).await;
                self.answers.push(format!("resume: {resumed:?}"));
            }
            Step::CountCommits => {
                let snapshot = engine.storage().load(&Recorder.id(), &instance).await;
                self.commits = Some(snapshot.unwrap().unwrap().version);
            }
        }
    }

    async fn end(self) -> Report {
        for worker in self.workers {
            if worker.task.is_finished() {
                worker.task.await.expect("the worker does not panic");
            } else {
                // It must not go on during the next race.
                worker.task.abort();
            }
        }
        // Also readable while the storage is down.
        let memory = self.engine.storage().memory.clone();
        let claimed = memory.claim(&Recorder.id(), 100, 100, OPTIONS.lease).await;
        let queue = claimed.unwrap().into_iter().map(|task| {
            let command = task.command.trim_matches('"');
            format!("{command}, attempt {}", task.attempt)
        });
        let snapshot = memory.load(&Recorder.id(), &instance()).await.unwrap();
        let state = snapshot.map(|snapshot| {
            let state = serde_json::from_str(&snapshot.state);
            state.unwrap_or_else(|_| vec![snapshot.state])
        });
        let attempts = self.attempts.lock().unwrap().clone();
        let ended = self.ended.lock().unwrap().clone();
        Report {
            attempts,
            state,
            queue: queue.collect(),
            ended,
            answers: self.answers,
            commits: self.commits,
        }
    }
}

fn instance() -> Instance {
    instance_in("org")
}

fn instance_in(org: &str) -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new(org.into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("1".into()).unwrap(),
    }
}
