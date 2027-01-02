//! A claim that takes longer than the lease: its command never starts without a lease, and
//! the attempt is given back. On a paused clock.

use std::convert::Infallible;
use std::fmt::Debug;
use std::future::pending;
use std::io;
use std::num::NonZeroU32;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use durable::{
    AttemptUse, ClaimedTask, Cmd, Commit, Context, Engine, Failure, Handler, Instance, InstanceId,
    Lease, Memory, OrgId, Outcome, Owner, Program, ProgramId, Snapshot, Storage, Task, UserId,
    Worker, WorkerOptions,
};
use pretty_assertions::assert_eq;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};
use tracing::field::{Field, Visit};
use tracing::span;
use tracing::subscriber::DefaultGuard;

/// Its state is the events so far. The first one starts a command.
struct Job {
    max_attempts: u32,
}

impl Program for Job {
    type State = Vec<String>;
    type Event = String;
    type Command = ();

    fn id(&self) -> ProgramId {
        ProgramId::new("job".into()).unwrap()
    }

    fn update(&self, event: String, mut state: Vec<String>) -> (Cmd<()>, Vec<String>) {
        let cmd = if event == "start" {
            Cmd::run(()).max_attempts(NonZeroU32::new(self.max_attempts).unwrap())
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

#[derive(Default)]
struct Calls {
    claims: usize,
    given_back: usize,
}

/// What comes of a call that gives an attempt back.
#[derive(Clone, Copy)]
enum GiveBack {
    Works,
    Fails,
    /// The first call takes 1 s, and each one 1 s longer than the one before.
    WorksSlowly,
    NeverEnds,
}

/// A `Memory` that stores some claims at once, but takes long to answer them.
#[derive(Clone)]
struct Slow {
    memory: Memory,
    /// The first claim is number 1.
    slow_claims: Range<usize>,
    claim_answer: Duration,
    give_back: GiveBack,
    /// Whether it never answers a call that reads a state or renews a lease.
    is_stuck: bool,
    calls: Arc<Mutex<Calls>>,
}

impl Storage for Slow {
    type Error = io::Error;

    fn now(&self) -> SystemTime {
        self.memory.now()
    }

    async fn load(&self, program: &ProgramId, id: &Instance) -> io::Result<Option<Snapshot>> {
        if self.is_stuck {
            pending::<()>().await;
        }
        Ok(self.memory.load(program, id).await.unwrap())
    }

    async fn commit(&self, program: &ProgramId, commit: Commit) -> io::Result<Outcome> {
        Ok(self.memory.commit(program, commit).await.unwrap())
    }

    async fn stop(&self, program: &ProgramId, id: &Instance) -> io::Result<bool> {
        Ok(self.memory.stop(program, id).await.unwrap())
    }

    async fn claim(
        &self,
        program: &ProgramId,
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    ) -> io::Result<Vec<ClaimedTask>> {
        let claim = self.memory.claim(program, limit, max_leftovers, lease);
        let tasks = claim.await.unwrap();
        let claims = {
            let mut calls = self.calls.lock().unwrap();
            calls.claims += 1;
            calls.claims
        };
        if self.slow_claims.contains(&claims) {
            sleep(self.claim_answer).await;
        }
        Ok(tasks)
    }

    async fn reschedule(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> io::Result<bool> {
        if attempt == AttemptUse::Unused {
            let calls = {
                let mut calls = self.calls.lock().unwrap();
                calls.given_back += 1;
                calls.given_back
            };
            match self.give_back {
                GiveBack::Works => {}
                GiveBack::Fails => return Err(io::Error::other("unreachable")),
                GiveBack::WorksSlowly => sleep(Duration::from_secs(calls as u64)).await,
                GiveBack::NeverEnds => pending().await,
            }
        } else if self.is_stuck {
            pending::<()>().await;
        }
        Ok(self.memory.reschedule(lease, delay, attempt).await.unwrap())
    }

    async fn finish(&self, lease: Lease) -> io::Result<bool> {
        Ok(self.memory.finish(lease).await.unwrap())
    }
}

/// Notes which attempt it is, and works for a while.
#[derive(Clone)]
struct Work {
    worker: &'static str,
    time: Duration,
    log: Arc<Mutex<Vec<String>>>,
}

impl Handler<Job> for Work {
    type Error = Infallible;

    async fn handle(&self, events: &Context<String>, task: Task<()>) -> Result<(), Infallible> {
        let line = format!("{} starts attempt {}", self.worker, task.attempt);
        self.log.lock().unwrap().push(line);
        sleep(self.time).await;
        events.dispatch("done".into());
        Ok(())
    }
}

/// Keeps the messages of all warnings and errors.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl Visit for Warnings {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            self.0.lock().unwrap().push(format!("{value:?}"));
        }
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.is_event() && *metadata.level() <= tracing::Level::WARN
    }

    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut self.clone());
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

fn instance(number: usize) -> Instance {
    let owner = Owner {
        org_id: OrgId::new("org".into()).unwrap(),
        user_id: UserId::new("user".into()).unwrap(),
    };
    let id = InstanceId::new(number.to_string()).unwrap();
    Instance { owner, id }
}

/// Worker A claims the command at 0 s, for 30 s, and gets the answer after 32 s.
struct Setup {
    /// Each of an instance of its own.
    commands: usize,
    max_attempts: u32,
    lease: Duration,
    takeover_interval: Duration,
    slow_claims: Range<usize>,
    claim_answer: Duration,
    give_back: GiveBack,
    is_stuck: bool,
    /// Whether a worker B shares the data from 1 s on, without any trouble.
    has_other_worker: bool,
    time: Duration,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            commands: 1,
            max_attempts: 1,
            lease: Duration::from_secs(30),
            takeover_interval: Duration::from_millis(100),
            slow_claims: 1..2,
            claim_answer: Duration::from_secs(32),
            give_back: GiveBack::Works,
            is_stuck: false,
            has_other_worker: false,
            time: Duration::from_secs(300),
        }
    }
}

#[derive(Debug, PartialEq)]
struct Report {
    starts: Vec<String>,
    /// Of all instances, one after another.
    state: Vec<String>,
    given_back: usize,
}

fn owned(lines: &[&str]) -> Vec<String> {
    lines.iter().map(|line| line.to_string()).collect()
}

impl Report {
    fn new(starts: &[&str], state: &[&str], given_back: usize) -> Self {
        Self {
            starts: owned(starts),
            state: owned(state),
            given_back,
        }
    }
}

impl Setup {
    /// What came of it, how many claims worker A sent, and the warnings.
    async fn execute(self) -> (Report, usize, Vec<String>) {
        // In each test, as `tracing` remembers for all threads if the first one that gets to
        // a log line has no use for it.
        let warnings = Warnings::default();
        let _guard = tracing::subscriber::set_default(warnings.clone());
        let (memory, log) = (Memory::default(), Arc::default());
        let job = || Job {
            max_attempts: self.max_attempts,
        };
        let healthy = Engine::new(job(), memory.clone());
        let calls = Arc::default();
        let slow = Slow {
            memory,
            slow_claims: self.slow_claims,
            claim_answer: self.claim_answer,
            give_back: self.give_back,
            is_stuck: self.is_stuck,
            calls: Arc::clone(&calls),
        };
        let work = |worker| Work {
            worker,
            time: Duration::from_secs(10),
            log: Arc::clone(&log),
        };
        let options = WorkerOptions::builder()
            .lease(self.lease)
            .takeover_interval(self.takeover_interval)
            .build();
        let instances: Vec<_> = (0..self.commands).map(instance).collect();
        for instance in &instances {
            healthy.send(instance, "start".into()).await.unwrap();
        }

        let a = Worker::new(Engine::new(job(), slow), work("A"), options);
        tokio::spawn(async move { a.run(pending()).await });
        sleep(Duration::from_secs(1)).await;
        if self.has_other_worker {
            let b = Worker::new(healthy.clone(), work("B"), options);
            tokio::spawn(async move { b.run(pending()).await });
        }
        sleep(self.time).await;
        let starts = log.lock().unwrap().clone();
        let mut state = Vec::new();
        for instance in &instances {
            state.extend(healthy.state(instance).await.unwrap().unwrap());
        }
        let calls = calls.lock().unwrap();
        let given_back = calls.given_back;
        let report = Report {
            starts,
            state,
            given_back,
        };
        let warnings = warnings.0.lock().unwrap().clone();
        (report, calls.claims, warnings)
    }
}

#[tokio::test(start_paused = true)]
async fn a_slow_claim_uses_up_no_attempt() {
    let (actual, ..) = Setup::default().execute().await;

    let expected = Report::new(&["A starts attempt 1"], &["start", "done"], 1);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_claim_as_long_as_the_lease_uses_up_no_attempt() {
    let setup = Setup {
        claim_answer: Duration::from_secs(30),
        ..Setup::default()
    };

    let (actual, ..) = setup.execute().await;

    let expected = Report::new(&["A starts attempt 1"], &["start", "done"], 1);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn several_slow_claims_use_up_no_attempt() {
    let setup = Setup {
        max_attempts: 2,
        slow_claims: 1..4,
        ..Setup::default()
    };

    let (actual, ..) = setup.execute().await;

    let expected = Report::new(&["A starts attempt 1"], &["start", "done"], 3);
    assert_eq!(actual, expected);
}

/// Worker B claims the task at 30 s, and still runs it when A gets its answer at 32 s.
#[tokio::test(start_paused = true)]
async fn a_slow_claim_changes_nothing_once_another_worker_has_the_task() {
    let setup = Setup {
        max_attempts: 2,
        has_other_worker: true,
        ..Setup::default()
    };

    let (actual, ..) = setup.execute().await;

    let expected = Report::new(&["B starts attempt 2"], &["start", "done"], 1);
    assert_eq!(actual, expected);
}

/// B cannot know that the attempt of A never started.
#[tokio::test(start_paused = true)]
async fn the_last_attempt_is_interrupted_if_another_worker_takes_it_over() {
    let setup = Setup {
        has_other_worker: true,
        ..Setup::default()
    };

    let (actual, ..) = setup.execute().await;

    let expected = Report::new(&[], &["start", "Interrupted"], 1);
    assert_eq!(actual, expected);
}

/// It is not tried again, as a late one could end the lease of the next claim.
#[tokio::test(start_paused = true)]
async fn an_attempt_counts_if_it_cannot_be_given_back() {
    let setup = Setup {
        max_attempts: 2,
        give_back: GiveBack::Fails,
        ..Setup::default()
    };

    let (actual, ..) = setup.execute().await;

    let expected = Report::new(&["A starts attempt 2"], &["start", "done"], 1);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn the_last_attempt_is_interrupted_if_it_cannot_be_given_back() {
    let setup = Setup {
        give_back: GiveBack::Fails,
        ..Setup::default()
    };

    let (actual, ..) = setup.execute().await;

    let expected = Report::new(&[], &["start", "Interrupted"], 1);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn no_claim_is_too_slow_for_the_longest_lease() {
    let setup = Setup {
        lease: Duration::MAX,
        claim_answer: Duration::from_secs(3600),
        time: Duration::from_secs(4000),
        ..Setup::default()
    };

    let (actual, ..) = setup.execute().await;

    let expected = Report::new(&["A starts attempt 1"], &["start", "done"], 0);
    assert_eq!(actual, expected);
}

/// A claim takes 32 s, and the next one comes 1 s later, after a `poll_interval`. So in an
/// hour, 109 are answered, and the next one is on its way.
#[tokio::test(start_paused = true)]
async fn a_command_waits_with_a_warning_for_each_claim_while_all_are_slow() {
    let setup = Setup {
        slow_claims: 1..usize::MAX,
        time: Duration::from_secs(3600),
        ..Setup::default()
    };

    let actual = setup.execute().await;

    let warnings = owned(&[NOT_STARTED; 109]);
    let expected = (Report::new(&[], &["start"], 109), 110, warnings);
    assert_eq!(actual, expected);
}

const NOT_STARTED: &str = "did not start a command, as the claim took longer than the lease";

/// The calls end one after another, and the leases of all ten tasks are over. So a claim
/// between two of them would take a task over, and report it as interrupted.
#[tokio::test(start_paused = true)]
async fn a_worker_takes_over_no_task_that_it_still_gives_back() {
    for takeover_interval in [Duration::from_millis(100), Duration::ZERO] {
        let setup = Setup {
            commands: 10,
            takeover_interval,
            give_back: GiveBack::WorksSlowly,
            ..Setup::default()
        };

        let (actual, _, warnings) = setup.execute().await;

        let (starts, state) = (["A starts attempt 1"; 10], ["start", "done"].repeat(10));
        let expected = (Report::new(&starts, &state, 10), vec![NOT_STARTED; 10]);
        assert_eq!((actual, warnings), (expected.0, owned(&expected.1)));
    }
}

#[tokio::test(start_paused = true)]
async fn the_attempts_of_all_tasks_count_if_none_can_be_given_back() {
    for (give_back, reason) in [
        (GiveBack::Fails, "giving it back failed"),
        (GiveBack::NeverEnds, "giving it back took too long"),
    ] {
        let setup = Setup {
            commands: 3,
            max_attempts: 2,
            give_back,
            ..Setup::default()
        };

        let (actual, _, mut warnings) = setup.execute().await;
        warnings.sort();

        let (starts, state) = (["A starts attempt 2"; 3], ["start", "done"].repeat(3));
        let counts =
            format!("an attempt may count although its command did not start, as {reason}");
        let expected = [[counts.as_str(); 3], [NOT_STARTED; 3]].concat();
        assert_eq!(actual, Report::new(&starts, &state, 3));
        assert_eq!(warnings, owned(&expected));
    }
}

/// It may have sent a renewal by then. If that arrived after the next claim, which would get
/// the same attempt number, it would renew the lease of that one.
#[tokio::test(start_paused = true)]
async fn an_attempt_counts_if_the_lease_ends_after_the_claim() {
    let setup = Setup {
        slow_claims: 1..1,
        is_stuck: true,
        time: Duration::from_secs(31),
        ..Setup::default()
    };

    let (actual, ..) = setup.execute().await;

    assert_eq!(actual, Report::new(&[], &["start"], 0));
}

/// Command 0 runs from 0 s on for 100 s. Commands 1 to 3 are claimed at 1 s, answered at 33 s
/// and never given back, which the worker waits for until 63 s.
struct Busy {
    engine: Engine<Job, Slow>,
    log: Arc<Mutex<Vec<String>>>,
    shutdown: oneshot::Sender<()>,
    worker: JoinHandle<()>,
    warnings: Warnings,
    _guard: DefaultGuard,
}

impl Busy {
    async fn at_40_s() -> Self {
        // In each test: see `Setup::execute`.
        let warnings = Warnings::default();
        let guard = tracing::subscriber::set_default(warnings.clone());
        let slow = Slow {
            memory: Memory::default(),
            slow_claims: 2..3,
            claim_answer: Duration::from_secs(32),
            give_back: GiveBack::NeverEnds,
            is_stuck: false,
            calls: Arc::default(),
        };
        let other_process = Engine::new(Job { max_attempts: 2 }, slow.memory.clone());
        let engine = Engine::new(Job { max_attempts: 2 }, slow);
        let log = Arc::default();
        let work = Work {
            worker: "A",
            time: Duration::from_secs(100),
            log: Arc::clone(&log),
        };
        let worker = Worker::new(engine.clone(), work, WorkerOptions::builder().build());
        let (shutdown, ended) = oneshot::channel();
        engine.send(&instance(0), "start".into()).await.unwrap();
        let worker = tokio::spawn(async move {
            let ended = async { ended.await.unwrap_or(()) };
            worker.run(ended).await;
        });
        sleep(Duration::from_millis(500)).await;
        for number in 1..4 {
            let other = instance(number);
            other_process.send(&other, "start".into()).await.unwrap();
        }
        sleep(Duration::from_millis(39_500)).await;
        Self {
            engine,
            log,
            shutdown,
            worker,
            warnings,
            _guard: guard,
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_command_goes_on_while_attempts_are_given_back() {
    let busy = Busy::at_40_s().await;
    sleep(Duration::from_secs(61)).await; // Until 101 s.

    let state = busy.engine.state(&instance(0)).await.unwrap().unwrap();

    let starts = ["A starts attempt 1", "A starts attempt 2"];
    let starts = [&starts[..], &starts[1..], &starts[1..]].concat();
    assert_eq!(*busy.log.lock().unwrap(), owned(&starts));
    assert_eq!(state, ["start", "done"]);
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_a_command_while_attempts_are_given_back() {
    let busy = Busy::at_40_s().await;
    busy.warnings.0.lock().unwrap().clear();

    busy.engine.stop(&instance(0)).await.unwrap();
    sleep(Duration::from_secs(1)).await;

    let dropped = "dropped a task that was stopped or lost its lease";
    assert_eq!(*busy.warnings.0.lock().unwrap(), [dropped]);
}

/// Like any command, command 0 may finish first.
#[tokio::test(start_paused = true)]
async fn a_shutdown_starts_nothing_more_while_attempts_are_given_back() {
    let busy = Busy::at_40_s().await;

    busy.shutdown.send(()).unwrap();
    timeout(Duration::from_secs(61), busy.worker)
        .await
        .expect("it ends with command 0, at 100 s")
        .unwrap();

    assert_eq!(*busy.log.lock().unwrap(), ["A starts attempt 1"]);
}

/// A call that never ends holds up a shutdown until `store_timeout` is over.
#[tokio::test(start_paused = true)]
async fn a_shutdown_waits_for_attempts_to_be_given_back() {
    let busy = Busy::at_40_s().await;
    busy.engine.stop(&instance(0)).await.unwrap();

    busy.shutdown.send(()).unwrap();
    let begun = Instant::now();
    busy.worker.await.unwrap();

    assert_eq!(begun.elapsed().as_secs(), 23);
}
