//! A claim that takes longer than the lease: its command never starts without a lease, and
//! the attempt is given back. On a paused clock.

use std::convert::Infallible;
use std::fmt::Debug;
use std::future::pending;
use std::io;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use durable::{
    AttemptUse, ClaimedTask, Cmd, Commit, Context, Engine, Failure, Handler, Instance, InstanceId,
    Lease, Memory, OrgId, Outcome, Owner, Program, ProgramId, Snapshot, Storage, Task, UserId,
    Worker, WorkerOptions,
};
use pretty_assertions::assert_eq;
use tokio::time::sleep;
use tracing::field::{Field, Visit};
use tracing::span;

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

/// A `Memory` that stores its first claims at once, but takes long to answer them.
#[derive(Clone)]
struct Slow {
    memory: Memory,
    slow_claims: usize,
    claim_answer: Duration,
    /// Whether it fails when an attempt is given back.
    keeps_attempts: bool,
    calls: Arc<Mutex<Calls>>,
}

impl Storage for Slow {
    type Error = io::Error;

    fn now(&self) -> SystemTime {
        self.memory.now()
    }

    async fn load(&self, program: &ProgramId, id: &Instance) -> io::Result<Option<Snapshot>> {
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
        if claims <= self.slow_claims {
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
            self.calls.lock().unwrap().given_back += 1;
            if self.keeps_attempts {
                return Err(io::Error::other("unreachable"));
            }
        }
        Ok(self.memory.reschedule(lease, delay, attempt).await.unwrap())
    }

    async fn finish(&self, lease: Lease) -> io::Result<bool> {
        Ok(self.memory.finish(lease).await.unwrap())
    }
}

/// Works for 10 s, and notes which attempt it is.
#[derive(Clone)]
struct Work {
    worker: &'static str,
    log: Arc<Mutex<Vec<String>>>,
}

impl Handler<Job> for Work {
    type Error = Infallible;

    async fn handle(&self, events: &Context<String>, task: Task<()>) -> Result<(), Infallible> {
        let line = format!("{} starts attempt {}", self.worker, task.attempt);
        self.log.lock().unwrap().push(line);
        sleep(Duration::from_secs(10)).await;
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

/// Worker A claims the command at 0 s, for 30 s, and gets the answer after 32 s.
struct Setup {
    max_attempts: u32,
    lease: Duration,
    slow_claims: usize,
    claim_answer: Duration,
    keeps_attempts: bool,
    /// Whether a worker B shares the data from 1 s on, without any trouble.
    has_other_worker: bool,
    time: Duration,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            lease: Duration::from_secs(30),
            slow_claims: 1,
            claim_answer: Duration::from_secs(32),
            keeps_attempts: false,
            has_other_worker: false,
            time: Duration::from_secs(300),
        }
    }
}

#[derive(Debug, PartialEq)]
struct Report {
    starts: Vec<String>,
    state: Vec<String>,
    given_back: usize,
}

impl Report {
    fn new(starts: &[&str], state: &[&str], given_back: usize) -> Self {
        let owned = |lines: &[&str]| lines.iter().map(|line| line.to_string()).collect();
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
            keeps_attempts: self.keeps_attempts,
            calls: Arc::clone(&calls),
        };
        let work = |worker| Work {
            worker,
            log: Arc::clone(&log),
        };
        let options = WorkerOptions::builder().lease(self.lease).build();
        let owner = Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        };
        let id = InstanceId::new("1".into()).unwrap();
        let instance = Instance { owner, id };
        healthy.send(&instance, "start".into()).await.unwrap();

        let a = Worker::new(Engine::new(job(), slow), work("A"), options);
        tokio::spawn(async move { a.run(pending()).await });
        sleep(Duration::from_secs(1)).await;
        if self.has_other_worker {
            let b = Worker::new(healthy.clone(), work("B"), options);
            tokio::spawn(async move { b.run(pending()).await });
        }
        sleep(self.time).await;
        let starts = log.lock().unwrap().clone();
        let state = healthy.state(&instance).await.unwrap().unwrap();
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
        slow_claims: 3,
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
        keeps_attempts: true,
        ..Setup::default()
    };

    let (actual, ..) = setup.execute().await;

    let expected = Report::new(&["A starts attempt 2"], &["start", "done"], 1);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn the_last_attempt_is_interrupted_if_it_cannot_be_given_back() {
    let setup = Setup {
        keeps_attempts: true,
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

/// In an hour, 112 claims of 32 s are answered, and the next one is on its way.
#[tokio::test(start_paused = true)]
async fn a_command_waits_with_a_warning_for_each_claim_while_all_are_slow() {
    let setup = Setup {
        slow_claims: usize::MAX,
        time: Duration::from_secs(3600),
        ..Setup::default()
    };

    let actual = setup.execute().await;

    let warning = "did not start a command, as the claim took longer than the lease";
    let warnings = vec![warning.to_owned(); 112];
    let expected = (Report::new(&[], &["start"], 112), 113, warnings);
    assert_eq!(actual, expected);
}
