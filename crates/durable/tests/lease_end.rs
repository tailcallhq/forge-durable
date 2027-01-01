//! A worker that cannot renew a lease drops its handler once the lease ends, as another
//! worker takes the task over from then on. Until then, it tries again. On a paused clock.

use std::convert::Infallible;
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
use tokio::time::{Instant, sleep};

/// Its state is the events so far. The first one starts a command.
struct Job {
    max_attempts: NonZeroU32,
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
            Cmd::run(()).max_attempts(self.max_attempts)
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

/// A `Memory` that cannot be reached for a while from 5 s on, except to stop an instance.
#[derive(Clone)]
struct Flaky {
    memory: Memory,
    begun: Instant,
    /// The second from which it can be reached again.
    back_at: u64,
    /// How long each call takes to fail.
    error_after: Duration,
    /// How long the answer to a claim takes, once the tasks are claimed.
    claim_answer: Duration,
}

impl Flaky {
    async fn reach(&self) -> io::Result<&Memory> {
        if (5..self.back_at).contains(&self.begun.elapsed().as_secs()) {
            sleep(self.error_after).await;
            return Err(io::Error::other("timeout"));
        }
        Ok(&self.memory)
    }
}

impl Storage for Flaky {
    type Error = io::Error;

    fn now(&self) -> SystemTime {
        self.memory.now()
    }

    async fn load(&self, program: &ProgramId, id: &Instance) -> io::Result<Option<Snapshot>> {
        Ok(self.reach().await?.load(program, id).await.unwrap())
    }

    async fn commit(&self, program: &ProgramId, commit: Commit) -> io::Result<Outcome> {
        Ok(self.reach().await?.commit(program, commit).await.unwrap())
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
        let memory = self.reach().await?;
        let tasks = memory.claim(program, limit, max_leftovers, lease).await;
        sleep(self.claim_answer).await;
        Ok(tasks.unwrap())
    }

    async fn reschedule(
        &self,
        lease: Lease,
        delay: Duration,
        attempt: AttemptUse,
    ) -> io::Result<bool> {
        let memory = self.reach().await?;
        Ok(memory.reschedule(lease, delay, attempt).await.unwrap())
    }

    async fn finish(&self, lease: Lease) -> io::Result<bool> {
        Ok(self.reach().await?.finish(lease).await.unwrap())
    }
}

/// Works for 60 s, and notes when it starts and ends, also if it is dropped.
#[derive(Clone)]
struct Work {
    worker: &'static str,
    begun: Instant,
    log: Arc<Mutex<Vec<String>>>,
}

impl Work {
    fn note(&self, what: &str) {
        let line = format!(
            "{} {what} at {}s",
            self.worker,
            self.begun.elapsed().as_secs()
        );
        self.log.lock().unwrap().push(line);
    }
}

struct End(Work);

impl Drop for End {
    fn drop(&mut self) {
        self.0.note("ends");
    }
}

impl Handler<Job> for Work {
    type Error = Infallible;

    async fn handle(&self, _: &Context<String>, _: Task<()>) -> Result<(), Infallible> {
        self.note("starts");
        let _end = End(self.clone());
        sleep(Duration::from_secs(60)).await;
        Ok(())
    }
}

fn instance(id: &str) -> Instance {
    let owner = Owner {
        org_id: OrgId::new("org".into()).unwrap(),
        user_id: UserId::new("user".into()).unwrap(),
    };
    let id = InstanceId::new(id.into()).unwrap();
    Instance { owner, id }
}

/// Worker A has a flaky storage and claims the command at 0 s, for 30 s. Worker B shares
/// the data, has no trouble, and looks for tasks from 1.5 s on.
struct Setup {
    max_attempts: u32,
    back_at: u64,
    error_after: Duration,
    claim_answer: Duration,
    stops_another: bool,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            back_at: 31,
            error_after: Duration::ZERO,
            claim_answer: Duration::ZERO,
            stops_another: false,
        }
    }
}

impl Setup {
    /// What the handlers did in 45 s, and the state at the end.
    async fn execute(self) -> (Vec<String>, Vec<String>) {
        let (memory, begun, log) = (Memory::default(), Instant::now(), Arc::default());
        let job = || Job {
            max_attempts: NonZeroU32::new(self.max_attempts).unwrap(),
        };
        let healthy = Engine::new(job(), memory.clone());
        let flaky = Flaky {
            memory,
            begun,
            back_at: self.back_at,
            error_after: self.error_after,
            claim_answer: self.claim_answer,
        };
        let flaky = Engine::new(job(), flaky);
        let work = |worker| Work {
            worker,
            begun,
            log: Arc::clone(&log),
        };
        let options = WorkerOptions::builder()
            .lease(Duration::from_secs(30))
            .lease_renewals(NonZeroU32::new(2).unwrap())
            .build();
        let ours = instance("ours");
        healthy.send(&ours, "start".into()).await.unwrap();

        let a = Worker::new(flaky.clone(), work("A"), options);
        tokio::spawn(async move { a.run(pending()).await });
        sleep(Duration::from_millis(1500)).await;
        let b = Worker::new(healthy.clone(), work("B"), options);
        tokio::spawn(async move { b.run(pending()).await });
        sleep(Duration::from_millis(4500)).await;
        if self.stops_another {
            flaky.stop(&instance("another")).await.unwrap();
        }
        sleep(Duration::from_secs(39)).await;
        let log = log.lock().unwrap().clone();
        (log, healthy.state(&ours).await.unwrap().unwrap())
    }
}

#[tokio::test(start_paused = true)]
async fn a_command_ends_with_its_lease_if_renewals_fail_slowly() {
    let setup = Setup {
        error_after: Duration::from_secs(4),
        ..Setup::default()
    };

    let (log, _) = setup.execute().await;

    assert_eq!(log, ["A starts at 0s", "A ends at 30s", "B starts at 30s"]);
}

#[tokio::test(start_paused = true)]
async fn a_command_ends_with_its_lease_if_renewals_fail_at_once() {
    let setup = Setup::default();

    let (log, _) = setup.execute().await;

    assert_eq!(log, ["A starts at 0s", "A ends at 30s", "B starts at 30s"]);
}

/// The stop makes worker A renew all its leases at once, so later renewals shift too.
#[tokio::test(start_paused = true)]
async fn a_command_ends_with_its_lease_if_another_instance_is_stopped() {
    let setup = Setup {
        stops_another: true,
        ..Setup::default()
    };

    let (log, _) = setup.execute().await;

    assert_eq!(log, ["A starts at 0s", "A ends at 30s", "B starts at 30s"]);
}

#[tokio::test(start_paused = true)]
async fn a_command_is_not_reported_as_interrupted_while_it_runs() {
    let setup = Setup {
        max_attempts: 1,
        error_after: Duration::from_secs(4),
        ..Setup::default()
    };

    let actual = setup.execute().await;

    let log = ["A starts at 0s", "A ends at 30s"].map(String::from);
    let state = ["start", "Interrupted"].map(String::from);
    assert_eq!(actual, (log.to_vec(), state.to_vec()));
}

#[tokio::test(start_paused = true)]
async fn a_command_does_not_start_if_its_lease_ended_during_the_claim() {
    let setup = Setup {
        claim_answer: Duration::from_secs(32),
        ..Setup::default()
    };

    let (log, _) = setup.execute().await;

    assert_eq!(log, ["B starts at 30s"]);
}

/// The renewal at 10 s fails at 22 s, which leaves 8 s for another one.
#[tokio::test(start_paused = true)]
async fn a_command_goes_on_if_a_slow_failed_renewal_leaves_time_for_another() {
    let setup = Setup {
        back_at: 20,
        error_after: Duration::from_secs(12),
        ..Setup::default()
    };

    let (log, _) = setup.execute().await;

    assert_eq!(log, ["A starts at 0s"]);
}

#[tokio::test(start_paused = true)]
async fn a_command_goes_on_if_a_slow_claim_leaves_time_for_a_renewal() {
    let setup = Setup {
        back_at: 0,
        claim_answer: Duration::from_secs(21),
        ..Setup::default()
    };

    let (log, _) = setup.execute().await;

    assert_eq!(log, ["A starts at 21s"]);
}

/// The one at 6 s, after the stop, fails too. Those at 14 s and 22 s are still to come.
#[tokio::test(start_paused = true)]
async fn a_renewal_after_a_stop_is_an_extra_one() {
    let setup = Setup {
        back_at: 20,
        stops_another: true,
        ..Setup::default()
    };

    let (log, _) = setup.execute().await;

    assert_eq!(log, ["A starts at 0s"]);
}
