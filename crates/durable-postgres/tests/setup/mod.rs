//! Plays operations on a storage, and reports the reply to the last one together with
//! what the storage holds after it.

use std::collections::HashMap;
use std::num::NonZeroU32;
use std::time::{Duration, SystemTime};

use durable::{
    AttemptUse, Cause, ClaimedTask, Commit, Instance, InstanceId, Lease, NewTask, OrgId, Outcome,
    Owner, ProgramId, Snapshot, Storage, UserId,
};
use pretty_assertions::assert_eq;
use tokio::time::sleep;
use uuid::Uuid;

/// Longer than any test takes.
pub const LONG: Duration = Duration::from_secs(600);

/// More than any test queues.
const ALL: usize = 100;

/// The lease of the first claimed task, and of the second one. A task that is claimed
/// twice counts twice.
pub const FIRST: usize = 0;
pub const SECOND: usize = 1;

pub fn instance(org: &str, user: &str, id: &str) -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new(org.into()).unwrap(),
            user_id: UserId::new(user.into()).unwrap(),
        },
        id: InstanceId::new(id.into()).unwrap(),
    }
}

/// The one that an operation is about, unless it names another.
fn usual_instance() -> Instance {
    instance("org", "user", "1")
}

#[derive(Clone)]
pub struct TaskDraft {
    command: String,
    delay: Duration,
    due_at: Option<SystemTime>,
    max_attempts: Option<NonZeroU32>,
}

pub fn task(command: &str) -> TaskDraft {
    TaskDraft {
        command: command.into(),
        delay: Duration::ZERO,
        due_at: None,
        max_attempts: None,
    }
}

impl TaskDraft {
    pub fn after(self, delay: Duration) -> Self {
        Self { delay, ..self }
    }

    /// By the clock of the storage.
    pub fn due_at(self, time: SystemTime) -> Self {
        let due_at = Some(time);
        Self { due_at, ..self }
    }

    pub fn max_attempts(self, max: u32) -> Self {
        let max_attempts = NonZeroU32::new(max);
        Self {
            max_attempts,
            ..self
        }
    }

    fn resolve(self, now: SystemTime) -> NewTask {
        let until = |time: SystemTime| time.duration_since(now).unwrap_or_default();
        NewTask {
            id: Uuid::now_v7(),
            command: self.command,
            delay: self.due_at.map_or(self.delay, until),
            max_attempts: self.max_attempts,
        }
    }
}

/// Which version a commit is based on.
#[derive(Debug, Clone, Copy)]
pub enum Base {
    Current,
    /// As if there was no instance yet.
    Nothing,
    /// The one before the current version.
    Previous,
    /// One that never was.
    Unknown,
}

#[derive(Clone, Copy)]
enum CauseDraft {
    Unnamed,
    Named,
    Task(usize),
    Running(usize),
    Resume,
}

#[derive(Clone)]
pub struct CommitDraft {
    instance: Instance,
    base: Base,
    state: String,
    tasks: Vec<TaskDraft>,
    cause: CauseDraft,
}

/// Based on the current version, unless it says otherwise.
pub fn commit(state: &str) -> CommitDraft {
    CommitDraft {
        instance: usual_instance(),
        base: Base::Current,
        state: state.into(),
        tasks: Vec::new(),
        cause: CauseDraft::Unnamed,
    }
}

/// Ends the stop of the instance.
pub fn resume(state: &str) -> CommitDraft {
    CommitDraft {
        cause: CauseDraft::Resume,
        ..commit(state)
    }
}

impl CommitDraft {
    pub fn to(self, instance: Instance) -> Self {
        Self { instance, ..self }
    }

    pub fn based_on(self, base: Base) -> Self {
        Self { base, ..self }
    }

    pub fn queues(self, tasks: impl IntoIterator<Item = TaskDraft>) -> Self {
        let tasks = tasks.into_iter().collect();
        Self { tasks, ..self }
    }

    /// Gives the event an id, always the same one.
    pub fn named(self) -> Self {
        let cause = CauseDraft::Named;
        Self { cause, ..self }
    }

    pub fn completes(self, lease: usize) -> Self {
        let cause = CauseDraft::Task(lease);
        Self { cause, ..self }
    }

    /// For an event of a command that goes on.
    pub fn while_running(self, lease: usize) -> Self {
        let cause = CauseDraft::Running(lease);
        Self { cause, ..self }
    }
}

#[derive(Clone)]
pub enum Operation {
    /// Does nothing, so that the report shows what the steps before it have led to.
    Look(Instance),
    Commit(CommitDraft),
    Stop(Instance),
    Claim {
        limit: usize,
        max_leftovers: usize,
        lease: Duration,
    },
    Reschedule {
        lease: usize,
        delay: Duration,
        attempt: AttemptUse,
    },
    Finish(usize),
    Wait(Duration),
}

impl From<CommitDraft> for Operation {
    fn from(commit: CommitDraft) -> Self {
        Self::Commit(commit)
    }
}

pub fn look() -> Operation {
    Operation::Look(usual_instance())
}

pub fn stop() -> Operation {
    stop_of(usual_instance())
}

pub fn stop_of(instance: Instance) -> Operation {
    Operation::Stop(instance)
}

pub fn claim(limit: usize) -> Operation {
    claim_with_leftovers(limit, limit)
}

/// With a lease that lasts this long.
pub fn claim_for(limit: usize, lease: Duration) -> Operation {
    Operation::Claim {
        limit,
        max_leftovers: limit,
        lease,
    }
}

pub fn claim_with_leftovers(limit: usize, max_leftovers: usize) -> Operation {
    Operation::Claim {
        limit,
        max_leftovers,
        lease: LONG,
    }
}

pub fn finish(lease: usize) -> Operation {
    Operation::Finish(lease)
}

pub fn renew(lease: usize) -> Operation {
    renew_for(lease, LONG)
}

pub fn renew_for(lease: usize, delay: Duration) -> Operation {
    let attempt = AttemptUse::Continues;
    Operation::Reschedule {
        lease,
        delay,
        attempt,
    }
}

/// Makes the task due again after this delay.
pub fn retry(lease: usize, delay: Duration) -> Operation {
    let attempt = AttemptUse::Counts;
    Operation::Reschedule {
        lease,
        delay,
        attempt,
    }
}

/// Makes the task due again now, as if it had never been claimed.
pub fn give_back(lease: usize) -> Operation {
    let (delay, attempt) = (Duration::ZERO, AttemptUse::Unused);
    Operation::Reschedule {
        lease,
        delay,
        attempt,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Reply {
    Nothing,
    Commit(Outcome),
    /// Whether it did something.
    Done(bool),
    /// See [`describe`].
    Claimed(Vec<String>),
}

pub fn claimed<const N: usize>(tasks: [&str; N]) -> Reply {
    Reply::Claimed(tasks.map(str::to_owned).into())
}

/// The command and everything that is unusual about it, such as `1 (attempt 2, leftover)`.
fn describe(task: &ClaimedTask) -> String {
    let mut details = Vec::new();
    if task.instance != usual_instance() {
        let Instance { owner, id } = &task.instance;
        let (org, user) = (owner.org_id.as_str(), owner.user_id.as_str());
        details.push(format!("of {org}/{user}/{}", id.as_str()));
    }
    if task.attempt != 1 {
        details.push(format!("attempt {}", task.attempt));
    }
    if let Some(max) = task.max_attempts {
        details.push(format!("at most {max}"));
    }
    if task.leftover {
        details.push("leftover".into());
    }
    if details.is_empty() {
        return task.command.clone();
    }
    format!("{} ({})", task.command, details.join(", "))
}

#[derive(Debug, PartialEq)]
pub struct Report {
    reply: Reply,
    /// Of the instance that the last operation was about.
    state: Option<String>,
    is_stopped: bool,
    /// The tasks that could be claimed next: see [`describe`].
    claimable: Vec<String>,
}

impl Report {
    /// By default, there is neither an instance nor a task to claim.
    pub fn new(reply: Reply) -> Self {
        Self {
            reply,
            state: None,
            is_stopped: false,
            claimable: Vec::new(),
        }
    }

    pub fn state(self, state: &str) -> Self {
        let state = Some(state.into());
        Self { state, ..self }
    }

    pub fn stopped(self) -> Self {
        let is_stopped = true;
        Self { is_stopped, ..self }
    }

    pub fn claimable<const N: usize>(self, tasks: [&str; N]) -> Self {
        let claimable = tasks.map(str::to_owned).into();
        Self { claimable, ..self }
    }
}

/// Operations of one program on a storage, in order.
#[derive(Clone)]
pub struct Setup<S> {
    storage: S,
    program: ProgramId,
    steps: Vec<(ProgramId, Operation)>,
}

impl<S: Storage> Setup<S> {
    /// The program has an id of its own, which keeps it apart from other tests and runs
    /// in the same database.
    pub fn new(storage: S) -> Self {
        Self {
            storage,
            program: ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap(),
            steps: Vec::new(),
        }
    }

    /// Everything after this is about another program.
    pub fn switch_program(self) -> Self {
        let program = ProgramId::new(format!("{}-2", self.program.as_str())).unwrap();
        Self { program, ..self }
    }

    /// Plays this before the operation that the test is about.
    pub fn with(mut self, operation: impl Into<Operation>) -> Self {
        let step = (self.program.clone(), operation.into());
        self.steps.push(step);
        self
    }

    /// Starts the instance with these tasks and the state `0`.
    pub fn queue(self, tasks: impl IntoIterator<Item = TaskDraft>) -> Self {
        self.with(commit("0").queues(tasks))
    }

    /// Claims up to this many tasks.
    pub fn claim(self, limit: usize) -> Self {
        self.with(claim(limit))
    }

    /// Like [`Self::claim`], but the leases end at once.
    pub fn claim_and_crash(self, limit: usize) -> Self {
        self.with(claim_for(limit, Duration::ZERO))
    }

    pub fn now(&self) -> SystemTime {
        self.storage.now()
    }

    /// Plays the steps, and then this operation.
    pub async fn execute(&self, operation: impl Into<Operation>) -> Report {
        let mut run = self.play().await;
        let operation = operation.into();
        let instance = match &operation {
            Operation::Look(instance) | Operation::Stop(instance) => instance.clone(),
            Operation::Commit(commit) => commit.instance.clone(),
            _ => usual_instance(),
        };
        let reply = run.operate(&self.program, operation).await;
        let snapshot = run.load(&self.program, &instance).await;
        let claimable = self.storage.claim(&self.program, ALL, ALL, LONG).await;
        Report {
            reply,
            is_stopped: snapshot.as_ref().is_some_and(|s| s.is_stopped),
            state: snapshot.map(|s| s.state),
            claimable: claimable.unwrap().iter().map(describe).collect(),
        }
    }

    /// Plays the steps, and then these commits at the same time, which are all based on the
    /// version before them. Returns the outcomes, with the applied ones first.
    pub async fn execute_at_once(
        &self,
        commits: impl IntoIterator<Item = CommitDraft>,
    ) -> Vec<Outcome> {
        let run = self.play().await;
        let mut running = Vec::new();
        for commit in commits {
            let commit = run.resolve(&self.program, commit).await;
            let (storage, program) = (self.storage.clone(), self.program.clone());
            let outcome = async move { storage.commit(&program, commit).await.unwrap() };
            running.push(outcome);
        }
        let mut outcomes = at_once(running).await;
        outcomes.sort_by_key(|outcome| *outcome != Outcome::Applied);
        outcomes
    }

    /// Plays the steps, and then lets this many workers claim 3 tasks at a time until none
    /// are left. Returns the commands of all claimed tasks, sorted.
    pub async fn claim_everything_with(&self, workers: usize) -> Vec<String> {
        self.play().await;
        let claims = (0..workers).map(|_| {
            let (storage, program) = (self.storage.clone(), self.program.clone());
            async move {
                let mut commands = Vec::new();
                loop {
                    let tasks = storage.claim(&program, 3, 3, LONG).await.unwrap();
                    if tasks.is_empty() {
                        return commands;
                    }
                    commands.extend(tasks.into_iter().map(|task| task.command));
                }
            }
        });
        let mut commands = at_once(claims).await.concat();
        commands.sort();
        commands
    }

    /// Plays the steps, and then tries to claim a task again and again. Returns when that
    /// worked, by the clock of the storage.
    pub async fn first_claim_at(&self) -> SystemTime {
        self.play().await;
        let claim = || self.storage.claim(&self.program, 1, 1, LONG);
        while claim().await.unwrap().is_empty() {
            sleep(Duration::from_millis(1)).await;
        }
        self.storage.now()
    }

    /// Plays the steps, lets workers complete tasks for a while, and stops the instance in
    /// the middle of that. Then it resumes the instance, as often as it is told.
    pub async fn stop_busy_workers(&self, times: usize) -> Vec<BusyStop> {
        let mut run = self.play().await;
        let mut stops = Vec::new();
        for _ in 0..times {
            stops.push(run.stop_busy_workers(&self.program).await);
        }
        stops
    }

    async fn play(&self) -> Run<S> {
        let mut run = Run {
            storage: self.storage.clone(),
            previous: HashMap::new(),
            leases: Vec::new(),
        };
        for (program, operation) in self.steps.clone() {
            run.operate(&program, operation).await;
        }
        run
    }
}

async fn at_once<F: Future<Output: Send + 'static> + Send + 'static>(
    futures: impl IntoIterator<Item = F>,
) -> Vec<F::Output> {
    let tasks: Vec<_> = futures.into_iter().map(tokio::spawn).collect();
    let mut outputs = Vec::new();
    for task in tasks {
        outputs.push(task.await.unwrap());
    }
    outputs
}

/// What came of a stop in the middle of work.
#[derive(Debug, Clone, PartialEq)]
pub struct BusyStop {
    pub claimable_while_stopped: usize,
    /// Whether something was still applied after the stop.
    pub changed_after_stop: bool,
    pub claimable_after_resume: usize,
}

/// One execution of a [`Setup`].
struct Run<S> {
    storage: S,
    /// The version before the last change of each instance.
    previous: HashMap<Instance, Option<i64>>,
    /// Of every claimed task, in order.
    leases: Vec<Lease>,
}

impl<S: Storage> Run<S> {
    async fn load(&self, program: &ProgramId, instance: &Instance) -> Option<Snapshot> {
        self.storage.load(program, instance).await.unwrap()
    }

    async fn version(&self, program: &ProgramId, instance: &Instance) -> Option<i64> {
        self.load(program, instance).await.map(|s| s.version)
    }

    async fn resolve(&self, program: &ProgramId, draft: CommitDraft) -> Commit {
        let current = self.version(program, &draft.instance).await;
        let now = self.storage.now();
        Commit {
            base: match draft.base {
                Base::Current => current,
                Base::Nothing => None,
                Base::Previous => self.previous[&draft.instance],
                Base::Unknown => Some(current.unwrap() + 100),
            },
            instance: draft.instance,
            state: draft.state,
            tasks: draft.tasks.into_iter().map(|t| t.resolve(now)).collect(),
            cause: match draft.cause {
                CauseDraft::Unnamed => Cause::Unnamed,
                CauseDraft::Named => Cause::Named(Uuid::nil()),
                CauseDraft::Task(lease) => Cause::Task(self.leases[lease]),
                CauseDraft::Running(lease) => Cause::Running(self.leases[lease]),
                CauseDraft::Resume => Cause::Resume,
            },
        }
    }

    async fn operate(&mut self, program: &ProgramId, operation: Operation) -> Reply {
        match operation {
            Operation::Look(_) => Reply::Nothing,
            Operation::Commit(draft) => {
                let commit = self.resolve(program, draft).await;
                let instance = commit.instance.clone();
                let version = self.version(program, &instance).await;
                let outcome = self.storage.commit(program, commit).await.unwrap();
                if outcome == Outcome::Applied {
                    self.previous.insert(instance, version);
                }
                Reply::Commit(outcome)
            }
            Operation::Stop(instance) => {
                let version = self.version(program, &instance).await;
                let stopped = self.storage.stop(program, &instance).await.unwrap();
                if stopped {
                    self.previous.insert(instance, version);
                }
                Reply::Done(stopped)
            }
            Operation::Claim {
                limit,
                max_leftovers,
                lease,
            } => {
                let claimed = self.storage.claim(program, limit, max_leftovers, lease);
                let claimed = claimed.await.unwrap();
                self.leases.extend(claimed.iter().map(ClaimedTask::lease));
                Reply::Claimed(claimed.iter().map(describe).collect())
            }
            Operation::Reschedule {
                lease,
                delay,
                attempt,
            } => {
                let lease = self.leases[lease];
                let rescheduled = self.storage.reschedule(lease, delay, attempt);
                Reply::Done(rescheduled.await.unwrap())
            }
            Operation::Finish(lease) => {
                let finished = self.storage.finish(self.leases[lease]);
                Reply::Done(finished.await.unwrap())
            }
            Operation::Wait(duration) => {
                sleep(duration).await;
                Reply::Nothing
            }
        }
    }

    async fn stop_busy_workers(&mut self, program: &ProgramId) -> BusyStop {
        let workers = (0..4).map(|_| {
            let worker = complete_tasks_until_stopped(self.storage.clone(), program.clone());
            tokio::spawn(worker)
        });
        let workers: Vec<_> = workers.collect();
        sleep(Duration::from_millis(30)).await;
        let stopped = self.operate(program, stop()).await;
        assert_eq!(stopped, Reply::Done(true));

        let snapshot = self.load(program, &usual_instance()).await;
        let held = self.storage.claim(program, ALL, ALL, LONG).await.unwrap();
        for worker in workers {
            worker.await.unwrap();
        }
        let still = self.load(program, &usual_instance()).await;

        self.operate(program, resume("0").into()).await;
        let released = self.storage.claim(program, ALL, ALL, LONG).await.unwrap();
        for task in &released {
            let (lease, now) = (task.lease(), Duration::ZERO);
            let release = self.storage.reschedule(lease, now, AttemptUse::Unused);
            release.await.unwrap();
        }
        BusyStop {
            claimable_while_stopped: held.len(),
            changed_after_stop: still != snapshot,
            claimable_after_resume: released.len(),
        }
    }
}

/// Queues a new task for each one that it completes.
async fn complete_tasks_until_stopped<S: Storage>(storage: S, program: ProgramId) {
    let instance = usual_instance();
    loop {
        let tasks = storage.claim(&program, 2, 2, LONG).await.unwrap();
        for claimed in tasks {
            loop {
                // As the engine does, before each commit.
                let snapshot = storage.load(&program, &instance).await.unwrap();
                let snapshot = snapshot.unwrap();
                if snapshot.is_stopped {
                    return;
                }
                let commit = Commit {
                    instance: instance.clone(),
                    base: Some(snapshot.version),
                    state: "1".into(),
                    tasks: vec![task("4").resolve(storage.now())],
                    cause: Cause::Task(claimed.lease()),
                };
                match storage.commit(&program, commit).await.unwrap() {
                    Outcome::Applied => break,
                    Outcome::Conflict | Outcome::Ignored => {}
                }
            }
        }
        let snapshot = storage.load(&program, &instance).await.unwrap();
        if snapshot.unwrap().is_stopped {
            return;
        }
        sleep(Duration::from_millis(1)).await;
    }
}
