use std::num::NonZeroU32;
use std::time::Duration;

/// What an update asks for: any number of commands, which the engine queues as tasks
/// in the same commit as the new state.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct Cmd<C> {
    calls: Vec<Call<C>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Call<C> {
    pub command: C,
    pub after: Duration,
    pub max_attempts: Option<NonZeroU32>,
}

impl<C> Cmd<C> {
    pub fn none() -> Self {
        Self { calls: Vec::new() }
    }

    pub fn run(command: C) -> Self {
        let call = Call {
            command,
            after: Duration::ZERO,
            max_attempts: None,
        };
        Self { calls: vec![call] }
    }

    /// All of them. They run concurrently and in no fixed order: to run one after
    /// another, return the next one from the update that handles the first result.
    pub fn batch(cmds: impl IntoIterator<Item = Self>) -> Self {
        let calls = cmds.into_iter().flat_map(|cmd| cmd.calls).collect();
        Self { calls }
    }

    /// Runs them no earlier than this long after the commit, also if every process
    /// restarts in between. That makes a durable timer.
    pub fn after(mut self, delay: Duration) -> Self {
        for call in &mut self.calls {
            call.after = delay;
        }
        self
    }

    /// Overrides [`crate::RunnerOptions::max_attempts`]. With 1, the command never
    /// starts twice: use it for work that is not safe to repeat.
    pub fn max_attempts(mut self, max: NonZeroU32) -> Self {
        for call in &mut self.calls {
            call.max_attempts = Some(max);
        }
        self
    }

    pub fn calls(&self) -> &[Call<C>] {
        &self.calls
    }
}
