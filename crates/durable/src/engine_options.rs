use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

/// The binary fills these in from its config.
#[derive(Debug, Clone, Copy)]
pub struct EngineOptions {
    /// How many commands one [`crate::Engine::run`] performs at once.
    pub concurrency: NonZeroUsize,
    /// How long after a crash another process takes over. A running command keeps
    /// renewing its lease, so it can take longer than this.
    pub lease: Duration,
    /// The longest wait before it notices a task that was queued by another process,
    /// or whose delay is over.
    pub poll_interval: Duration,
    /// Of a command that sets no maximum of its own.
    pub max_attempts: NonZeroU32,
    /// The wait after the first failed attempt. It doubles with each further one.
    pub min_backoff: Duration,
    pub max_backoff: Duration,
}
