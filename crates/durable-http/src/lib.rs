//! Lets a `durable::Worker` run programs that live in other services. Only the worker
//! needs the storage. See docs/guide.md.

mod access;
mod caller;
mod error;
mod events;
mod identity;
mod remote;
mod service;
mod wire;
mod worker_client;

pub use access::*;
pub use error::*;
pub use events::*;
pub use identity::*;
pub use remote::*;
pub use service::*;
pub use worker_client::*;
