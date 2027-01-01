//! Stores durable programs in Postgres: implements `durable::Storage` in the schema
//! `durable` of a database, which it can share with other tables.

mod database;
mod error;
mod limits;
mod postgres;

pub use error::*;
pub use limits::*;
pub use postgres::*;
