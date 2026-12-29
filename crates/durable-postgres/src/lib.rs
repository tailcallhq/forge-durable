//! Stores durable programs in Postgres: implements `durable::Backend` in the schema
//! `durable` of a database, which it can share with other tables.

mod database;
mod error;
mod postgres;
mod schema;

pub use database::Limits;
pub use error::*;
pub use postgres::*;
