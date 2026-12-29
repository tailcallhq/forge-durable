//! Stores durable programs in a JSON file: implements `durable::Driver` for
//! examples, tools and development.

mod error;
mod file;
mod json_file;
mod tables;

pub use error::*;
pub use json_file::*;
