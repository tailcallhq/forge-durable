use std::collections::HashMap;
use std::ffi::OsString;
use std::num::{NonZeroU32, NonZeroUsize};
use std::str::FromStr;
use std::time::Duration;

use durable::WorkerOptions;
use durable_http::HttpOptions;
use durable_postgres::Limits;
use envconfig::Envconfig;
use envconfig::Error::{EnvVarMissing, ParseError};
use reqwest::Url;

use crate::error::{Error, UnknownIdentity};

/// Starts the name of every variable.
const PREFIX: &str = "DURABLE_WORKER_";

/// Each field is read from the variable named `PREFIX` and then the field in upper case.
/// README.md says what each one does.
#[derive(Envconfig)]
pub struct Config {
    /// Holds a password: do not log it.
    pub database_url: String,
    #[envconfig(default = "google")]
    pub identity: IdentityKind,
    #[envconfig(
        default = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity"
    )]
    pub metadata_url: Url,
    #[envconfig(default = "5000")]
    pub metadata_timeout_ms: NonZeroU32,
    #[envconfig(default = "100")]
    concurrency: NonZeroUsize,
    #[envconfig(default = "60000")]
    lease_ms: NonZeroU32,
    #[envconfig(default = "1000")]
    poll_interval_ms: NonZeroU32,
    #[envconfig(default = "1000")]
    takeover_interval_ms: u32,
    #[envconfig(default = "500")]
    takeover_jitter_ms: u32,
    #[envconfig(default = "10000")]
    refused_delay_ms: u32,
    #[envconfig(default = "5000")]
    connect_timeout_ms: NonZeroU32,
    #[envconfig(default = "3600000")]
    request_timeout_ms: NonZeroU32,
    #[envconfig(default = "5000")]
    database_operation_timeout_ms: NonZeroU32,
    #[envconfig(default = "5000")]
    database_connection_timeout_ms: NonZeroU32,
    #[envconfig(default = "5")]
    database_max_connections: NonZeroUsize,
}

pub enum IdentityKind {
    Google,
    None,
}

impl FromStr for IdentityKind {
    type Err = UnknownIdentity;

    fn from_str(kind: &str) -> Result<Self, UnknownIdentity> {
        match kind {
            "google" => Ok(Self::Google),
            "none" => Ok(Self::None),
            _ => Err(UnknownIdentity),
        }
    }
}

impl Config {
    /// `init_from_env` would use the default for a value that is not valid Unicode. The
    /// lossy conversion keeps such a value, so that parsing it fails.
    pub fn load(vars: impl IntoIterator<Item = (OsString, OsString)>) -> Result<Self, Error> {
        let vars: HashMap<_, _> = vars
            .into_iter()
            .filter_map(|(name, value)| {
                let name = name.to_str()?.strip_prefix(PREFIX)?;
                Some((name.to_owned(), value.to_string_lossy().into_owned()))
            })
            .collect();
        Self::init_from_hashmap(&vars).map_err(|error| match error {
            EnvVarMissing { name } => Error::Missing(format!("{PREFIX}{name}")),
            ParseError { name } => Error::Invalid(format!("{PREFIX}{name}")),
        })
    }

    pub fn worker(&self) -> WorkerOptions {
        WorkerOptions {
            concurrency: self.concurrency,
            lease: millis(self.lease_ms),
            poll_interval: millis(self.poll_interval_ms),
            takeover_interval: Duration::from_millis(self.takeover_interval_ms.into()),
            takeover_jitter: Duration::from_millis(self.takeover_jitter_ms.into()),
            refused_delay: Duration::from_millis(self.refused_delay_ms.into()),
        }
    }

    pub fn http(&self) -> HttpOptions {
        HttpOptions {
            connect_timeout: millis(self.connect_timeout_ms),
            timeout: millis(self.request_timeout_ms),
        }
    }

    pub fn database(&self) -> Limits {
        Limits {
            operation_timeout: millis(self.database_operation_timeout_ms),
            connection_timeout: millis(self.database_connection_timeout_ms),
            max_connections: self.database_max_connections.get(),
        }
    }
}

pub fn millis(setting: NonZeroU32) -> Duration {
    Duration::from_millis(setting.get().into())
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    const URL: (&str, &str) = (
        "DURABLE_WORKER_DATABASE_URL",
        "postgres://app@localhost/app",
    );

    fn load(vars: &[(&str, &str)]) -> Result<Config, Error> {
        Config::load(vars.iter().map(|(name, value)| (name.into(), value.into())))
    }

    #[test]
    fn needs_only_a_database_url() {
        let config = load(&[URL]).ok().unwrap();
        assert_eq!(
            config.metadata_url.as_str(),
            durable_http::GOOGLE_METADATA_URL
        );
        assert!(matches!(config.identity, IdentityKind::Google));

        let error = load(&[]).err().unwrap();
        assert!(matches!(error, Error::Missing(name) if name == URL.0));
    }

    #[test]
    fn names_an_invalid_setting() {
        for (name, value) in [
            ("DURABLE_WORKER_IDENTITY", "None"),
            ("DURABLE_WORKER_LEASE_MS", "0"),
            ("DURABLE_WORKER_TAKEOVER_JITTER_MS", "1s"),
        ] {
            let error = load(&[URL, (name, value)]).err().unwrap();
            assert!(matches!(error, Error::Invalid(found) if found == name));
        }
    }
}
