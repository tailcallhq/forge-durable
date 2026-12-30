use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::num::{NonZeroU32, NonZeroUsize};
use std::str::FromStr;
use std::time::Duration;

use durable::{ProgramId, WorkerOptions};
use durable_http::RemoteOptions;
use durable_postgres::Limits;
use envconfig::Envconfig;
use envconfig::Error::{EnvVarMissing, ParseError};
use reqwest::Url;
use serde::Deserialize;

use crate::error::{Error, InvalidPrograms, UnknownIdentity};

/// Starts the name of every variable.
const PREFIX: &str = "DURABLE_WORKER_";

/// Each field is read from the variable named `PREFIX` and then the field in upper case.
/// README.md says what each one does.
#[derive(Envconfig)]
pub struct Config {
    /// Holds a password: do not log it.
    pub database_url: String,
    pub programs: Programs,
    #[envconfig(default = "8080")]
    pub port: u16,
    /// Only for `IdentityKind::Google`: see `Config::audience`.
    url: Option<Url>,
    #[envconfig(default = "google")]
    pub identity: IdentityKind,
    #[envconfig(
        default = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity"
    )]
    pub metadata_url: Url,
    #[envconfig(default = "5000")]
    pub metadata_timeout_ms: NonZeroU32,
    #[envconfig(default = "https://www.googleapis.com/oauth2/v3/certs")]
    pub google_keys_url: Url,
    #[envconfig(default = "5000")]
    pub google_keys_timeout_ms: NonZeroU32,
    #[envconfig(default = "3600000")]
    pub google_keys_max_age_ms: NonZeroU32,
    #[envconfig(default = "100")]
    concurrency: NonZeroUsize,
    #[envconfig(default = "60000")]
    lease_ms: NonZeroU32,
    #[envconfig(default = "2")]
    lease_renewals: NonZeroU32,
    #[envconfig(default = "1000")]
    poll_interval_ms: NonZeroU32,
    #[envconfig(default = "1000")]
    takeover_interval_ms: u32,
    #[envconfig(default = "500")]
    takeover_jitter_ms: u32,
    #[envconfig(default = "5")]
    max_attempts: NonZeroU32,
    #[envconfig(default = "1000")]
    min_backoff_ms: u32,
    #[envconfig(default = "2")]
    backoff_factor: NonZeroU32,
    #[envconfig(default = "60000")]
    max_backoff_ms: u32,
    #[envconfig(default = "10000")]
    refused_delay_ms: u32,
    #[envconfig(default = "100")]
    max_event_batch: NonZeroUsize,
    #[envconfig(default = "30000")]
    store_timeout_ms: u32,
    #[envconfig(default = "1000")]
    store_retry_interval_ms: NonZeroU32,
    #[envconfig(default = "5000")]
    connect_timeout_ms: NonZeroU32,
    #[envconfig(default = "10000")]
    update_timeout_ms: NonZeroU32,
    #[envconfig(default = "3600000")]
    run_timeout_ms: NonZeroU32,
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

/// One of the programs in the JSON list `PROGRAMS`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProgramEntry {
    id: String,
    url: String,
    caller: Option<String>,
}

#[derive(Debug, PartialEq)]
pub struct Program {
    pub id: ProgramId,
    /// Where its service has the callbacks.
    pub url: Url,
    /// The service account that may send events. Needed with `IdentityKind::Google`.
    pub caller: Option<String>,
}

pub struct Programs(Vec<Program>);

impl Programs {
    pub fn iter(&self) -> impl Iterator<Item = &Program> {
        self.0.iter()
    }
}

impl FromStr for Programs {
    type Err = InvalidPrograms;

    fn from_str(json: &str) -> Result<Self, InvalidPrograms> {
        let entries: Vec<ProgramEntry> = serde_json::from_str(json).map_err(|_| InvalidPrograms)?;
        let mut ids = HashSet::new();
        let programs: Option<Vec<_>> = entries
            .into_iter()
            .map(|entry| {
                let is_new = ids.insert(entry.id.clone());
                let url = Url::parse(&entry.url).ok()?;
                let is_http = matches!(url.scheme(), "http" | "https");
                let is_valid = is_new && is_http && is_path_segment(&entry.id);
                Some(Program {
                    id: ProgramId::new(entry.id).filter(|_| is_valid)?,
                    url,
                    caller: entry.caller,
                })
            })
            .collect();
        match programs {
            Some(programs) if !programs.is_empty() => Ok(Self(programs)),
            _ => Err(InvalidPrograms),
        }
    }
}

/// As the id is a part of the URL for the events of the program.
fn is_path_segment(id: &str) -> bool {
    let is_safe = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte);
    !id.starts_with('.') && id.bytes().all(is_safe)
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

    /// The URL of this worker without its path, which the tokens of its callers name.
    pub fn audience(&self) -> Result<String, Error> {
        let url = self.url.as_ref();
        let url = url.ok_or_else(|| Error::Missing(format!("{PREFIX}URL")))?;
        Ok(url.origin().ascii_serialization())
    }

    pub fn worker(&self) -> WorkerOptions {
        WorkerOptions {
            concurrency: self.concurrency,
            lease: millis(self.lease_ms),
            lease_renewals: self.lease_renewals,
            poll_interval: millis(self.poll_interval_ms),
            takeover_interval: Duration::from_millis(self.takeover_interval_ms.into()),
            takeover_jitter: Duration::from_millis(self.takeover_jitter_ms.into()),
            max_attempts: self.max_attempts,
            min_backoff: Duration::from_millis(self.min_backoff_ms.into()),
            backoff_factor: self.backoff_factor,
            max_backoff: Duration::from_millis(self.max_backoff_ms.into()),
            refused_delay: Duration::from_millis(self.refused_delay_ms.into()),
            max_event_batch: self.max_event_batch,
            store_timeout: Duration::from_millis(self.store_timeout_ms.into()),
            store_retry_interval: millis(self.store_retry_interval_ms),
        }
    }

    pub fn remote(&self) -> RemoteOptions {
        RemoteOptions {
            connect_timeout: millis(self.connect_timeout_ms),
            update_timeout: millis(self.update_timeout_ms),
            run_timeout: millis(self.run_timeout_ms),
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

    const PROGRAMS: (&str, &str) = (
        "DURABLE_WORKER_PROGRAMS",
        r#"[{ "id": "game", "url": "https://game.example.com/durable" }]"#,
    );

    fn load(vars: &[(&str, &str)]) -> Result<Config, Error> {
        Config::load(vars.iter().map(|(name, value)| (name.into(), value.into())))
    }

    #[test]
    fn needs_only_a_database_url_and_programs() {
        let config = load(&[URL, PROGRAMS]).ok().unwrap();
        assert_eq!(
            config.metadata_url.as_str(),
            durable_http::GOOGLE_METADATA_URL
        );
        assert_eq!(
            config.google_keys_url.as_str(),
            durable_http::GOOGLE_KEYS_URL
        );
        assert!(matches!(config.identity, IdentityKind::Google));
        let game = Program {
            id: ProgramId::new("game".into()).unwrap(),
            url: Url::parse("https://game.example.com/durable").unwrap(),
            caller: None,
        };
        assert_eq!(config.programs.0, [game]);

        for (missing, other) in [(URL, PROGRAMS), (PROGRAMS, URL)] {
            let error = load(&[other]).err().unwrap();
            assert!(matches!(error, Error::Missing(name) if name == missing.0));
        }
    }

    #[test]
    fn names_an_invalid_setting() {
        let game = r#"{ "id": "game", "url": "http://game" }"#;
        for (name, value) in [
            ("IDENTITY", "None"),
            ("LEASE_MS", "0"),
            ("TAKEOVER_JITTER_MS", "1s"),
            ("PROGRAMS", "[]"),
            ("PROGRAMS", &format!("[{game}, {game}]")),
            ("PROGRAMS", r#"[{ "id": "a/b", "url": "http://game" }]"#),
            ("PROGRAMS", r#"[{ "id": "game", "url": "file:///game" }]"#),
            (
                "PROGRAMS",
                r#"[{ "id": "game", "url": "http://game", "calller": "a" }]"#,
            ),
        ] {
            let name = format!("{PREFIX}{name}");
            let error = load(&[URL, PROGRAMS, (&name, value)]).err().unwrap();
            assert!(matches!(error, Error::Invalid(found) if found == name));
        }
    }
}
