use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::DateTime;
use chrono_tz::Tz;
use croner::Cron;
use croner::parser::{CronParser, Year};
use serde::{Deserialize, Serialize};

use crate::InvalidSchedule;

/// Recurring times, for [`crate::Cmd::at_next`]. To let users choose one, keep it in the
/// state of the program.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Stored", into = "Stored")]
pub struct Schedule {
    /// As it was written.
    text: String,
    /// Shared, as it takes hundreds of bytes.
    cron: Arc<Cron>,
    time_zone: Tz,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    cron: String,
    time_zone: String,
}

impl Schedule {
    /// `cron` has the usual five fields, such as `0 9 * * MON-FRI`, and can have one for
    /// the seconds before them. `time_zone` is an IANA name, such as `Europe/Berlin`.
    pub fn cron(cron: &str, time_zone: &str) -> Result<Self, InvalidSchedule> {
        let invalid = |reason| InvalidSchedule { reason };
        let text = cron.to_owned();
        // Without years there is always a next time, unless it never matches at all.
        let parser = CronParser::builder().year(Year::Disallowed).build();
        let cron = parser
            .parse(cron)
            .map_err(|error| invalid(format!("{text:?}: {error}")))?;
        let time_zone = time_zone
            .parse()
            .map_err(|_| invalid(format!("unknown time zone {time_zone:?}")))?;
        let schedule = Self {
            text,
            cron: Arc::new(cron),
            time_zone,
        };
        if schedule.next(UNIX_EPOCH).is_none() {
            return Err(invalid(format!("{:?} never matches", schedule.text)));
        }
        Ok(schedule)
    }

    /// The first time later than `after`. A fixed time that the clocks skip in spring
    /// comes right after the gap, and one that they repeat in autumn comes only once.
    /// Returns `None` beyond the year 5000.
    pub fn next(&self, after: SystemTime) -> Option<SystemTime> {
        let after = after.duration_since(UNIX_EPOCH).ok()?;
        let seconds = i64::try_from(after.as_secs()).ok()?;
        let after = DateTime::from_timestamp(seconds, after.subsec_nanos())?;
        let after = after.with_timezone(&self.time_zone);
        let next = self.cron.find_next_occurrence(&after, false).ok()?;
        Some(next.into())
    }
}

impl TryFrom<Stored> for Schedule {
    type Error = InvalidSchedule;

    fn try_from(stored: Stored) -> Result<Self, InvalidSchedule> {
        Self::cron(&stored.cron, &stored.time_zone)
    }
}

impl From<Schedule> for Stored {
    fn from(schedule: Schedule) -> Self {
        Self {
            cron: schedule.text,
            time_zone: schedule.time_zone.name().to_owned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use pretty_assertions::assert_eq;

    use super::*;

    fn time(text: &str) -> SystemTime {
        DateTime::parse_from_rfc3339(text).unwrap().into()
    }

    #[test]
    fn finds_the_next_time_in_its_time_zone() {
        for (cron, time_zone, after, next) in [
            // Exactly at one of its times, the next one is the one after that.
            (
                "0 9 * * *",
                "UTC",
                "2026-01-01T09:00:00Z",
                "2026-01-02T09:00:00Z",
            ),
            (
                "0 9 * * *",
                "UTC",
                "2026-01-01T08:59:59.999Z",
                "2026-01-01T09:00:00Z",
            ),
            (
                "*/10 * * * * *",
                "UTC",
                "2026-01-01T00:00:03.5Z",
                "2026-01-01T00:00:10Z",
            ),
            (
                "@daily",
                "Asia/Kolkata",
                "2026-01-01T00:00:00Z",
                "2026-01-01T18:30:00Z",
            ),
            // From Friday to Monday.
            (
                "0 9 * * MON-FRI",
                "UTC",
                "2026-01-02T09:00:00Z",
                "2026-01-05T09:00:00Z",
            ),
            // Nine o'clock in winter, and in summer.
            (
                "0 9 * * *",
                "Europe/Berlin",
                "2026-01-01T00:00:00Z",
                "2026-01-01T08:00:00Z",
            ),
            (
                "0 9 * * *",
                "Europe/Berlin",
                "2026-07-01T00:00:00Z",
                "2026-07-01T07:00:00Z",
            ),
            // The clocks go from 2:00 to 3:00, and later from 3:00 back to 2:00.
            (
                "30 2 * * *",
                "Europe/Berlin",
                "2026-03-29T00:00:00Z",
                "2026-03-29T01:00:00Z",
            ),
            (
                "30 2 * * *",
                "Europe/Berlin",
                "2026-10-25T00:00:00Z",
                "2026-10-25T00:30:00Z",
            ),
            (
                "30 2 * * *",
                "Europe/Berlin",
                "2026-10-25T00:30:00Z",
                "2026-10-26T01:30:00Z",
            ),
        ] {
            let schedule = Schedule::cron(cron, time_zone).unwrap();
            let found = schedule.next(time(after));
            assert_eq!(
                found,
                Some(time(next)),
                "{cron} in {time_zone} after {after}"
            );
        }
    }

    #[test]
    fn has_no_next_time_that_is_too_far_away() {
        let schedule = Schedule::cron("* * * * *", "UTC").unwrap();
        for seconds in [100_000_000_000, i64::MAX as u64] {
            let after = UNIX_EPOCH + Duration::from_secs(seconds);
            assert_eq!(schedule.next(after), None);
        }
    }

    #[test]
    fn rejects_what_is_not_a_schedule() {
        for (cron, time_zone, reason) in [
            ("", "UTC", r#""": "#),
            ("0 9 * *", "UTC", r#""0 9 * *": "#),
            ("61 * * * *", "UTC", r#""61 * * * *": "#),
            ("0 0 9 * * * 2030", "UTC", r#""0 0 9 * * * 2030": "#),
            // The 30th of February.
            ("0 0 30 2 *", "UTC", r#""0 0 30 2 *" never matches"#),
            ("0 9 * * *", "Mars", r#"unknown time zone "Mars""#),
        ] {
            let error = Schedule::cron(cron, time_zone).unwrap_err();
            assert!(error.reason.starts_with(reason), "{error}");
        }
    }

    #[test]
    fn is_stored_as_it_was_written() {
        let schedule = Schedule::cron("0 9 * * mon-fri", "Europe/Berlin").unwrap();
        let json = serde_json::to_string(&schedule).unwrap();
        let expected = r#"{"cron":"0 9 * * mon-fri","time_zone":"Europe/Berlin"}"#;
        assert_eq!(json, expected);
        assert_eq!(serde_json::from_str::<Schedule>(&json).unwrap(), schedule);

        let never = json.replace("0 9 * * mon-fri", "0 0 30 2 *");
        assert!(serde_json::from_str::<Schedule>(&never).is_err());
    }
}
