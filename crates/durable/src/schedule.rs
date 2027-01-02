use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::DateTime;
use chrono_tz::Tz;
use croner::Cron;
use croner::parser::{CronParser, FixedTimeRule, Year};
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
    /// Its times are fixed, see [`Self::next`], if seconds, minutes and hours have no `*` or `/`.
    pub fn cron(cron: &str, time_zone: &str) -> Result<Self, InvalidSchedule> {
        let invalid = |reason| InvalidSchedule { reason };
        let text = cron.to_owned();
        // Without years there is always a next time, unless it never matches at all.
        let parser = CronParser::builder()
            .year(Year::Disallowed)
            .fixed_time_rule(FixedTimeRule::NoWildcard)
            .build();
        let mut cron = parser
            .parse(cron)
            .map_err(|error| invalid(format!("{text:?}: {error}")))?;
        if has_step(&text) {
            // croner overlooks a step of 1, but not a wildcard. This changes no time itself,
            // only what happens when the clocks change.
            cron.pattern.seconds.from_wildcard = true;
        }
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

/// Whether the seconds, minutes or hours of a valid cron expression have a `/`.
fn has_step(cron: &str) -> bool {
    let fields: Vec<_> = cron.split_whitespace().collect();
    // All but the day, the month and the weekday. Nothing is left of `@daily`.
    let times = fields.len().saturating_sub(3);
    fields[..times].iter().any(|field| field.contains('/'))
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

    use chrono::{SecondsFormat, Utc};
    use pretty_assertions::assert_eq;

    use super::*;

    /// The time after this one, both in UTC.
    fn next(cron: &str, time_zone: &str, after: &str) -> String {
        let schedule = Schedule::cron(cron, time_zone).unwrap();
        let after = DateTime::parse_from_rfc3339(after).unwrap();
        let next = DateTime::<Utc>::from(schedule.next(after.into()).unwrap());
        next.to_rfc3339_opts(SecondsFormat::AutoSi, true)
    }

    fn rejection(cron: &str, time_zone: &str) -> String {
        Schedule::cron(cron, time_zone).unwrap_err().to_string()
    }

    #[test]
    fn at_one_of_its_times_the_next_one_is_later() {
        let actual = next("0 9 * * *", "UTC", "2026-01-01T09:00:00Z");

        let expected = "2026-01-02T09:00:00Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn a_time_can_be_less_than_a_second_away() {
        let actual = next("0 9 * * *", "UTC", "2026-01-01T08:59:59.999Z");

        let expected = "2026-01-01T09:00:00Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn can_have_a_field_for_seconds() {
        let actual = next("*/10 * * * * *", "UTC", "2026-01-01T00:00:03.5Z");

        let expected = "2026-01-01T00:00:10Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn a_day_starts_at_midnight_in_the_time_zone() {
        let actual = next("@daily", "Asia/Kolkata", "2026-01-01T00:00:00Z");

        let expected = "2026-01-01T18:30:00Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn weekdays_go_from_friday_to_monday() {
        let actual = next("0 9 * * MON-FRI", "UTC", "2026-01-02T09:00:00Z");

        let expected = "2026-01-05T09:00:00Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn follows_the_time_zone_in_winter() {
        let actual = next("0 9 * * *", "Europe/Berlin", "2026-01-01T00:00:00Z");

        let expected = "2026-01-01T08:00:00Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn follows_the_time_zone_in_summer() {
        let actual = next("0 9 * * *", "Europe/Berlin", "2026-07-01T00:00:00Z");

        let expected = "2026-07-01T07:00:00Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn a_time_that_the_clocks_skip_comes_right_after_the_gap() {
        let actual = next("30 2 * * *", "Europe/Berlin", "2026-03-29T00:00:00Z");

        let expected = "2026-03-29T01:00:00Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn a_time_that_the_clocks_repeat_comes_the_first_time() {
        let actual = next("30 2 * * *", "Europe/Berlin", "2026-10-25T00:00:00Z");

        let expected = "2026-10-25T00:30:00Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn a_time_that_the_clocks_repeat_comes_only_once() {
        let actual = next("30 2 * * *", "Europe/Berlin", "2026-10-25T00:30:00Z");

        let expected = "2026-10-26T01:30:00Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn lists_and_ranges_lose_no_time_that_the_clocks_skip() {
        let crons = ["30 2,14 * * *", "0,30 2 * * *", "30 1-3 * * *"];

        let actual = crons.map(|cron| next(cron, "Europe/Berlin", "2026-03-29T00:30:00Z"));

        let expected = ["2026-03-29T01:00:00Z"; 3];
        assert_eq!(actual, expected);
    }

    #[test]
    fn times_that_meet_after_a_gap_come_once() {
        // 02:00 and 02:30 do not exist, and 03:00 is right after the gap.
        let actual = next("0,30 2,3 * * *", "Europe/Berlin", "2026-03-29T01:00:00Z");

        let expected = "2026-03-29T01:30:00Z";
        assert_eq!(actual, expected);
    }

    #[test]
    fn lists_and_ranges_do_not_repeat_a_time_that_the_clocks_repeat() {
        let crons = ["30 2,14 * * *", "0,30 2 * * *", "30 1-3 * * *"];

        let actual = crons.map(|cron| next(cron, "Europe/Berlin", "2026-10-25T00:30:00Z"));

        let expected = [
            "2026-10-25T13:30:00Z",
            "2026-10-26T01:00:00Z",
            "2026-10-25T02:30:00Z",
        ];
        assert_eq!(actual, expected);
    }

    #[test]
    fn wildcards_and_steps_skip_the_gap() {
        let crons = ["30 * * * *", "30 */2 * * *", "30 0-23/2 * * *"];

        let actual = crons.map(|cron| next(cron, "Europe/Berlin", "2026-03-29T00:30:00Z"));

        let expected = [
            "2026-03-29T01:30:00Z",
            "2026-03-29T02:30:00Z",
            "2026-03-29T02:30:00Z",
        ];
        assert_eq!(actual, expected);
    }

    #[test]
    fn wildcards_and_steps_run_again_in_a_repeated_hour() {
        // 02:45 the first time. The clocks then go back to 02:00.
        let crons = [
            "*/15 * * * *",
            "0 * * * *",
            "0 */2 * * *",
            "0 0-23/2 * * *",
            "0 0-5/2,12 * * *",
        ];

        let actual = crons.map(|cron| next(cron, "Europe/Berlin", "2026-10-25T00:45:00Z"));

        let expected = ["2026-10-25T01:00:00Z"; 5];
        assert_eq!(actual, expected);
    }

    #[test]
    fn steps_of_1_run_again_in_a_repeated_hour() {
        let crons = [
            "0 */1 * * *",
            "0 0-23/1 * * *",
            "0-59/1 2 * * *",
            "0-59/1 0 2 * * *",
            "0 2-2/1 * * *",
            "0 0-5/1,12 * * *",
            "0 12,0-5/1 * * *",
        ];

        // 02:59 the first time. The clocks then go back to 02:00.
        let actual = crons.map(|cron| next(cron, "Europe/Berlin", "2026-10-25T00:59:00Z"));

        let expected = ["2026-10-25T01:00:00Z"; 7];
        assert_eq!(actual, expected);
    }

    #[test]
    fn steps_of_1_skip_the_gap() {
        let crons = ["30 */1 * * *", "30 0-23/1 * * *", "30 0-2/1,12 * * *"];

        let actual = crons.map(|cron| next(cron, "Europe/Berlin", "2026-03-29T00:30:00Z"));

        let expected = [
            "2026-03-29T01:30:00Z",
            "2026-03-29T01:30:00Z",
            "2026-03-29T10:30:00Z",
        ];
        assert_eq!(actual, expected);
    }

    #[test]
    fn steps_of_days_do_not_matter_when_the_clocks_change() {
        let crons = [
            "30 2,14 */1 * *",
            "30 2,14 * 1-12/1 *",
            "30 2,14 * * 0-6/1",
            "0 30 2,14 1-31/1 * *",
        ];

        let spring = crons.map(|cron| next(cron, "Europe/Berlin", "2026-03-29T00:30:00Z"));
        let autumn = crons.map(|cron| next(cron, "Europe/Berlin", "2026-10-25T00:30:00Z"));

        let expected = [["2026-03-29T01:00:00Z"; 4], ["2026-10-25T13:30:00Z"; 4]];
        assert_eq!([spring, autumn], expected);
    }

    #[test]
    fn has_no_next_time_that_is_too_far_away() {
        let setup = Schedule::cron("* * * * *", "UTC").unwrap();
        let far_away = [100_000_000_000, i64::MAX as u64]
            .map(|seconds| UNIX_EPOCH + Duration::from_secs(seconds));

        let actual = far_away.map(|time| setup.next(time));

        let expected = [None, None];
        assert_eq!(actual, expected);
    }

    #[test]
    fn rejects_what_is_not_a_cron_expression() {
        let crons = ["", "0 9 * *", "61 * * * *", "0 0 9 * * * 2030"];

        // The parser words the rest of the message.
        let actual = crons.map(|cron| {
            let start = format!("invalid schedule: {cron:?}: ");
            rejection(cron, "UTC").starts_with(&start)
        });

        let expected = [true; 4];
        assert_eq!(actual, expected);
    }

    #[test]
    fn rejects_a_date_that_never_comes() {
        // The 30th of February.
        let actual = rejection("0 0 30 2 *", "UTC");

        let expected = r#"invalid schedule: "0 0 30 2 *" never matches"#;
        assert_eq!(actual, expected);
    }

    #[test]
    fn rejects_an_unknown_time_zone() {
        let actual = rejection("0 9 * * *", "Mars");

        let expected = r#"invalid schedule: unknown time zone "Mars""#;
        assert_eq!(actual, expected);
    }

    const STORED: &str = r#"{"cron":"0 9 * * mon-fri","time_zone":"Europe/Berlin"}"#;

    #[test]
    fn is_stored_as_it_was_written() {
        let setup = Schedule::cron("0 9 * * mon-fri", "Europe/Berlin").unwrap();

        let actual = serde_json::to_string(&setup).unwrap();

        let expected = STORED;
        assert_eq!(actual, expected);
    }

    #[test]
    fn reads_what_was_stored() {
        let actual: Schedule = serde_json::from_str(STORED).unwrap();

        let expected = Schedule::cron("0 9 * * mon-fri", "Europe/Berlin").unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn a_stored_step_of_1_keeps_its_text_and_follows_the_clock() {
        let setup = STORED.replace("0 9 * * mon-fri", "0  0-23/1 * * *");

        let schedule: Schedule = serde_json::from_str(&setup).unwrap();
        let stored = serde_json::to_string(&schedule).unwrap();
        let after = DateTime::parse_from_rfc3339("2026-10-25T00:59:00Z").unwrap();
        let next = schedule.next(after.into()).map(DateTime::<Utc>::from);

        let expected = DateTime::parse_from_rfc3339("2026-10-25T01:00:00Z").unwrap();
        assert_eq!((stored, next), (setup, Some(expected.into())));
    }

    #[test]
    fn does_not_read_an_invalid_schedule() {
        let setup = STORED.replace("0 9 * * mon-fri", "0 0 30 2 *");

        let actual = serde_json::from_str::<Schedule>(&setup).map_err(|e| e.to_string());

        let expected = Err(r#"invalid schedule: "0 0 30 2 *" never matches"#.into());
        assert_eq!(actual, expected);
    }
}
