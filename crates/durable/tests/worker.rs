//! What a worker makes of a program, also when something goes wrong.

mod setup;

use std::collections::HashSet;
use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use durable::{Cmd, Schedule, WorkerOptions};
use pretty_assertions::assert_eq;
use setup::{ONCE, OPTIONS, Report, Setup, TO_THE_END, every_10_seconds, run, seconds};

const HOUR: Duration = seconds(3_600);
const MILLISECOND: Duration = Duration::from_millis(1);

/// Finds nothing by polling, so it has to be woken up.
const NEVER_POLLS: WorkerOptions = WorkerOptions {
    poll_interval: HOUR,
    ..OPTIONS
};

const ONE_AT_A_TIME: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::new(1).unwrap(),
    ..OPTIONS
};

const PACED: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::new(10).unwrap(),
    takeover_interval: seconds(7),
    ..OPTIONS
};

#[tokio::test(start_paused = true)]
async fn an_instance_without_events_has_no_state() {
    let setup = Setup::new();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default();
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn an_instance_starts_with_its_first_event() {
    let setup = Setup::new().start(Cmd::none());

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default().state([]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn applies_an_event_with_the_same_id_once() {
    let setup = Setup::new().send_once("a").send_once("a");

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default().state(["a done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_result_can_start_the_next_command() {
    let setup = Setup::new().worker().start(run("a>b"));

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["a>b at 0s", "b at 0s"])
        .state(["a>b done", "b done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_new_task_wakes_the_worker_before_the_next_poll() {
    let setup = Setup::new().worker().wait(seconds(5)).start(run("a>b"));

    let actual = setup.execute(MILLISECOND).await;

    let expected = Report::default()
        .attempts(["a>b at 5s", "b at 5s"])
        .state(["a>b done", "b done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_delay_outlives_the_worker() {
    let setup = Setup::new()
        .worker()
        .start(run("later").after(HOUR))
        .wait(HOUR / 2)
        .crash()
        .worker();

    let actual = setup.execute(HOUR).await;

    let expected = Report::default()
        .attempts(["later at 3600s"])
        .state(["later done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn repeats_a_command_on_a_schedule() {
    let setup = Setup::new()
        .worker()
        .wait(seconds(5))
        .start(run("tick").at_next(&every_10_seconds()));

    let actual = setup.execute(seconds(30)).await;

    let expected = Report::default()
        .attempts(["tick at 10s", "tick at 20s", "tick at 30s"])
        .state(["tick done"; 3]);
    assert_eq!(actual, expected);
}

/// Without a worker, so that the report shows when the command is due.
fn backup_at_nine() -> Setup {
    let nine = Schedule::cron("0 9 * * *", "UTC").unwrap();
    Setup::new().start(run("backup").at_next(&nine))
}

#[tokio::test(start_paused = true)]
async fn a_scheduled_command_is_not_due_before_its_time() {
    let setup = backup_at_nine();

    let actual = setup.execute(9 * HOUR - MILLISECOND).await;

    let expected = Report::default().state([]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_scheduled_command_is_due_exactly_at_its_time() {
    let setup = backup_at_nine();

    let actual = setup.execute(9 * HOUR).await;

    let expected = Report::default().state([]).queue(["backup, attempt 1"]);
    assert_eq!(actual, expected);
}

/// Without a worker, sends the second one exactly at the time of the schedule.
fn backup_again_at_nine() -> Setup {
    let nine = Schedule::cron("0 9 * * *", "UTC").unwrap();
    let again = run("again").at_next(&nine);
    backup_at_nine().wait(9 * HOUR).start(again)
}

#[tokio::test(start_paused = true)]
async fn at_the_time_of_a_schedule_the_next_one_is_not_due_within_a_day() {
    let setup = backup_again_at_nine();

    let actual = setup.execute(24 * HOUR - MILLISECOND).await;

    let expected = Report::default().state([]).queue(["backup, attempt 1"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn at_the_time_of_a_schedule_the_next_one_is_due_after_a_day() {
    let setup = backup_again_at_nine();

    let actual = setup.execute(24 * HOUR).await;

    let expected = Report::default()
        .state([])
        .queue(["backup, attempt 1", "again, attempt 1"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_scheduled_command_skips_the_times_that_pass_while_it_runs() {
    let setup = Setup::new()
        .worker()
        .start(run("slow tick").at_next(&every_10_seconds()));

    let actual = setup.execute(seconds(125)).await;

    let expected = Report::default()
        .attempts(["slow tick at 10s", "slow tick at 120s"])
        .state(["slow tick done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn makes_up_once_for_the_times_that_pass_without_a_worker() {
    let setup = Setup::new()
        .start(run("tick").at_next(&every_10_seconds()))
        .wait(seconds(35))
        .worker();

    let actual = setup.execute(seconds(10)).await;

    let expected = Report::default()
        .attempts(["tick at 35s", "tick at 40s"])
        .state(["tick done"; 2]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_delay_moves_a_scheduled_command_to_a_later_time() {
    let (schedule, delay) = (every_10_seconds(), seconds(15));
    let setup = Setup::new().worker().start(Cmd::batch([
        run("a").after(delay).at_next(&schedule),
        run("b").at_next(&schedule).after(delay),
        run("c").after(delay),
    ]));

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["c at 15s", "a at 20s", "b at 20s"])
        .state(["c done", "a done", "b done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn tells_the_program_after_the_last_failed_attempt() {
    let setup = Setup::new().start(run("fail")).worker();

    let actual = setup.execute(TO_THE_END).await;

    // Waits 10 s, then 20 s, then the maximum of 25 s instead of 40 s.
    let expected = Report::default()
        .attempts(["fail at 0s", "fail at 10s", "fail at 30s", "fail at 55s"])
        .state([r#"fail Failed("no luck 4")"#]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_command_with_one_attempt_never_starts_twice() {
    let cmds = Cmd::batch([run("fail"), run("panic")]);
    let setup = Setup::new().start(cmds.max_attempts(ONCE)).worker();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["fail at 0s", "panic at 0s"])
        .state([r#"fail Failed("no luck 1")"#, "panic Interrupted"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn another_worker_takes_over_after_a_crash() {
    let setup = Setup::new()
        .start(run("slow"))
        .worker()
        .wait(seconds(5))
        .crash()
        .worker();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["slow at 0s", "slow at 30s"])
        .state(["slow done"]);
    assert_eq!(actual, expected);
}

/// Leaves four tasks behind at 5 s, whose leases end at 30 s.
fn crash_with_four_tasks() -> Setup {
    Setup::new()
        .start(Cmd::batch(["slow"; 4].map(run)))
        .worker_with(PACED)
        .wait(seconds(5))
        .crash()
}

#[tokio::test(start_paused = true)]
async fn takes_over_leftover_tasks_one_at_a_time() {
    let setup = crash_with_four_tasks().worker_with(PACED);

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts([
            "slow at 0s",
            "slow at 0s",
            "slow at 0s",
            "slow at 0s",
            "slow at 30s",
            "slow at 37s",
            "slow at 44s",
            "slow at 51s",
        ])
        .state(["slow done"; 4]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_takeover_does_not_wait_for_the_next_poll() {
    let setup = crash_with_four_tasks().worker_with(WorkerOptions {
        poll_interval: seconds(20),
        ..PACED
    });

    let actual = setup.execute(TO_THE_END).await;

    // It looks at 5 s, 25 s and 45 s, and after that whenever it may take one over.
    let expected = Report::default()
        .attempts([
            "slow at 0s",
            "slow at 0s",
            "slow at 0s",
            "slow at 0s",
            "slow at 45s",
            "slow at 52s",
            "slow at 59s",
            "slow at 66s",
        ])
        .state(["slow done"; 4]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn the_longest_interval_stops_only_further_takeovers() {
    let setup = crash_with_four_tasks()
        .worker_with(WorkerOptions {
            takeover_interval: Duration::MAX,
            takeover_jitter: seconds(1),
            ..PACED
        })
        .wait(seconds(995))
        .start(run("a"));

    let actual = setup.execute(seconds(1)).await;

    let expected = Report::default()
        .attempts([
            "slow at 0s",
            "slow at 0s",
            "slow at 0s",
            "slow at 0s",
            "slow at 30s",
            "a at 1000s",
        ])
        .state(["slow done", "a done"])
        .queue(["slow, attempt 2"; 3]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn takes_over_all_at_once_without_an_interval() {
    let setup = crash_with_four_tasks().worker_with(WorkerOptions {
        takeover_interval: Duration::ZERO,
        takeover_jitter: seconds(100),
        ..PACED
    });

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts([
            "slow at 0s",
            "slow at 0s",
            "slow at 0s",
            "slow at 0s",
            "slow at 30s",
            "slow at 30s",
            "slow at 30s",
            "slow at 30s",
        ])
        .state(["slow done"; 4]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn new_tasks_and_retries_do_not_wait_for_leftover_tasks() {
    let setup = crash_with_four_tasks()
        .worker_with(PACED)
        .wait(seconds(26))
        .start(Cmd::batch(["a", "b", "fail once"].map(run)));

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts([
            "slow at 0s",
            "slow at 0s",
            "slow at 0s",
            "slow at 0s",
            "slow at 30s",
            "a at 31s",
            "b at 31s",
            "fail once at 31s",
            "slow at 37s",
            "fail once at 41s",
            "slow at 44s",
            "slow at 51s",
        ])
        .state([
            "a done",
            "b done",
            "try 1 done",
            "try 2 done",
            "fail once done",
            "slow done",
            "slow done",
            "slow done",
            "slow done",
        ]);
    assert_eq!(actual, expected);
}

/// The waits between takeovers at least 7 s apart, with up to 5 s of jitter.
async fn waits_with_jitter() -> HashSet<u64> {
    let setup = crash_with_four_tasks().worker_with(WorkerOptions {
        takeover_jitter: seconds(5),
        ..PACED
    });
    let mut waits = HashSet::new();
    for _ in 0..20 {
        // The first four starts were before the crash.
        waits.extend(&setup.execute(TO_THE_END).await.waits()[4..]);
    }
    waits
}

#[tokio::test(start_paused = true)]
async fn the_jitter_only_makes_a_takeover_later() {
    // The starts are in whole seconds, so a wait can seem up to one second off.
    let possible = HashSet::from_iter(6..=13);

    let actual = waits_with_jitter().await;

    assert!(actual.is_subset(&possible), "{actual:?}");
}

#[tokio::test(start_paused = true)]
async fn the_jitter_differs_between_takeovers() {
    let actual = waits_with_jitter().await;

    assert!(actual.len() > 1, "{actual:?}");
}

#[tokio::test(start_paused = true)]
async fn a_command_can_take_longer_than_a_lease() {
    let setup = Setup::new().start(run("slow")).worker().worker();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["slow at 0s"])
        .state(["slow done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn storing_a_result_can_take_longer_than_a_lease() {
    let setup = Setup::new()
        .slow_results()
        .worker()
        .worker()
        .start(run("a").max_attempts(ONCE));

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default().attempts(["a at 0s"]).state(["a done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_command_without_an_event_is_done_too() {
    let setup = Setup::new().start(run("silent")).worker();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default().attempts(["silent at 0s"]).state([]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_command_can_dispatch_several_events() {
    let setup = Setup::new()
        .start(run("steps"))
        .worker()
        .wait(TO_THE_END)
        .count_commits();

    let actual = setup.execute(Duration::ZERO).await;

    // One commit each for the start, for `next`, and for all events of `steps`, which
    // returns without waiting after them.
    let expected = Report::default()
        .attempts(["steps at 0s", "next at 0s"])
        .state(["one>next done", "two done", "steps done", "next done"])
        .commits(3);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn events_are_applied_while_the_command_runs() {
    let setup = Setup::new().start(run("stream")).worker();

    let actual = setup.execute(seconds(1)).await;

    let expected = Report::default()
        .attempts(["stream at 0s", "next at 0s"])
        .state(["begin>next done", "next done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn later_events_are_applied_while_the_command_runs() {
    let setup = Setup::new().start(run("stream")).worker();

    let actual = setup.execute(seconds(51)).await;

    let expected = Report::default()
        .attempts(["stream at 0s", "next at 0s"])
        .state(["begin>next done", "next done", "middle done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn the_events_of_a_command_are_applied_once_and_in_order() {
    let setup = Setup::new().start(run("stream")).worker();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["stream at 0s", "next at 0s"])
        .state(["begin>next done", "next done", "middle done", "stream done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn applied_events_survive_a_crash() {
    let setup = Setup::new()
        .start(run("stream"))
        .worker()
        .wait(seconds(5))
        .crash();

    let actual = setup.execute(Duration::ZERO).await;

    let expected = Report::default()
        .attempts(["stream at 0s", "next at 0s"])
        .state(["begin>next done", "next done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn applied_events_can_repeat_after_a_crash() {
    let setup = Setup::new()
        .start(run("stream"))
        .worker()
        .wait(seconds(5))
        .crash()
        .worker();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["stream at 0s", "next at 0s", "stream at 30s", "next at 30s"])
        .state([
            "begin>next done",
            "next done",
            "begin>next done",
            "next done",
            "middle done",
            "stream done",
        ]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn events_wait_for_a_short_outage_while_the_command_runs() {
    // The event at 50 s comes during the outage, the end at 100 s after it.
    let setup = Setup::new()
        .start(run("stream"))
        .worker()
        .wait(seconds(45))
        .outage(seconds(10));

    let actual = setup.execute(seconds(5)).await;

    let expected = Report::default()
        .attempts(["stream at 0s", "next at 0s"])
        .state(["begin>next done", "next done", "middle done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn an_event_that_waited_for_an_outage_does_not_repeat_the_command() {
    let setup = Setup::new()
        .start(run("stream"))
        .worker()
        .wait(seconds(45))
        .outage(seconds(10));

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["stream at 0s", "next at 0s"])
        .state(["begin>next done", "next done", "middle done", "stream done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn the_events_of_a_failed_attempt_count() {
    let setup = Setup::new().start(run("fail once")).worker();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["fail once at 0s", "fail once at 10s"])
        .state(["try 1 done", "try 2 done", "fail once done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn runs_no_more_commands_at_once_than_allowed() {
    let setup = Setup::new()
        .start(Cmd::batch(["slow"; 3].map(run)))
        .worker();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["slow at 0s", "slow at 0s", "slow at 100s"])
        .state(["slow done"; 3]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn shutting_down_finishes_what_has_started() {
    let setup = Setup::new()
        .start(run("slow"))
        .worker()
        .wait(seconds(5))
        .shut_down()
        .wait(seconds(5))
        .start(run("late"));

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["slow at 0s"])
        .state(["slow done"])
        .queue(["late, attempt 1"])
        .worker_ended_at(100);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_short_outage_does_not_repeat_work() {
    // From before the result until after it, but shorter than a lease.
    let setup = Setup::new()
        .start(run("slow"))
        .worker()
        .wait(seconds(95))
        .outage(seconds(15));

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["slow at 0s"])
        .state(["slow done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn stops_a_command_when_its_lease_may_be_lost() {
    // The last renewal is at 10 s, so by 40 s another worker may have the task.
    let setup = Setup::new()
        .start(run("slow"))
        .worker()
        .wait(seconds(15))
        .outage(seconds(45));

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["slow at 0s", "slow at 60s"])
        .state(["slow done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn the_backoff_grows_by_the_configured_factor() {
    let setup = Setup::new().start(run("fail")).worker_with(WorkerOptions {
        backoff_factor: NonZeroU32::new(3).unwrap(),
        max_backoff: seconds(1_000),
        ..OPTIONS
    });

    let actual = setup.execute(TO_THE_END).await;

    // Waits 10 s, then 30 s, then 90 s.
    let expected = Report::default()
        .attempts(["fail at 0s", "fail at 10s", "fail at 40s", "fail at 130s"])
        .state([r#"fail Failed("no luck 4")"#]);
    assert_eq!(actual, expected);
}

/// During the outage the lease of the start ends, but not that of a renewal at 8 s.
fn outage_with_renewals(renewals: u32) -> Setup {
    Setup::new()
        .start(run("slow"))
        .worker_with(WorkerOptions {
            lease_renewals: NonZeroU32::new(renewals).unwrap(),
            ..OPTIONS
        })
        .wait(Duration::from_millis(8_500))
        .outage(seconds(28))
}

#[tokio::test(start_paused = true)]
async fn few_renewals_lose_the_lease_in_a_longer_outage() {
    let setup = outage_with_renewals(1);

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["slow at 0s", "slow at 37s"])
        .state(["slow done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn more_renewals_survive_a_longer_outage() {
    let setup = outage_with_renewals(29);

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["slow at 0s"])
        .state(["slow done"]);
    assert_eq!(actual, expected);
}

/// A command dispatches three events at once, and one more at its end.
fn burst_with_batches_of(max: usize) -> Setup {
    Setup::new()
        .start(run("burst"))
        .worker_with(WorkerOptions {
            max_event_batch: NonZeroUsize::new(max).unwrap(),
            ..OPTIONS
        })
        .wait(TO_THE_END)
        .count_commits()
}

/// The report of every burst, whatever the size of the batches.
fn burst_report() -> Report {
    Report::default()
        .attempts(["burst at 0s"])
        .state(["x done", "y done", "z done", "burst done"])
}

// In each of these, one commit is for the start, and one for the end.

#[tokio::test(start_paused = true)]
async fn applies_events_one_by_one_if_no_more_are_allowed() {
    let setup = burst_with_batches_of(1);

    let actual = setup.execute(Duration::ZERO).await;

    let expected = burst_report().commits(5);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn applies_no_more_events_in_one_commit_than_allowed() {
    let setup = burst_with_batches_of(2);

    let actual = setup.execute(Duration::ZERO).await;

    let expected = burst_report().commits(4);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn applies_all_waiting_events_in_one_commit_if_allowed() {
    let setup = burst_with_batches_of(3);

    let actual = setup.execute(Duration::ZERO).await;

    let expected = burst_report().commits(3);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn gives_up_on_a_result_after_the_store_timeout() {
    let setup = Setup::new()
        .start(run("slow"))
        .worker_with(WorkerOptions {
            store_timeout: seconds(5),
            store_retry_interval: seconds(2),
            ..OPTIONS
        })
        .wait(seconds(5))
        .shut_down()
        .wait(seconds(90))
        .storage_goes_down();

    let actual = setup.execute(TO_THE_END).await;

    // It tries at 100 s, 102 s, 104 s, and for the last time after the timeout.
    let expected = Report::default()
        .attempts(["slow at 0s"])
        .state([])
        .queue(["slow, attempt 2"])
        .worker_ended_at(106);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn leaves_a_command_that_it_cannot_read_to_another_release() {
    let setup = Setup::new()
        .start_unreadable_command()
        .worker()
        .wait(seconds(200))
        .crash();

    let actual = setup.execute(OPTIONS.unreadable_delay).await;

    let expected = Report::default().state([]).queue(["7, attempt 1"]);
    assert_eq!(actual, expected);
}

/// One command is running, and another is due in the middle of the stop.
fn stop_with_two_commands() -> Setup {
    let later = run("later").after(seconds(300));
    Setup::new()
        .start(Cmd::batch([run("slow"), later]))
        .worker()
        .wait(seconds(50))
        .shut_down()
        .stop()
        .worker()
        .wait(seconds(350))
}

#[tokio::test(start_paused = true)]
async fn a_stop_interrupts_a_running_command() {
    let setup = stop_with_two_commands();

    let actual = setup.execute(Duration::ZERO).await;

    // A shutdown waits for what has started, so the worker ends at once only if the
    // command was dropped.
    let expected = Report::default()
        .attempts(["slow at 0s"])
        .state([])
        .worker_ended_at(50);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_resume_starts_the_held_commands() {
    let setup = stop_with_two_commands().resume();

    let actual = setup.execute(TO_THE_END).await;

    // The delay of the other command was over during the stop.
    let expected = Report::default()
        .attempts(["slow at 0s", "slow at 400s", "later at 400s"])
        .state(["resumed done", "later done", "slow done"])
        .worker_ended_at(50);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn another_process_can_interrupt_a_command() {
    let setup = Setup::new()
        .start(run("slow"))
        .worker()
        .wait(seconds(1))
        .shut_down()
        .wait(seconds(4))
        .stop_from_another_process();

    let actual = setup.execute(TO_THE_END).await;

    // The worker notices when it renews the lease.
    let expected = Report::default()
        .attempts(["slow at 0s"])
        .state([])
        .worker_ended_at(10);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn an_interrupted_command_reports_nothing_after_a_quick_resume() {
    // Notices nothing by itself before the command dispatches its second event.
    let options = WorkerOptions {
        lease: seconds(600),
        ..OPTIONS
    };
    let setup = Setup::new()
        .start(run("stream"))
        .worker_with(options)
        .wait(seconds(20))
        .stop_from_another_process()
        .resume_from_another_process();

    let actual = setup.execute(TO_THE_END).await;

    // The first attempt keeps its slot until its next event is refused.
    let expected = Report::default()
        .attempts(["stream at 0s", "next at 0s", "stream at 20s", "next at 50s"])
        .state([
            "begin>next done",
            "next done",
            "resumed done",
            "begin>next done",
            "next done",
            "middle done",
            "stream done",
        ]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_stop_refuses_a_result_that_is_being_stored() {
    let setup = Setup::new()
        .slow_results()
        .worker()
        .start(run("a"))
        .wait(seconds(10))
        .stop()
        .wait(seconds(10))
        .resume();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["a at 0s", "a at 20s"])
        .state(["resumed done", "a done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_command_with_one_attempt_does_not_start_again_after_a_stop() {
    let setup = Setup::new()
        .start(run("slow").max_attempts(ONCE))
        .worker()
        .wait(seconds(5))
        .stop()
        .resume();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .attempts(["slow at 0s"])
        .state(["resumed done", "slow Interrupted"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn an_instance_without_events_cannot_be_stopped_or_resumed() {
    let setup = Setup::new().try_stop().try_resume();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default().answers(["stop: Ok(false)", "resume: Ok(false)"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_second_stop_changes_nothing() {
    let setup = Setup::new().start(Cmd::none()).stop().try_stop();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default().state([]).answers(["stop: Ok(false)"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_second_resume_changes_nothing() {
    let setup = Setup::new().start(Cmd::none()).stop().resume().try_resume();

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .state(["resumed done"])
        .answers(["resume: Ok(false)"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_stopped_instance_refuses_events() {
    let setup = Setup::new()
        .start(Cmd::none())
        .stop()
        .try_send("b")
        .try_send_once("a");

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .state([])
        .answers(["send b: Err(Stopped)", "send a once: Err(Stopped)"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_refused_event_does_not_use_up_its_id() {
    let setup = Setup::new()
        .start(Cmd::none())
        .stop()
        .try_send_once("a")
        .resume()
        .send_once("a");

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default()
        .state(["resumed done", "a done"])
        .answers(["send a once: Err(Stopped)"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn unreadable_states_do_not_hold_up_other_instances() {
    let mut setup = Setup::new()
        .unreadable_instances(20)
        .worker_with(WorkerOptions::builder().build())
        .wait(HOUR);
    for _ in 0..10 {
        setup = setup.start(run("healthy")).wait(seconds(7));
    }

    let actual = setup.execute(Duration::ZERO).await.starts();

    let expected: Vec<_> = (0..10).map(|n| 3_600 + 7 * n).collect();
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn leaves_an_instance_that_it_cannot_read_to_another_release() {
    let setup = Setup::new()
        .start_with_newer_state(run("a").max_attempts(ONCE))
        .worker()
        .wait(seconds(100))
        .crash();

    let actual = setup.execute(OPTIONS.unreadable_delay).await;

    let expected = Report::default()
        .state([r#"{"log":[]}"#])
        .queue(["a, attempt 1"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_newer_release_runs_what_an_older_one_beside_it_cannot_read() {
    let setup = Setup::new()
        .start_with_newer_state(run("a").max_attempts(ONCE))
        .worker()
        .wait(seconds(60))
        .worker_of_newer_release();

    let actual = setup.execute(TO_THE_END).await.without_times();

    let expected = Report::default()
        .attempts(["a in the newer release"])
        .state([r#"{"log":["a in the newer release done"]}"#]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn frees_the_slot_if_the_state_becomes_unreadable_while_the_command_runs() {
    let setup = Setup::new()
        .start(run("slow"))
        .worker_with(WorkerOptions {
            concurrency: NonZeroUsize::new(1).unwrap(),
            ..OPTIONS
        })
        .wait(seconds(50))
        .store_newer_state()
        .start_in("other", run("healthy"))
        .wait(seconds(350))
        .crash();

    let actual = setup.execute(OPTIONS.unreadable_delay).await;

    // The command did start, so that attempt counts.
    let expected = Report::default()
        .attempts(["slow at 0s", "healthy at 100s"])
        .state([r#"{"log":[]}"#])
        .queue(["slow, attempt 2"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_short_outage_before_a_command_starts_uses_no_attempt() {
    let setup = Setup::new()
        .start(run("a").max_attempts(ONCE))
        .worker()
        .no_loads_for(Duration::from_millis(4_500));

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default().attempts(["a at 5s"]).state(["a done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn stores_a_result_without_a_time_limit() {
    let setup = Setup::new().start(run("a")).worker_with(WorkerOptions {
        store_timeout: Duration::MAX,
        ..OPTIONS
    });

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default().attempts(["a at 0s"]).state(["a done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn a_busy_worker_starts_no_more_than_it_has_room_for() {
    let setup = Setup::new()
        .start(run("slow"))
        .worker()
        .wait(seconds(10))
        .start(Cmd::batch([run("slow"), run("slow")]));

    let actual = setup.execute(TO_THE_END).await.starts();

    let expected = [0, 10, 100];
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn looks_again_at_an_unreadable_command_after_the_configured_delay() {
    let setup = Setup::new()
        .start_unreadable_command()
        .worker()
        .wait(seconds(1))
        .crash();

    let actual = setup.execute(OPTIONS.unreadable_delay).await;

    let expected = Report::default().state([]).queue(["7, attempt 1"]);
    assert_eq!(actual, expected);
}

/// No one else may have claimed the command, so its result still counts.
#[tokio::test(start_paused = true)]
async fn still_stores_a_result_after_the_end_of_the_lease() {
    let setup = Setup::new()
        .slow_results()
        .no_renewals()
        .start(run("a"))
        .worker_with(ONE_AT_A_TIME);

    let actual = setup.execute(TO_THE_END).await;

    let expected = Report::default().attempts(["a at 0s"]).state(["a done"]);
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn race_of_a_new_command_and_a_claim() {
    let setup = Setup::new().worker_with(NEVER_POLLS).start(run("a"));

    let actual = setup.race(seconds(100), |report| report).await;

    let expected = Report::default().attempts(["a at 0s"]).state(["a done"]);
    assert_eq!(actual, [(0, expected)]);
}

/// The stop frees the only slot at once, also if the command is only just claimed.
#[tokio::test(start_paused = true)]
async fn race_of_a_stop_and_the_start_of_a_command() {
    let setup = Setup::new()
        .start(run("slow"))
        .worker_with(ONE_AT_A_TIME)
        .moment()
        .stop()
        .start_in("other", run("healthy"));

    let outcome = |report: Report| report.attempts_at("healthy");
    let actual = setup.race(seconds(50), outcome).await;

    let expected = Report::default().attempts(["healthy at 0s"]).state([]);
    assert_eq!(actual, [(0, expected)]);
}

#[tokio::test(start_paused = true)]
async fn race_of_a_resume_and_the_end_of_an_interrupted_command() {
    let setup = Setup::new()
        .start(run("slow"))
        .worker_with(NEVER_POLLS)
        .wait(seconds(10))
        .stop()
        .resume();

    let actual = setup.race(seconds(200), |report| report).await;

    let expected = Report::default()
        .attempts(["slow at 0s", "slow at 10s"])
        .state(["resumed done", "slow done"]);
    assert_eq!(actual, [(0, expected)]);
}

#[tokio::test(start_paused = true)]
async fn race_of_a_stop_and_a_result() {
    let setup = Setup::new()
        .start(run("a>b"))
        .worker()
        .worker()
        .moment()
        .stop()
        .moment()
        .resume();

    let outcome = |report: Report| report.without_attempts().without_the_resume();
    let actual = setup.race(seconds(100), outcome).await;

    let expected = Report::default().state(["a>b done", "b done"]);
    assert_eq!(actual, [(0, expected)]);
}

#[tokio::test(start_paused = true)]
async fn race_of_a_crash_and_a_result() {
    let setup = Setup::new()
        .start(run("a>b"))
        .worker()
        .worker()
        .moment()
        .crash();

    let outcome = |report: Report| report.without_attempts();
    let actual = setup.race(seconds(200), outcome).await;

    let expected = Report::default().state(["a>b done", "b done"]);
    assert_eq!(actual, [(0, expected)]);
}

/// Both change the same instance, so one has to start over from the state of the other.
#[tokio::test(start_paused = true)]
async fn race_of_two_results() {
    let setup = Setup::new()
        .start(Cmd::batch([run("a"), run("b")]))
        .worker();

    let actual = setup.race(seconds(100), Report::in_any_order).await;

    let expected = Report::default()
        .attempts(["a at 0s", "b at 0s"])
        .state(["a done", "b done"]);
    assert_eq!(actual, [(0, expected)]);
}
