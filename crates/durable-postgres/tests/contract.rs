//! What every `durable::Storage` must do, run against each of them. The one in
//! Postgres uses `TEST_DATABASE_URL`, which the tests write to.

mod setup;

use std::time::{Duration, UNIX_EPOCH};

use durable::Outcome::{Applied, Conflict, Ignored};
use durable::{Memory, Storage};
use durable_json::JsonFile;
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use setup::{
    Base, BusyStop, FIRST, LONG, Operation, Reply, Report, SECOND, Setup, claim, claim_for,
    claim_with_leftovers, claimed, commit, finish, give_back, instance, look, renew, renew_for,
    resume, retry, stop, stop_of, task,
};

const LIMITS: Limits = Limits {
    operation_timeout: Duration::from_secs(5),
    connection_timeout: Duration::from_secs(5),
    max_connections: 10,
};

const LOCK_RETRY: Duration = Duration::from_millis(2);

async fn postgres() -> Postgres {
    let url = std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md");
    let postgres = Postgres::new(&url, LIMITS).unwrap();
    postgres.migrate().await.unwrap();
    postgres
}

/// Defines each test for every storage.
macro_rules! contract {
    ($($test:ident)*) => {
        mod memory {
            $(#[tokio::test(start_paused = true)]
            async fn $test() {
                super::$test(super::Setup::new(super::Memory::default())).await;
            })*
        }

        mod json_file {
            $(#[tokio::test]
            async fn $test() {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("store.json");
                let storage = super::JsonFile::new(path, super::LOCK_RETRY);
                super::$test(super::Setup::new(storage)).await;
            })*
        }

        mod postgres {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $test() {
                super::$test(super::Setup::new(super::postgres().await)).await;
            })*
        }
    };
}

contract! {
    an_instance_without_a_commit_has_no_state
    keeps_the_first_state_byte_for_byte
    keeps_a_changed_state_byte_for_byte
    refuses_to_create_an_instance_twice
    refuses_a_commit_on_an_old_version
    refuses_a_commit_on_an_unknown_version
    takes_a_named_event_once
    another_instance_takes_an_event_with_the_same_id
    keeps_instances_of_an_owner_apart
    keeps_users_of_an_org_apart
    keeps_orgs_of_a_user_apart
    keeps_programs_apart
    finds_no_state_of_another_owner
    claims_tasks_of_every_owner
    claims_tasks_in_order_up_to_the_limit
    claims_a_task_as_it_was_queued
    a_delayed_task_cannot_be_claimed
    claims_a_delayed_task_when_its_delay_is_over
    a_task_is_never_due_before_its_time
    the_longest_delay_never_ends
    a_retry_can_take_the_longest_delay
    the_longest_lease_never_ends
    a_renewal_can_take_the_longest_lease
    a_task_with_the_longest_lease_can_be_finished
    another_worker_gets_a_task_when_its_lease_ends
    a_lost_lease_cannot_finish_the_task
    a_lost_lease_cannot_reschedule_the_task
    a_lost_lease_cannot_commit_a_result
    a_lost_lease_does_not_harm_the_next_one
    renewing_extends_a_lease
    renewing_never_shortens_a_lease
    a_retry_is_a_new_attempt
    a_retry_waits_for_its_delay
    an_unused_attempt_does_not_count
    claims_no_leftovers_if_none_are_allowed
    claims_leftovers_before_other_tasks
    the_limit_includes_leftovers
    a_task_whose_renewed_lease_ends_is_a_leftover
    a_leftover_that_is_retried_is_none_any_more
    a_commit_completes_its_task
    a_commit_completes_its_task_once
    a_refused_result_changes_nothing
    a_refused_result_keeps_the_lease
    a_refused_event_changes_nothing
    a_refused_event_does_not_use_up_its_id
    finishes_a_task
    finishes_a_task_once
    only_one_of_many_concurrent_commits_creates_an_instance
    only_one_of_many_concurrent_commits_changes_an_instance
    concurrent_claims_share_no_task
    an_event_of_a_running_command_keeps_its_lease
    an_event_counts_until_another_worker_has_the_task
    an_event_without_a_lease_is_ignored
    a_stop_holds_all_tasks
    a_second_stop_changes_nothing
    a_resume_on_another_version_is_refused
    a_resume_releases_the_tasks
    a_lease_from_before_a_stop_cannot_be_renewed
    a_lease_from_before_a_stop_cannot_finish_the_task
    a_lease_from_before_a_stop_cannot_commit_a_result
    a_stop_refuses_commits_from_before_it
    commits_from_before_a_stop_leave_no_tasks
    a_repeated_stop_refuses_a_resume_from_before_it
    stops_only_one_instance
    an_unknown_instance_cannot_be_stopped
    an_instance_of_another_program_cannot_be_stopped
    a_stop_wins_against_concurrent_work
}

async fn an_instance_without_a_commit_has_no_state(setup: Setup<impl Storage>) {
    let actual = setup.execute(look()).await;

    let expected = Report::new(Reply::Nothing);
    assert_eq!(actual, expected);
}

/// JSONB would refuse this state.
async fn keeps_the_first_state_byte_for_byte(setup: Setup<impl Storage>) {
    let state = r#"{"text":"\u0000"}"#;

    let actual = setup.execute(commit(state)).await;

    let expected = Report::new(Reply::Commit(Applied)).state(state);
    assert_eq!(actual, expected);
}

/// JSONB would reorder this state.
async fn keeps_a_changed_state_byte_for_byte(setup: Setup<impl Storage>) {
    let state = r#"{"b":1, "a":1.10}"#;
    let setup = setup.with(commit("0"));

    let actual = setup.execute(commit(state)).await;

    let expected = Report::new(Reply::Commit(Applied)).state(state);
    assert_eq!(actual, expected);
}

async fn refuses_to_create_an_instance_twice(setup: Setup<impl Storage>) {
    let setup = setup.with(commit("1"));

    let actual = setup.execute(commit("2").based_on(Base::Nothing)).await;

    let expected = Report::new(Reply::Commit(Conflict)).state("1");
    assert_eq!(actual, expected);
}

async fn refuses_a_commit_on_an_old_version(setup: Setup<impl Storage>) {
    let setup = setup.with(commit("1")).with(commit("2"));

    let actual = setup.execute(commit("3").based_on(Base::Previous)).await;

    let expected = Report::new(Reply::Commit(Conflict)).state("2");
    assert_eq!(actual, expected);
}

async fn refuses_a_commit_on_an_unknown_version(setup: Setup<impl Storage>) {
    let setup = setup.with(commit("1"));

    let actual = setup.execute(commit("2").based_on(Base::Unknown)).await;

    let expected = Report::new(Reply::Commit(Conflict)).state("1");
    assert_eq!(actual, expected);
}

async fn takes_a_named_event_once(setup: Setup<impl Storage>) {
    let setup = setup.with(commit("1").named());

    let actual = setup.execute(commit("2").named()).await;

    let expected = Report::new(Reply::Commit(Ignored)).state("1");
    assert_eq!(actual, expected);
}

async fn another_instance_takes_an_event_with_the_same_id(setup: Setup<impl Storage>) {
    let setup = setup.with(commit("1").named());
    let other = instance("org", "user", "2");

    let actual = setup.execute(commit("2").named().to(other)).await;

    let expected = Report::new(Reply::Commit(Applied)).state("2");
    assert_eq!(actual, expected);
}

async fn keeps_instances_of_an_owner_apart(setup: Setup<impl Storage>) {
    let other = instance("org", "user", "2");
    let setup = setup.with(commit("1").to(other));

    let actual = setup.execute(commit("2").based_on(Base::Nothing)).await;

    let expected = Report::new(Reply::Commit(Applied)).state("2");
    assert_eq!(actual, expected);
}

async fn keeps_users_of_an_org_apart(setup: Setup<impl Storage>) {
    let other = instance("org", "user2", "1");
    let setup = setup.with(commit("1").to(other));

    let actual = setup.execute(commit("2").based_on(Base::Nothing)).await;

    let expected = Report::new(Reply::Commit(Applied)).state("2");
    assert_eq!(actual, expected);
}

async fn keeps_orgs_of_a_user_apart(setup: Setup<impl Storage>) {
    let other = instance("org2", "user", "1");
    let setup = setup.with(commit("1").to(other));

    let actual = setup.execute(commit("2").based_on(Base::Nothing)).await;

    let expected = Report::new(Reply::Commit(Applied)).state("2");
    assert_eq!(actual, expected);
}

async fn keeps_programs_apart(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).switch_program();
    let commit = commit("2").based_on(Base::Nothing).queues([task("2")]);

    let actual = setup.execute(commit).await;

    let expected = Report::new(Reply::Commit(Applied))
        .state("2")
        .claimable(["2"]);
    assert_eq!(actual, expected);
}

async fn finds_no_state_of_another_owner(setup: Setup<impl Storage>) {
    let setup = setup
        .with(commit("1").to(instance("org", "user", "2")))
        .with(commit("2").to(instance("org", "user2", "1")))
        .with(commit("3").to(instance("org2", "user", "1")));

    let actual = setup.execute(look()).await;

    let expected = Report::new(Reply::Nothing);
    assert_eq!(actual, expected);
}

async fn claims_tasks_of_every_owner(setup: Setup<impl Storage>) {
    let setup = one_task_for_each_owner(setup);

    let actual = setup.execute(claim(10)).await;

    let expected = Report::new(claimed([
        "1",
        "2 (of org/user/2)",
        "3 (of org/user2/1)",
        "4 (of org2/user/1)",
    ]))
    .state("0");
    assert_eq!(actual, expected);
}

/// Four instances, whose ids differ in one part each.
fn one_task_for_each_owner<S: Storage>(setup: Setup<S>) -> Setup<S> {
    let queue = |command| commit("0").queues([task(command)]);
    setup
        .with(queue("1").to(instance("org", "user", "1")))
        .with(queue("2").to(instance("org", "user", "2")))
        .with(queue("3").to(instance("org", "user2", "1")))
        .with(queue("4").to(instance("org2", "user", "1")))
}

async fn claims_tasks_in_order_up_to_the_limit(setup: Setup<impl Storage>) {
    let setup = setup.queue(["1", "2", "3"].map(task));

    let actual = setup.execute(claim(2)).await;

    let expected = Report::new(claimed(["1", "2"])).state("0").claimable(["3"]);
    assert_eq!(actual, expected);
}

async fn claims_a_task_as_it_was_queued(setup: Setup<impl Storage>) {
    let setup = setup.queue([task(r#""\u0000""#).max_attempts(1)]);

    let actual = setup.execute(claim(1)).await;

    let expected = Report::new(claimed([r#""\u0000" (at most 1)"#])).state("0");
    assert_eq!(actual, expected);
}

async fn a_delayed_task_cannot_be_claimed(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1").after(LONG)]);

    let actual = setup.execute(claim(1)).await;

    let expected = Report::new(claimed([])).state("0");
    assert_eq!(actual, expected);
}

async fn claims_a_delayed_task_when_its_delay_is_over(setup: Setup<impl Storage>) {
    let delay = Duration::from_millis(300);
    let setup = setup
        .queue([task("1").after(delay)])
        .with(Operation::Wait(delay));

    let actual = setup.execute(claim(1)).await;

    let expected = Report::new(claimed(["1"])).state("0");
    assert_eq!(actual, expected);
}

/// So a schedule cannot run twice for the same time, which is always a full second.
async fn a_task_is_never_due_before_its_time(setup: Setup<impl Storage>) {
    let since_1970 = setup.now().duration_since(UNIX_EPOCH).unwrap();
    let due_at = UNIX_EPOCH + Duration::from_secs(since_1970.as_secs() + 2);
    let setup = setup.queue([task("1").due_at(due_at)]);

    let actual = setup.first_claim_at().await;

    let expected = due_at..due_at + Duration::from_secs(5);
    assert!(expected.contains(&actual), "{actual:?} not in {expected:?}");
}

async fn the_longest_delay_never_ends(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1").after(Duration::MAX), task("2")]);

    let actual = setup.execute(claim(10)).await;

    let expected = Report::new(claimed(["2"])).state("0");
    assert_eq!(actual, expected);
}

async fn a_retry_can_take_the_longest_delay(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim(1);

    let actual = setup.execute(retry(FIRST, Duration::MAX)).await;

    let expected = Report::new(Reply::Done(true)).state("0");
    assert_eq!(actual, expected);
}

async fn the_longest_lease_never_ends(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]);

    let actual = setup.execute(claim_for(1, Duration::MAX)).await;

    let expected = Report::new(claimed(["1"])).state("0");
    assert_eq!(actual, expected);
}

async fn a_renewal_can_take_the_longest_lease(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim_and_crash(1);

    let actual = setup.execute(renew_for(FIRST, Duration::MAX)).await;

    let expected = Report::new(Reply::Done(true)).state("0");
    assert_eq!(actual, expected);
}

async fn a_task_with_the_longest_lease_can_be_finished(setup: Setup<impl Storage>) {
    let setup = setup
        .queue([task("1")])
        .with(claim_for(1, Duration::MAX))
        .with(renew_for(FIRST, Duration::MAX));

    let actual = setup.execute(finish(FIRST)).await;

    let expected = Report::new(Reply::Done(true)).state("0");
    assert_eq!(actual, expected);
}

async fn another_worker_gets_a_task_when_its_lease_ends(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim_and_crash(1);

    let actual = setup.execute(claim(1)).await;

    let expected = Report::new(claimed(["1 (attempt 2, leftover)"])).state("0");
    assert_eq!(actual, expected);
}

/// The first lease on the task ended, and another worker has the second one.
fn lose_the_first_lease<S: Storage>(setup: Setup<S>) -> Setup<S> {
    setup.queue([task("1")]).claim_and_crash(1).claim(1)
}

async fn a_lost_lease_cannot_finish_the_task(setup: Setup<impl Storage>) {
    let setup = lose_the_first_lease(setup);

    let actual = setup.execute(finish(FIRST)).await;

    let expected = Report::new(Reply::Done(false)).state("0");
    assert_eq!(actual, expected);
}

async fn a_lost_lease_cannot_reschedule_the_task(setup: Setup<impl Storage>) {
    let setup = lose_the_first_lease(setup);

    let actual = setup.execute(retry(FIRST, Duration::ZERO)).await;

    let expected = Report::new(Reply::Done(false)).state("0");
    assert_eq!(actual, expected);
}

async fn a_lost_lease_cannot_commit_a_result(setup: Setup<impl Storage>) {
    let setup = lose_the_first_lease(setup);
    let result = commit("1").completes(FIRST).queues([task("2")]);

    let actual = setup.execute(result).await;

    let expected = Report::new(Reply::Commit(Ignored)).state("0");
    assert_eq!(actual, expected);
}

async fn a_lost_lease_does_not_harm_the_next_one(setup: Setup<impl Storage>) {
    let setup = lose_the_first_lease(setup)
        .with(finish(FIRST))
        .with(retry(FIRST, Duration::ZERO))
        .with(commit("1").completes(FIRST));

    let actual = setup.execute(renew(SECOND)).await;

    let expected = Report::new(Reply::Done(true)).state("0");
    assert_eq!(actual, expected);
}

async fn renewing_extends_a_lease(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim_and_crash(1);

    let actual = setup.execute(renew(FIRST)).await;

    let expected = Report::new(Reply::Done(true)).state("0");
    assert_eq!(actual, expected);
}

/// A renewal can arrive late, when another worker has a longer lease on the same attempt.
async fn renewing_never_shortens_a_lease(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim(1);

    let actual = setup.execute(renew_for(FIRST, Duration::ZERO)).await;

    let expected = Report::new(Reply::Done(true)).state("0");
    assert_eq!(actual, expected);
}

async fn a_retry_is_a_new_attempt(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim(1);

    let actual = setup.execute(retry(FIRST, Duration::ZERO)).await;

    let expected = Report::new(Reply::Done(true))
        .state("0")
        .claimable(["1 (attempt 2)"]);
    assert_eq!(actual, expected);
}

async fn a_retry_waits_for_its_delay(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim(1);

    let actual = setup.execute(retry(FIRST, LONG)).await;

    let expected = Report::new(Reply::Done(true)).state("0");
    assert_eq!(actual, expected);
}

async fn an_unused_attempt_does_not_count(setup: Setup<impl Storage>) {
    let setup = setup
        .queue([task("1")])
        .claim(1)
        .with(retry(FIRST, Duration::ZERO))
        .claim(1);

    let actual = setup.execute(give_back(SECOND)).await;

    let expected = Report::new(Reply::Done(true))
        .state("0")
        .claimable(["1 (attempt 2)"]);
    assert_eq!(actual, expected);
}

/// The first three of six tasks.
fn leave_three_of_six_tasks<S: Storage>(setup: Setup<S>) -> Setup<S> {
    let tasks = ["1", "2", "3", "4", "5", "6"].map(task);
    setup.queue(tasks).claim_and_crash(3)
}

async fn claims_no_leftovers_if_none_are_allowed(setup: Setup<impl Storage>) {
    let setup = leave_three_of_six_tasks(setup);

    let actual = setup.execute(claim_with_leftovers(10, 0)).await;

    let expected = Report::new(claimed(["4", "5", "6"])).state("0").claimable([
        "1 (attempt 2, leftover)",
        "2 (attempt 2, leftover)",
        "3 (attempt 2, leftover)",
    ]);
    assert_eq!(actual, expected);
}

async fn claims_leftovers_before_other_tasks(setup: Setup<impl Storage>) {
    let setup = leave_three_of_six_tasks(setup);

    let actual = setup.execute(claim_with_leftovers(2, 1)).await;

    let expected = Report::new(claimed(["1 (attempt 2, leftover)", "4"]))
        .state("0")
        .claimable([
            "2 (attempt 2, leftover)",
            "3 (attempt 2, leftover)",
            "5",
            "6",
        ]);
    assert_eq!(actual, expected);
}

async fn the_limit_includes_leftovers(setup: Setup<impl Storage>) {
    let setup = leave_three_of_six_tasks(setup);

    let actual = setup.execute(claim_with_leftovers(1, 2)).await;

    let expected = Report::new(claimed(["1 (attempt 2, leftover)"]))
        .state("0")
        .claimable([
            "2 (attempt 2, leftover)",
            "3 (attempt 2, leftover)",
            "4",
            "5",
            "6",
        ]);
    assert_eq!(actual, expected);
}

async fn a_task_whose_renewed_lease_ends_is_a_leftover(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim_and_crash(1);

    let actual = setup.execute(renew_for(FIRST, Duration::ZERO)).await;

    let expected = Report::new(Reply::Done(true))
        .state("0")
        .claimable(["1 (attempt 2, leftover)"]);
    assert_eq!(actual, expected);
}

async fn a_leftover_that_is_retried_is_none_any_more(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim_and_crash(1).claim(1);

    let actual = setup.execute(retry(SECOND, Duration::ZERO)).await;

    let expected = Report::new(Reply::Done(true))
        .state("0")
        .claimable(["1 (attempt 3)"]);
    assert_eq!(actual, expected);
}

async fn a_commit_completes_its_task(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim_and_crash(1);
    let result = commit("1").completes(FIRST).queues([task("2")]);

    let actual = setup.execute(result).await;

    let expected = Report::new(Reply::Commit(Applied))
        .state("1")
        .claimable(["2"]);
    assert_eq!(actual, expected);
}

async fn a_commit_completes_its_task_once(setup: Setup<impl Storage>) {
    let result = commit("1").completes(FIRST).queues([task("2")]);
    let setup = setup
        .queue([task("1")])
        .claim_and_crash(1)
        .with(result.clone());

    let actual = setup.execute(result).await;

    let expected = Report::new(Reply::Commit(Ignored))
        .state("1")
        .claimable(["2"]);
    assert_eq!(actual, expected);
}

async fn a_refused_result_changes_nothing(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim(1);
    let result = commit("1").completes(FIRST).queues([task("2")]);

    let actual = setup.execute(result.based_on(Base::Nothing)).await;

    let expected = Report::new(Reply::Commit(Conflict)).state("0");
    assert_eq!(actual, expected);
}

async fn a_refused_result_keeps_the_lease(setup: Setup<impl Storage>) {
    let result = commit("1").completes(FIRST);
    let setup = setup
        .queue([task("1")])
        .claim(1)
        .with(result.based_on(Base::Nothing));

    let actual = setup.execute(renew(FIRST)).await;

    let expected = Report::new(Reply::Done(true)).state("0");
    assert_eq!(actual, expected);
}

async fn a_refused_event_changes_nothing(setup: Setup<impl Storage>) {
    let setup = setup.with(commit("0"));
    let event = commit("1").named().queues([task("1")]);

    let actual = setup.execute(event.based_on(Base::Nothing)).await;

    let expected = Report::new(Reply::Commit(Conflict)).state("0");
    assert_eq!(actual, expected);
}

async fn a_refused_event_does_not_use_up_its_id(setup: Setup<impl Storage>) {
    let setup = setup
        .with(commit("0"))
        .with(commit("1").named().based_on(Base::Nothing));

    let actual = setup.execute(commit("1").named()).await;

    let expected = Report::new(Reply::Commit(Applied)).state("1");
    assert_eq!(actual, expected);
}

async fn finishes_a_task(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim_and_crash(1);

    let actual = setup.execute(finish(FIRST)).await;

    let expected = Report::new(Reply::Done(true)).state("0");
    assert_eq!(actual, expected);
}

async fn finishes_a_task_once(setup: Setup<impl Storage>) {
    let setup = setup
        .queue([task("1")])
        .claim_and_crash(1)
        .with(finish(FIRST));

    let actual = setup.execute(finish(FIRST)).await;

    let expected = Report::new(Reply::Done(false)).state("0");
    assert_eq!(actual, expected);
}

async fn only_one_of_many_concurrent_commits_creates_an_instance(setup: Setup<impl Storage>) {
    let commits = vec![commit("1"); 10];

    let actual = setup.execute_at_once(commits).await;

    let expected = [vec![Applied], vec![Conflict; 9]].concat();
    assert_eq!(actual, expected);
}

async fn only_one_of_many_concurrent_commits_changes_an_instance(setup: Setup<impl Storage>) {
    let setup = setup.with(commit("0"));
    let commits = vec![commit("1"); 10];

    let actual = setup.execute_at_once(commits).await;

    let expected = [vec![Applied], vec![Conflict; 9]].concat();
    assert_eq!(actual, expected);
}

async fn concurrent_claims_share_no_task(setup: Setup<impl Storage>) {
    let commands: Vec<_> = (10..60).map(|n| n.to_string()).collect();
    let setup = setup.queue(commands.iter().map(|command| task(command)));

    let actual = setup.claim_everything_with(10).await;

    let expected = commands;
    assert_eq!(actual, expected);
}

async fn an_event_of_a_running_command_keeps_its_lease(setup: Setup<impl Storage>) {
    let setup = setup
        .queue([task("1")])
        .claim(1)
        .with(commit("1").while_running(FIRST));

    let actual = setup.execute(renew(FIRST)).await;

    let expected = Report::new(Reply::Done(true)).state("1");
    assert_eq!(actual, expected);
}

async fn an_event_counts_until_another_worker_has_the_task(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).claim_and_crash(1);

    let actual = setup.execute(commit("1").while_running(FIRST)).await;

    let expected = Report::new(Reply::Commit(Applied))
        .state("1")
        .claimable(["1 (attempt 2, leftover)"]);
    assert_eq!(actual, expected);
}

async fn an_event_without_a_lease_is_ignored(setup: Setup<impl Storage>) {
    let setup = lose_the_first_lease(setup);

    let actual = setup.execute(commit("1").while_running(FIRST)).await;

    let expected = Report::new(Reply::Commit(Ignored)).state("0");
    assert_eq!(actual, expected);
}

/// The first task is running, and the second one is delayed.
fn run_one_of_two_tasks<S: Storage>(setup: Setup<S>) -> Setup<S> {
    setup.queue([task("1"), task("2").after(LONG)]).claim(1)
}

async fn a_stop_holds_all_tasks(setup: Setup<impl Storage>) {
    let setup = run_one_of_two_tasks(setup).with(commit("1").queues([task("3")]));

    let actual = setup.execute(stop()).await;

    let expected = Report::new(Reply::Done(true)).state("1").stopped();
    assert_eq!(actual, expected);
}

async fn a_second_stop_changes_nothing(setup: Setup<impl Storage>) {
    let setup = run_one_of_two_tasks(setup).with(stop());

    let actual = setup.execute(stop()).await;

    let expected = Report::new(Reply::Done(false)).state("0").stopped();
    assert_eq!(actual, expected);
}

async fn a_resume_on_another_version_is_refused(setup: Setup<impl Storage>) {
    let setup = run_one_of_two_tasks(setup).with(stop());

    let actual = setup.execute(resume("1").based_on(Base::Unknown)).await;

    let expected = Report::new(Reply::Commit(Conflict)).state("0").stopped();
    assert_eq!(actual, expected);
}

/// The running task starts again, and the delayed one keeps its delay.
async fn a_resume_releases_the_tasks(setup: Setup<impl Storage>) {
    let setup = run_one_of_two_tasks(setup).with(stop());

    let actual = setup.execute(resume("1")).await;

    let expected = Report::new(Reply::Commit(Applied))
        .state("1")
        .claimable(["1 (attempt 2)"]);
    assert_eq!(actual, expected);
}

/// A lease from before the stop is lost, although no one else has the task yet.
fn stop_and_resume<S: Storage>(setup: Setup<S>) -> Setup<S> {
    run_one_of_two_tasks(setup).with(stop()).with(resume("1"))
}

async fn a_lease_from_before_a_stop_cannot_be_renewed(setup: Setup<impl Storage>) {
    let setup = stop_and_resume(setup);

    let actual = setup.execute(renew(FIRST)).await;

    let expected = Report::new(Reply::Done(false))
        .state("1")
        .claimable(["1 (attempt 2)"]);
    assert_eq!(actual, expected);
}

async fn a_lease_from_before_a_stop_cannot_finish_the_task(setup: Setup<impl Storage>) {
    let setup = stop_and_resume(setup);

    let actual = setup.execute(finish(FIRST)).await;

    let expected = Report::new(Reply::Done(false))
        .state("1")
        .claimable(["1 (attempt 2)"]);
    assert_eq!(actual, expected);
}

async fn a_lease_from_before_a_stop_cannot_commit_a_result(setup: Setup<impl Storage>) {
    let setup = stop_and_resume(setup);

    let actual = setup.execute(commit("2").completes(FIRST)).await;

    let expected = Report::new(Reply::Commit(Ignored))
        .state("1")
        .claimable(["1 (attempt 2)"]);
    assert_eq!(actual, expected);
}

/// Each of these can be a conflict or ignored, so only the effect counts.
async fn a_stop_refuses_commits_from_before_it(setup: Setup<impl Storage>) {
    let late = commit("1").queues([task("2")]).based_on(Base::Previous);
    let setup = setup
        .queue([task("1")])
        .claim(1)
        .with(stop())
        .with(late.clone())
        .with(late.clone().named())
        .with(late.clone().completes(FIRST))
        .with(late.while_running(FIRST));

    let actual = setup.execute(look()).await;

    let expected = Report::new(Reply::Nothing).state("0").stopped();
    assert_eq!(actual, expected);
}

async fn commits_from_before_a_stop_leave_no_tasks(setup: Setup<impl Storage>) {
    let late = commit("1").queues([task("2")]).based_on(Base::Previous);
    let setup = setup
        .queue([task("1")])
        .claim(1)
        .with(stop())
        .with(late.clone())
        .with(late.clone().named())
        .with(late.clone().completes(FIRST))
        .with(late.while_running(FIRST));

    let actual = setup.execute(resume("3")).await;

    let expected = Report::new(Reply::Commit(Applied))
        .state("3")
        .claimable(["1 (attempt 2)"]);
    assert_eq!(actual, expected);
}

/// The caller of that resume may have given up, and it can still be under way.
async fn a_repeated_stop_refuses_a_resume_from_before_it(setup: Setup<impl Storage>) {
    let setup = run_one_of_two_tasks(setup).with(stop()).with(stop());

    let actual = setup.execute(resume("1").based_on(Base::Previous)).await;

    let expected = Report::new(Reply::Commit(Conflict)).state("0").stopped();
    assert_eq!(actual, expected);
}

async fn stops_only_one_instance(setup: Setup<impl Storage>) {
    let setup = one_task_for_each_owner(setup);

    let actual = setup.execute(stop()).await;

    let expected = Report::new(Reply::Done(true))
        .state("0")
        .stopped()
        .claimable([
            "2 (of org/user/2)",
            "3 (of org/user2/1)",
            "4 (of org2/user/1)",
        ]);
    assert_eq!(actual, expected);
}

async fn an_unknown_instance_cannot_be_stopped(setup: Setup<impl Storage>) {
    let setup = one_task_for_each_owner(setup);
    let unknown = instance("org", "user", "3");

    let actual = setup.execute(stop_of(unknown)).await;

    let expected = Report::new(Reply::Done(false)).claimable([
        "1",
        "2 (of org/user/2)",
        "3 (of org/user2/1)",
        "4 (of org2/user/1)",
    ]);
    assert_eq!(actual, expected);
}

async fn an_instance_of_another_program_cannot_be_stopped(setup: Setup<impl Storage>) {
    let setup = setup.queue([task("1")]).switch_program();

    let actual = setup.execute(stop()).await;

    let expected = Report::new(Reply::Done(false));
    assert_eq!(actual, expected);
}

async fn a_stop_wins_against_concurrent_work(setup: Setup<impl Storage>) {
    let setup = setup.queue(vec![task("1"); 8]);

    let actual = setup.stop_busy_workers(5).await;

    // Nothing is lost: each completed task has led to the next.
    let stop = BusyStop {
        claimable_while_stopped: 0,
        changed_after_stop: false,
        claimable_after_resume: 8,
    };
    let expected = vec![stop; 5];
    assert_eq!(actual, expected);
}
