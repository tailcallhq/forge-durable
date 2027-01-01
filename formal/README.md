# Formal checks

Models in [TLA+](https://lamport.azurewebsites.net/tla/tla.html) of how engines and workers share instances and tasks. The TLC model checker visits every state that a model can reach within its bounds, and looks for one that breaks a property.

**These are bounded checks of models, not proofs of the Rust code.** A check that passes says that the design, as modelled, has no counterexample of that size. It says nothing about larger sizes, about what the model leaves out, or about a place where the model and the code differ.

The models match commit `6a6c6bbba0a21335af1aeb2b03ba49ce4d19aceb`. CI does not run them.

## Run them

You need Java 11 or later, `curl`, `sha256sum` and `timeout`, as on most Linux systems. The first run downloads TLC 1.7.4 and verifies its checksum.

```bash
formal/check-all quick                 # without the longer ones
formal/check-all                       # all of them
formal/tlc durable.tla small.cfg       # a single one
```

Each check gets at most 4 GB of heap, 4 threads and 5 minutes. One that is cut off shows nothing and counts as a failure. `check-all` exits with 0 only if every check ends as expected, which for some of them means with a counterexample. The full output is in `formal/.cache/results`.

On a machine that was busy with other builds, `quick` took 8 minutes, and the longest check took 3 minutes.

## What is modelled

One call of `Storage` is one atomic step in all three models.

### `durable.tla`: the tasks of one instance

Claim, start, retry, commit, renewal, the end of a lease, crash, lost answers, `stop`, `resume` and `send_once`.

| Property | Meaning |
|---|---|
| `ResultOnce` | the last events of a command, and an event of `send_once`, are applied at most once |
| `NoEventLost` | the state contains every event that was committed |
| `NoCommandLost` | a task is removed only with its result, and a commit that queues a task does queue it |
| `Fenced` | a worker whose lease was replaced commits nothing |
| `NoClaimWhileStopped` | no task of a stopped instance is claimed or leased |
| `StoppedIsFrozen`, `OnlyResumeEndsStop` | no event is applied to a stopped instance, and only `resume` ends a stop |
| `AttemptLimit` | a command starts no more often than its maximum |
| `AllDone` | every task is done at some point |

- `Fenced` is about a lease that was replaced. A lease that is over, but that nobody else has claimed, can still be renewed and used for a commit. That is how the code is meant to work.
- `AllDone` assumes that a worker that can go on does so at some point, that a lease without a holder ends, that callers try again, that whoever stops an instance resumes it, and that faults and stops are finite.

| Config | Bounds |
|---|---|
| `small` | 2 workers, 1 task, 2 attempts, 2 faults, 1 stop, 1 event while the handler runs |
| `three` | the same with 3 workers |
| `view-two` | 2 workers, 2 independent tasks, no event while the handler runs |
| `live` | `AllDone` only: 2 workers, a task whose result queues another, no event while the handler runs |
| `view-chain` | `small` with a task whose result queues another |
| `view-stops`, `view-stops3` | 2 or 3 workers, 1 task, 3 attempts, 3 faults, 2 stops |
| `view-chain-stops` | `view-chain` with 3 attempts and 2 stops |

A worker here runs one task at a time. A fault is a crash, an error, a lost answer, or a lease that ends while its holder lives.

The `view-` configs use `VIEW View`, which merges states that differ only in what no step reads. That is tested, not proved: `viewcheck` reaches the same views with and without it, at the size of `small`. After adding a variable, or a step that reads more, update `View` too. Do not use it for `MidOnce`, for `AllDone`, or for the breaks `version` and `stopversion`.

### `attempts.tla`: attempt numbers that are used again

One task and the lease checks of its statements. A worker that cannot read a command gives its attempt back (`AttemptUse::Unused`), so the next claim gets the same number. Statements can reach the database after their caller gave up.

| Property | Meaning |
|---|---|
| `OnlyTheHolder` | no statement of an earlier holder passes the check of the lease |
| `StartLimit`, `ResultOnce` | as `AttemptLimit` and `ResultOnce` above |
| `StaleBelow` | why it holds: an earlier holder never has the number of a newer lease |

It holds because the call that gives an attempt back is the last one of its holder and is never repeated. The break `tryagain` repeats it, and a command with one attempt then starts twice. Bounds: 2 workers that cannot read the command and 2 that can (`attempts-large`: 3), attempt numbers up to 3, 4 or 5, and at most 2 late statements at once. Faults and stops have no limit, except in `attempts-count`, which has none of them.

### `wake.tla`: how long a due task waits

The loop of `Worker::run`, with times as small countdowns. So a run, and the number of faults, stops and commands in it, has no limit.

| Property | Meaning |
|---|---|
| `PollBound` | a due task waits at most `poll_interval` and two calls of `claim` for a worker with a free slot |
| `AtOnce` | only the two calls, if a clone of the worker's engine queued or resumed it |
| `LeftoverBound` | a loose bound for tasks whose lease is over, which are taken over one at a time |
| `Slots` | a worker never runs more than `concurrency` tasks |

Bounds: 1 worker and 2 tasks; 3 tasks and 2 slots in `wake-conc2`; 2 workers on two engines in `wake-two`, without pacing. Two workers with pacing are too many states for the time limit and are not checked. A failed claim starts a new wait, and so does one that fills the last slot if claims take time. It relies on Tokio's documented promise that a `Notified` gets `notify_waiters` from its creation on.

## Broken on purpose

A check that cannot fail is worth nothing. So each `break-` config takes one safeguard out of the model, such as the check of the lease in a commit, and `check-all` expects the counterexample. `wake-reach` must fail too: it shows that a wait as long as the bound of `PollBound` is reached.

## Known counterexamples

Two stronger properties do **not** hold for the code as it is. `check-all` expects both to fail, and tests against the library showed the same behaviour.

- **`MidOnce` (`mid-once.cfg`): an event that a running command dispatched can be applied twice within one attempt.** The commit is stored but its answer is lost, so the worker commits the event again. Without a fault it holds (`mid-no-fault.cfg`). The last events of a command are not affected.
- **`NoStartWhileStopped` (`no-start.cfg`): a command can start after `Engine::stop` has returned.** A worker claims the task, the instance is stopped, and then the handler starts. Nothing that it dispatches is applied, but its side effects happen until the worker notices the stop.

If a fix makes one of them hold, change its line in `check-all` to `holds`.

## What is left out

- Real lengths of leases, backoff and delays, and clocks that differ.
- The inside of a call of `Storage`: locks, isolation levels, deadlocks, the connection pool, a transaction that stays open.
- The stores themselves, schedules, migrations, files, and stored data that cannot be read. Only `attempts.tla` has a command that cannot be read.
- Handlers that block their thread, or that go on elsewhere after they are dropped, and how Tokio shares time within a task.
- A panic in `update` or a handler, several commands from one event, and a handler that ends without an event.
- Shutdown, and several instances or owners.

## When the code changes

Comments in the models name the function or SQL file that a step follows. If one of those changes what it does, change the model in the same pull request, run `formal/check-all`, and update the commit above. For a new property, add a break that it catches. A counterexample is a lead: reproduce it with a Rust test before calling it a bug.
