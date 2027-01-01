------------------------------ MODULE durable ------------------------------
(* The task protocol of forge-durable, for ONE instance.                    *)
(* Comments name the code that a step follows: Worker::* in worker.rs and   *)
(* Engine::* in engine.rs of crates/durable/src, Postgres::* in             *)
(* crates/durable-postgres/src/postgres.rs, *.sql in crates/durable-postgres/sql. *)
(* One storage call is one atomic step. Time is not a number: a lease is    *)
(* valid or expired. ../README.md names the commit and what is left out.    *)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Workers,     \* each runs one task at a time; a clone is another one
          Sent,        \* tasks that a send_once queues
          Chained,     \* tasks that a result queues: task t queues t + 10
          MaxAttempts,
          MaxFaults,   \* crash, error, lost answer, late renewal: all together
          MaxStops,
          MidEvents,   \* TRUE: a handler may dispatch one event while it runs
          Break        \* the checks taken out on purpose, normally {}

Tasks   == Sent \cup Chained
Events  == ({"final", "send"} \X Tasks \X {0})
             \cup ({"mid"} \X Tasks \X (1..MaxAttempts)) \cup {<<"resume", 0, 0>>}
Final(t)  == <<"final", t, 0>>
Mid(t, a) == <<"mid", t, a>>
Send(t)   == <<"send", t, 0>>
Resumed   == <<"resume", 0, 0>>

VARIABLES version, stopped, state, \* the row of the instance
          task,                    \* its rows in durable.tasks
          w,                       \* the workers
          op,                      \* who sends events and resumes: load, commit
          faults, stops,
          ledger,                  \* ghost: every event whose commit was applied
          starts,                  \* ghost: how often each handler started
          bad                      \* ghost: forbidden steps that were taken
vars == <<version, stopped, state, task, w, op, faults, stops, ledger, starts, bad>>

Zero == [e \in Events |-> 0]
Idle == [pc |-> "idle", t |-> 0, a |-> 0, kind |-> "none", base |-> 0,
         snap |-> Zero, err |-> FALSE]
NoTask == [st |-> "none", attempts |-> 0, held |-> FALSE, expired |-> FALSE]
Resumer == 0                 \* one caller resumes, the others send
Callers == Sent \cup {Resumer}
Ready == [pc |-> "load", base |-> 0, snap |-> Zero]

Init == /\ version = 0 /\ stopped = FALSE /\ state = Zero
        /\ task = [t \in Tasks |-> NoTask]
        /\ w = [x \in Workers |-> Idle]
        /\ op = [c \in Callers |-> Ready]
        /\ faults = 0 /\ stops = 0
        /\ ledger = Zero /\ starts = [t \in Tasks |-> 0] /\ bad = {}

Add(f, e)  == [f EXCEPT ![e] = @ + 1]
Queued     == [NoTask EXCEPT !.st = "queued"]
Fault      == faults < MaxFaults /\ faults' = faults + 1
\* lock_task.sql, remove_task.sql, reschedule.sql: id, attempts, leased.
\* Not due_at: a lease that ended still counts until someone else claims it.
Holds(t, a) == task[t].st = "leased" /\ task[t].attempts = a
LeaseOk(t, a) == Holds(t, a) \/ ("lease" \in Break /\ task[t].st # "gone")

----------------------------------------------------------------------------
\* Worker::start, claim.sql. The attempt is counted by the claim.
CanClaim(t) == /\ \/ task[t].st = "queued"
                  \/ task[t].st = "leased" /\ task[t].expired
               /\ task[t].held => "held" \in Break
Claimed(t) == [task[t] EXCEPT !.st = "leased", !.expired = FALSE,
               !.attempts = IF "attempts" \in Break /\ @ > 0 THEN @ ELSE @ + 1]
Claim(x, t) ==
  /\ w[x].pc = "idle" /\ CanClaim(t)
  /\ task' = [task EXCEPT ![t] = Claimed(t)]
  /\ \/ /\ w' = [w EXCEPT ![x] = [Idle EXCEPT !.pc = "start", !.t = t,
                                               !.a = Claimed(t).attempts]]
        /\ UNCHANGED faults
     \/ Fault /\ UNCHANGED w                       \* its answer is lost
  /\ bad' = IF stopped THEN bad \cup {"claim while stopped"} ELSE bad
  /\ UNCHANGED <<version, stopped, state, op, stops, ledger, starts>>

\* Worker::process, once check_state has read the state. It does not look whether the instance is
\* stopped. `select!` is biased: it and the handler are polled before the lease.
Start(x) ==
  LET t == w[x].t IN
  /\ w[x].pc = "start"
  /\ IF w[x].a > MaxAttempts
     THEN /\ w' = [w EXCEPT ![x].pc = "load", ![x].kind = "final"]
          /\ UNCHANGED <<starts, bad>>
     ELSE /\ w' = [w EXCEPT ![x].pc = "run"]
          /\ starts' = [starts EXCEPT ![t] = @ + 1]
          /\ bad' = IF stopped THEN bad \cup {"start while stopped"} ELSE bad
  /\ UNCHANGED <<version, stopped, state, task, op, faults, stops, ledger>>

\* Worker::process, Worker::perform. Out of attempts: the event of Program::failed is final.
Handler(x) ==
  /\ w[x].pc = "run"
  /\ \/ w' = [w EXCEPT ![x].pc = "load", ![x].kind = "final"]           \* Ok
     \/ w' = [w EXCEPT ![x].pc = IF w[x].a < MaxAttempts THEN "retry" ELSE "load",
                       ![x].kind = "final"]                              \* Err
     \/ /\ MidEvents /\ w[x].kind = "none"                         \* dispatch
        /\ w' = [w EXCEPT ![x].pc = "load", ![x].kind = "mid"]
  /\ UNCHANGED <<version, stopped, state, task, op, faults, stops, ledger, starts, bad>>

\* Worker::process after an error, reschedule.sql with AttemptUse::Counts. Not tried again.
Retry(x) ==
  /\ w[x].pc = "retry"
  /\ \/ /\ task' = IF Holds(w[x].t, w[x].a)
                   THEN [task EXCEPT ![w[x].t].st = "queued", ![w[x].t].expired = FALSE]
                   ELSE task
        /\ UNCHANGED faults
     \/ Fault /\ UNCHANGED task
  /\ w' = [w EXCEPT ![x] = Idle]
  /\ UNCHANGED <<version, stopped, state, op, stops, ledger, starts, bad>>

\* Engine::apply, Worker::store: a stopped instance refuses, and the result is dropped.
Load(x) ==
  /\ w[x].pc = "load"
  /\ IF stopped /\ ~("stopcheck" \in Break)
     THEN w' = [w EXCEPT ![x] = Idle]
     ELSE w' = [w EXCEPT ![x].pc = "commit", ![x].base = version, ![x].snap = state]
  /\ UNCHANGED <<version, stopped, state, task, op, faults, stops, ledger, starts, bad>>

VersionOk(base) == base = version \/ "version" \in Break
\* Engine::apply, `write` in postgres.rs: version, then lease, then new tasks, all or nothing.
Commit(x) ==
  LET t == w[x].t  a == w[x].a
      e == IF w[x].kind = "mid" THEN Mid(t, a) ELSE Final(t)
      after == IF w[x].kind = "mid" THEN [w[x] EXCEPT !.pc = "run", !.kind = "sent",
                                                      !.err = FALSE]
                                    ELSE Idle
      next == t + 10
  IN
  /\ w[x].pc = "commit"
  /\ \/ /\ ~VersionOk(w[x].base)                                   \* Conflict
        /\ w' = [w EXCEPT ![x].pc = "load"]
        /\ UNCHANGED <<version, state, task, faults, ledger, bad, stopped>>
     \/ /\ VersionOk(w[x].base) /\ ~LeaseOk(t, a)                  \* Ignored
        /\ w' = [w EXCEPT ![x] = Idle]
        /\ UNCHANGED <<version, state, task, faults, ledger, bad, stopped>>
     \/ /\ VersionOk(w[x].base) /\ LeaseOk(t, a)                   \* Applied
        /\ version' = version + 1
        /\ state' = Add(w[x].snap, e)
        /\ ledger' = Add(ledger, e)
        /\ bad' = IF Holds(t, a) THEN bad ELSE bad \cup {"commit without the lease"}
        /\ task' = IF w[x].kind = "mid" THEN task ELSE
             [u \in Tasks |-> IF u = t /\ ~("remove" \in Break)
                              THEN [task[u] EXCEPT !.st = "gone", !.expired = FALSE]
                              ELSE IF u = next /\ task[u].st = "none"
                                      /\ ~("queue" \in Break) THEN Queued
                              ELSE task[u]]
        /\ stopped' = FALSE       \* update_instance.sql ends a stop
        /\ \/ w' = [w EXCEPT ![x] = after] /\ UNCHANGED faults
           \/ /\ Fault                             \* stored, but the answer is lost
              /\ w' = [w EXCEPT ![x].pc = "load", ![x].err = TRUE]
     \/ /\ Fault                                                   \* not stored
        /\ w' = [w EXCEPT ![x].pc = "load", ![x].err = TRUE]
        /\ UNCHANGED <<version, state, task, ledger, bad, stopped>>
  /\ UNCHANGED <<op, stops, starts>>

\* Worker::store: store_timeout. The task stays leased until the lease ends.
GiveUp(x) ==
  /\ w[x].err /\ w[x].pc \in {"load", "commit"}
  /\ w' = [w EXCEPT ![x] = Idle]
  /\ UNCHANGED <<version, stopped, state, task, op, faults, stops, ledger, starts, bad>>

\* Worker::hold, Worker::process: `hold` returns once the lease is lost or may be. It drops
\* the read of the state before the start, the handler, and the events of it that are being stored,
\* but not `finish`.
InHandler(x) == w[x].pc \in {"start", "run"} \/ (w[x].pc \in {"load", "commit"} /\ w[x].kind = "mid")
Drop(x) ==
  /\ InHandler(x)
  /\ ~Holds(w[x].t, w[x].a) \/ task[w[x].t].expired
  /\ w' = [w EXCEPT ![x] = Idle]
  /\ UNCHANGED <<version, stopped, state, task, op, faults, stops, ledger, starts, bad>>

\* Worker::hold, AttemptUse::Continues. It can bring back a lease that ended.
Renew(x) ==
  /\ w[x].pc # "idle" /\ Holds(w[x].t, w[x].a) /\ task[w[x].t].expired
  /\ task' = [task EXCEPT ![w[x].t].expired = FALSE]
  /\ UNCHANGED <<version, stopped, state, w, op, faults, stops, ledger, starts, bad>>

Alive(t) == \E x \in Workers : w[x].pc # "idle" /\ w[x].t = t /\ Holds(t, w[x].a)
\* A lease ends by itself without a holder; with one, only as a fault.
Expire(t) ==
  /\ task[t].st = "leased" /\ ~task[t].expired
  /\ IF Alive(t) THEN Fault ELSE UNCHANGED faults
  /\ task' = [task EXCEPT ![t].expired = TRUE]
  /\ UNCHANGED <<version, stopped, state, w, op, stops, ledger, starts, bad>>

Crash(x) ==
  /\ w[x].pc # "idle" /\ Fault
  /\ w' = [w EXCEPT ![x] = Idle]
  /\ UNCHANGED <<version, stopped, state, task, op, stops, ledger, starts, bad>>

----------------------------------------------------------------------------
\* Engine::stop, Postgres::stop, lock_instance.sql, stop_instance.sql, hold_tasks.sql. Also of an
\* instance that is stopped already, which changes only the version.
Stop ==
  /\ version > 0 /\ stops < MaxStops
  /\ stopped' = TRUE /\ stops' = stops + 1
  /\ version' = IF "stopversion" \in Break THEN version ELSE version + 1
  /\ task' = [t \in Tasks |->
       IF task[t].st \in {"queued", "leased"}
       THEN [task[t] EXCEPT !.held = TRUE, !.expired = FALSE,
                            !.st = IF "stoplease" \in Break THEN @ ELSE "queued"]
       ELSE task[t]]
  /\ UNCHANGED <<state, w, op, faults, ledger, starts, bad>>

\* Engine::send_once, Engine::resume. The caller tries again after every error.
CallerLoad(c) ==
  /\ op[c].pc = "load"
  /\ IF c = Resumer THEN stopped ELSE ~stopped \/ "stopcheck" \in Break
  /\ op' = [op EXCEPT ![c] = [pc |-> "commit", base |-> version, snap |-> state]]
  /\ UNCHANGED <<version, stopped, state, task, w, faults, stops, ledger, starts, bad>>

CallerCommit(c) ==
  LET e == IF c = Resumer THEN Resumed ELSE Send(c)
      done == IF c = Resumer THEN Ready ELSE [Ready EXCEPT !.pc = "done"]
      known == c # Resumer /\ ledger[e] > 0 /\ ~("eventid" \in Break)
  IN
  /\ op[c].pc = "commit"
  /\ \/ /\ known /\ op' = [op EXCEPT ![c] = done]
        /\ UNCHANGED <<version, stopped, state, task, ledger, faults>>
     \/ /\ ~known /\ ~VersionOk(op[c].base)
        /\ op' = [op EXCEPT ![c] = Ready]
        /\ UNCHANGED <<version, stopped, state, task, ledger, faults>>
     \/ /\ ~known /\ VersionOk(op[c].base)
        /\ version' = version + 1 /\ stopped' = FALSE
        /\ state' = Add(op[c].snap, e) /\ ledger' = Add(ledger, e)
        /\ task' = [t \in Tasks |->
             IF c = Resumer THEN [task[t] EXCEPT !.held = "release" \in Break /\ @]
             ELSE IF t = c THEN Queued ELSE task[t]]
        /\ \/ op' = [op EXCEPT ![c] = done] /\ UNCHANGED faults
           \/ Fault /\ op' = [op EXCEPT ![c] = Ready]
  /\ UNCHANGED <<w, stops, starts, bad>>

----------------------------------------------------------------------------
Step(x) == Start(x) \/ Handler(x) \/ Retry(x) \/ Load(x) \/ Commit(x)
ClaimAny(x) == \E t \in Tasks : Claim(x, t)
Next == \/ \E x \in Workers : Step(x) \/ ClaimAny(x) \/ GiveUp(x) \/ Drop(x)
                              \/ Renew(x) \/ Crash(x)
        \/ \E t \in Tasks : Expire(t)
        \/ Stop
        \/ \E c \in Callers : CallerLoad(c) \/ CallerCommit(c)
        \/ UNCHANGED vars

\* Assumptions of the liveness property only: a worker that can take a step takes
\* one at some point, a lease without a holder ends, callers try again, and whoever
\* stops the instance resumes it. Faults and stops are finite by their maximum.
Fairness == /\ \A x \in Workers : WF_vars(Step(x)) /\ WF_vars(ClaimAny(x))
            /\ \A t \in Tasks : WF_vars(~Alive(t) /\ Expire(t))
            /\ \A c \in Callers : WF_vars(CallerLoad(c)) /\ WF_vars(CallerCommit(c))
Spec == Init /\ [][Next]_vars /\ Fairness

----------------------------------------------------------------------------
\* Properties
ResultOnce   == \A t \in Tasks : ledger[Final(t)] <= 1 /\ ledger[Send(t)] <= 1
NoEventLost  == state = ledger
NoCommandLost ==
  \A t \in Tasks :
    /\ task[t].st = "gone" => ledger[Final(t)] = 1
    /\ t \in Sent /\ ledger[Send(t)] > 0 => task[t].st # "none"
    /\ t \in Chained /\ ledger[Final(t - 10)] > 0 => task[t].st # "none"
Fenced       == "commit without the lease" \notin bad
NoClaimWhileStopped == /\ "claim while stopped" \notin bad
                       /\ stopped => \A t \in Tasks : task[t].st # "leased"
StoppedIsFrozen == [][stopped /\ stopped' => state' = state]_vars
OnlyResumeEndsStop == [][stopped /\ ~stopped' => ledger'[Resumed] > ledger[Resumed]]_vars
AttemptLimit == \A t \in Tasks : starts[t] <= MaxAttempts
AllDone      == <>[](\A t \in Tasks : task[t].st = "gone")

\* Stronger than what holds: each has a counterexample. See ../README.md.
MidOnce      == \A t \in Tasks, a \in 1..MaxAttempts : ledger[Mid(t, a)] <= 1
NoStartWhileStopped == "start while stopped" \notin bad

\* Smaller state space for the safety checks (`VIEW View`). Two states with the same
\* view allow the same steps, to states with the same view again, because:
\* - versions only grow, and are only compared for equality. So of `base` it counts only
\*   whether it is still current, and a snapshot that is not can never be committed.
\*   The breaks "version" and "stopversion" change that, so they must run without a view.
\* - `state = ledger` is checked in every state, so one of them is enough. No step reads
\*   how often a mid or resume event was applied. (MidOnce does: no view for it.)
\* - attempts only grow, so a worker that lost its lease never holds it again, and once
\*   it stores a final result, its attempt number is not read again.
\* - no step reads the attempts or marks of a task that is gone, except through Holds.
ViewSnap(r) == IF r.pc # "commit" THEN <<FALSE, FALSE>>
               ELSE <<r.base = version, r.base = version => r.snap = state>>
ViewWorker(r) ==
  <<r.pc, r.t, r.kind, r.err, ViewSnap(r),
    IF r.kind = "final" /\ r.pc \in {"load", "commit"} /\ ~Holds(r.t, r.a) THEN 0 ELSE r.a>>
View == <<version > 0, stopped, state = ledger,
          [t \in Tasks |-> <<ledger[Final(t)], ledger[Send(t)], starts[t],
             IF task[t].st = "gone" THEN [NoTask EXCEPT !.st = "gone"] ELSE task[t]>>],
          [x \in Workers |-> ViewWorker(w[x])],
          [c \in Callers |-> <<op[c].pc, ViewSnap(op[c])>>],
          faults, stops, bad>>

Symmetry == Permutations(Workers)
=============================================================================
