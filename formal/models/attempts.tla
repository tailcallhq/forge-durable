------------------------------ MODULE attempts ------------------------------
(* Can an attempt number that AttemptUse::Unused gave back let a late    *)
(* call of an earlier holder change the task of the present one?             *)
(* Comments name the code that a step follows: Worker::* in                  *)
(* crates/durable/src/worker.rs, *.sql in crates/durable-postgres/sql.       *)
(* ../README.md names the commit.                                            *)
(* ONE task. Versions of the instance are left out: a commit is refused only *)
(* for its lease, so the model allows more than the code. A lease is valid   *)
(* or ended, without time. Faults are not counted: only attempts are, by Cap.*)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Old,         \* workers of a release that cannot read the command or the state
          New,         \* workers that can
          MaxAttempts, \* of the command
          Cap,         \* the highest attempt number that is explored
          MaxLate,     \* statements on their way at once whose caller is gone
          Faults,      \* FALSE: no crash, error, late statement or ended lease
          MaxStops,    \* 0: never stopped; otherwise any number of stops
          Break        \* changes made on purpose, normally {}
Workers == Old \cup New

VARIABLES st, attempts, expired, held,  \* the row in durable.tasks
          w,                            \* the workers
          late,                         \* sent, given up by the caller, not run yet
          starts, results, bad,         \* ghosts
          passed                        \* ghost: slow claims that another worker took over before they were given back
vars == <<st, attempts, expired, held, w, late, starts, results, bad, passed>>
row  == <<st, attempts, expired, held>>

\* cur is a ghost: whether no one has claimed the task since this holder did.
Idle == [pc |-> "idle", a |-> 0, cur |-> FALSE]
Init == /\ st = "queued" /\ attempts = 0 /\ expired = FALSE /\ held = FALSE
        /\ w = [x \in Workers |-> Idle] /\ late = {}
        /\ starts = 0 /\ results = 0 /\ bad = {} /\ passed = 0

\* lock_task.sql, remove_task.sql, reschedule.sql
Passes(a) == /\ st = "leased" \/ "leased" \in Break
             /\ st # "gone" /\ attempts = a
Mark(k, a, cur) == bad' = IF Passes(a) /\ ~cur THEN bad \cup {k} ELSE bad

\* What a statement of the holder of attempt `a` does when the database runs it.
Run(k, a, cur) ==
  /\ Mark(k, a, cur)
  /\ IF ~Passes(a) THEN UNCHANGED <<row, results>>
     ELSE CASE k = "unused" ->                       \* Worker::process, reschedule.sql
                 /\ st' = "queued" /\ attempts' = attempts - 1 /\ expired' = FALSE
                 /\ UNCHANGED <<held, results>>
            [] k = "counts" ->                       \* Worker::process, reschedule.sql
                 /\ st' = "queued" /\ expired' = FALSE
                 /\ UNCHANGED <<attempts, held, results>>
            [] k = "renew" ->                        \* Worker::hold, reschedule.sql
                 /\ st' = "leased" /\ expired' = FALSE
                 /\ UNCHANGED <<attempts, held, results>>
            [] k = "mid" -> UNCHANGED <<row, results>>      \* Worker::perform, lock_task.sql
            [] k = "final" ->                        \* Worker::finish, remove_task.sql
                 /\ st' = "gone" /\ expired' = FALSE /\ results' = results + 1
                 /\ UNCHANGED <<attempts, held>>

\* The caller gave up (timeout, cancelled, crash), but the statement still arrives.
Send(k, x) == /\ Faults /\ Cardinality(late) < MaxLate
              /\ late' = late \cup {[k |-> k, a |-> w[x].a, cur |-> w[x].cur]}
              /\ UNCHANGED <<row, results, bad>>
Arrive(r) ==
  /\ r \in late /\ Run(r.k, r.a, r.cur)
  \* Renewals and results are sent again and again, so there may be more of the same.
  /\ late' = late \ {r} \/ (r.k \in {"renew", "mid", "final"} /\ late' = late)
  /\ UNCHANGED <<w, starts, passed>>

----------------------------------------------------------------------------
\* claim.sql. Every other holder is an earlier one from now on. A slow claim is answered when the lease is
\* over by the worker's clock, and then it may be over in the database too. That needs no fault.
\* A worker claims nothing until its attempts of a slow claim are given back (Worker::run). The break `nowait`
\* lets it: another task of the same claim, which is not in the model, was given back first and woke it.
\* The call for this task is then still on its way, and comes too late.
Claim(x) ==
  /\ w[x].pc = "idle" \/ ("nowait" \in Break /\ w[x].pc = "slow")
  /\ ~held /\ attempts < Cap
  /\ st = "queued" \/ (st = "leased" /\ expired)
  /\ st' = "leased" /\ attempts' = attempts + 1
  /\ late' = {[r EXCEPT !.cur = FALSE] : r \in late}
  /\ \E pc \in {"start", "slow"} \cup (IF Faults THEN {"idle"} ELSE {}) :  \* idle: the answer is lost
       /\ expired' \in (IF pc = "slow" THEN BOOLEAN ELSE {FALSE})
       /\ w' = [y \in Workers |->
              IF y = x /\ pc # "idle"
              THEN [pc |-> pc, a |-> attempts + 1, cur |-> TRUE]
              ELSE [w[y] EXCEPT !.cur = FALSE]]
  \* Only counted where it is needed, as it makes more states.
  /\ passed' = IF ~Faults /\ \E y \in Workers \ {x} : w[y].pc = "slow" /\ w[y].cur THEN passed + 1 ELSE passed
  /\ UNCHANGED <<held, starts, results, bad>>

Become(x, pc) == w' = [w EXCEPT ![x] = IF pc = "idle" THEN Idle ELSE [@ EXCEPT !.pc = pc]]

\* Worker::process: it cannot read the command or the state (check_state), also because the storage
\* fails for store_timeout. The lease is renewed until then, except for a command it cannot read.
CannotRead(x) == /\ w[x].pc = "start" /\ (x \in Old \/ Faults) /\ Become(x, "unread")
                 /\ UNCHANGED <<row, late, starts, results, bad>>
\* Then one call, not repeated after an error, and no renewal beside it. The same after a slow claim,
\* before hold has sent any renewal (Worker::give_back). The break `slowdrop` only drops the task then, as it was before.
Unread(x) ==
  /\ w[x].pc \in {"unread", "slow"} /\ UNCHANGED starts
  /\ "slowdrop" \in Break => w[x].pc = "unread"
  /\ \/ /\ Run("unused", w[x].a, w[x].cur) /\ UNCHANGED late
        /\ Become(x, "idle") \/ ("tryagain" \in Break /\ Become(x, "unread"))
     \/ Send("unused", x) /\ Become(x, "idle")

SlowDrop(x) == /\ "slowdrop" \in Break /\ w[x].pc = "slow" /\ Become(x, "idle")
               /\ UNCHANGED <<row, late, starts, results, bad>>

\* Worker::process, once check_state has read the state
Start(x) ==
  /\ w[x].pc = "start" /\ x \in New
  /\ IF w[x].a > MaxAttempts THEN Become(x, "final") /\ UNCHANGED <<starts, bad>>
     ELSE /\ Become(x, "run") /\ starts' = starts + 1
          /\ bad' = IF ~Faults /\ MaxStops = 0 /\ w[x].a # starts + passed + 1
                    THEN bad \cup {"attempt that never started was counted"} ELSE bad
  /\ UNCHANGED <<row, late, results>>

\* Worker::process: Ok, or an error with or without another attempt.
Return(x) == /\ w[x].pc = "run"
             /\ Become(x, "final") \/ (w[x].a < MaxAttempts /\ Become(x, "retry"))
             /\ UNCHANGED <<row, late, starts, results, bad>>

\* Worker::process: the renewal is dropped first; one call, not repeated.
Retry(x) == /\ w[x].pc = "retry" /\ Become(x, "idle") /\ UNCHANGED starts
            /\ (Run("counts", w[x].a, w[x].cur) /\ UNCHANGED late) \/ Send("counts", x)

\* Worker::perform, Worker::store: an event while the handler runs. Refused: the handler is dropped.
Mid(x) == /\ w[x].pc = "run" /\ UNCHANGED starts
          /\ \/ /\ Run("mid", w[x].a, w[x].cur) /\ UNCHANGED late
                /\ IF Passes(w[x].a) THEN UNCHANGED w ELSE Become(x, "idle")
             \/ Send("mid", x) /\ UNCHANGED w

\* Worker::finish, Worker::store: tried again after an error, also when it was stored.
Finish(x) == /\ w[x].pc = "final" /\ UNCHANGED starts
             /\ \/ /\ Run("final", w[x].a, w[x].cur) /\ UNCHANGED late
                   /\ Become(x, "idle") \/ (Faults /\ UNCHANGED w)
                \/ Send("final", x) /\ UNCHANGED w

\* Worker::hold. Refused: the handler or the read before it is dropped, but not a result (Worker::finish).
Renew(x) == /\ w[x].pc \in {"start", "run", "final"} /\ UNCHANGED starts
            /\ \/ /\ Run("renew", w[x].a, w[x].cur) /\ UNCHANGED late
                  /\ IF ~Passes(w[x].a) /\ w[x].pc # "final" THEN Become(x, "idle") ELSE UNCHANGED w
               \/ Send("renew", x) /\ UNCHANGED w

\* A crash, a store_timeout, a lease that is over by the holder's own clock.
Quit(x) == /\ Faults /\ w[x].pc # "idle" /\ Become(x, "idle")
           /\ UNCHANGED <<row, late, starts, results, bad>>
Expire  == /\ Faults /\ st = "leased" /\ ~expired /\ expired' = TRUE
           /\ UNCHANGED <<st, attempts, held, w, late, starts, results, bad>>
\* hold_tasks.sql, release_tasks.sql
Stop    == /\ MaxStops > 0 /\ st # "gone" /\ ~held /\ held' = TRUE
           /\ st' = "queued" /\ expired' = FALSE
           /\ UNCHANGED <<attempts, w, late, starts, results, bad>>
Resume  == /\ held /\ held' = FALSE
           /\ UNCHANGED <<st, attempts, expired, w, late, starts, results, bad>>

Step == \/ \E x \in Workers : \/ CannotRead(x) \/ Unread(x) \/ SlowDrop(x) \/ Start(x) \/ Return(x) \/ Retry(x)
                              \/ Mid(x) \/ Finish(x) \/ Renew(x) \/ Quit(x)
        \/ Expire \/ Stop \/ Resume
Next == \/ \E x \in Workers : Claim(x)
        \/ \E r \in late : Arrive(r)
        \/ Step /\ UNCHANGED passed

----------------------------------------------------------------------------
\* No statement of an earlier holder passes the check of the lease, except for a renewal.
OnlyTheHolder == bad \subseteq {"renew", "attempt that never started was counted"}
\* Without faults (config `attempts-count`), only attempts that started are counted, and slow claims that
\* another worker took over before they were given back.
OnlyStartsCount == "attempt that never started was counted" \notin bad
\* Stronger than what holds: see ../README.md.
NoLateRenewal == "renew" \notin bad
StartLimit    == starts <= MaxAttempts
ResultOnce    == results <= 1 /\ (st = "gone" <=> results = 1)
\* Why it holds: who still has a statement to send never has the number of a new lease. A renewal that
\* was dropped before the attempt was given back can have it.
Handles == {[a |-> w[x].a, cur |-> w[x].cur] : x \in {y \in Workers : w[y].pc # "idle"}}
             \cup {[a |-> r.a, cur |-> r.cur] : r \in {s \in late : s.k # "renew"}}
StaleBelow == st # "gone" => \A h \in Handles :
                ~h.cur => h.a < attempts \/ (h.a = attempts /\ st = "queued")
Symmetry == Permutations(Old) \cup Permutations(New)
=============================================================================
