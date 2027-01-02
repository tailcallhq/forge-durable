------------------------------ MODULE options ------------------------------
(* Workers with different options on one program, as while a deploy changes them: `lease` and
   `max_attempts`. One command, with a clock: times are countdowns in ticks, so the length of a run
   and the number of renewals, errors and crashes are not bounded, only the attempt number (Cap).
   lease.tla has when hold sends its renewals. Here it can send one at any time, which allows more.
   Comments name the code that a step follows: Worker::* in crates/durable/src/worker.rs, *.sql in
   crates/durable-postgres. Left out, and the commit: see ../README.md. *)
EXTENDS Integers, Sequences

CONSTANTS Lease,  \* WorkerOptions::lease of each worker
          Max,    \* WorkerOptions::max_attempts of each worker
          D,      \* longest time until the statement of a claim or renewal runs, and until the answer
          Delay,  \* WorkerOptions::unreadable_delay
          Late,   \* how long after it was sent a renewal can reach the database without its caller; 0: never
          Cap,    \* the highest attempt number that is explored
          Mode    \* "code", or broken on purpose: "fromanswer" (the lease counts from the answer),
                  \* "again" (the call that gives an attempt back is repeated); or "longer", a possible
                  \* change: a renewal never moves the end of a lease to an earlier time
Workers == DOMAIN Lease

VARIABLES st, att, due,   \* the row: queued, leased or gone; attempts; ticks until due_at
          w,              \* the workers
          late,           \* a renewal on its way whose caller gave up, or whose answer is lost
          rep,            \* ghost: the newest attempt reported an error, and its retry was queued
          starts, ends,   \* ghosts: starts of the handler, last events stored
          wrong           \* ghost: Interrupted, although the last attempt reported back
vars == <<st, att, due, w, late, rep, starts, ends, wrong>>
row == <<st, att, due>>
ghosts == <<rep, starts, ends, wrong>>

Idle == [pc |-> "idle", a |-> 0, loc |-> 0, age |-> 0, ren |-> FALSE]
None == [a |-> 0, lease |-> 0, ttl |-> 0]
Init == /\ st = "queued" /\ att = 0 /\ due = 0 /\ w = [x \in Workers |-> Idle] /\ late = None
        /\ rep = FALSE /\ starts = 0 /\ ends = 0 /\ wrong = FALSE

Down(n) == IF n > 0 THEN n - 1 ELSE 0
Holding(x) == w[x].pc \in {"read", "run"}   \* hold is polled, and its end drops the rest
Storing(x) == w[x].pc \in {"ok", "failed", "interrupted"}
Go(x, pc) == w' = [w EXCEPT ![x] = [Idle EXCEPT !.pc = pc, !.a = IF pc = "idle" THEN 0 ELSE w[x].a]]
Passes(a) == st = "leased" /\ att = a       \* lock_task.sql, remove_task.sql, reschedule.sql

\* What a worker does at once, before time goes on or another worker claims (as in lease.tla)
Urgent == \E x \in Workers : \/ Holding(x) /\ w[x].loc = 0
                             \/ w[x].pc = "claimed" /\ w[x].age >= 2 * D

\* Worker::start, claim.sql: it was sent k ticks ago
Claim(x) == /\ w[x].pc = "idle" /\ st # "gone" /\ due = 0 /\ att < Cap /\ ~Urgent
            /\ st' = "leased" /\ att' = att + 1 /\ due' = Lease[x]
            /\ \E k \in 0..D : w' = [w EXCEPT ![x] = [Idle EXCEPT !.pc = "claimed", !.a = att + 1, !.age = k]]
            /\ rep' = (rep /\ att + 1 > Max[x])
            /\ UNCHANGED <<late, starts, ends, wrong>>
\* Worker::start: gives the attempt back if the lease is over by its own clock
Claimed(x) == /\ w[x].pc = "claimed"
              /\ IF w[x].age >= Lease[x] THEN Go(x, "back")
                 ELSE w' = [w EXCEPT ![x] = [Idle EXCEPT !.pc = "read", !.a = w[x].a,
                              !.loc = IF Mode = "fromanswer" THEN Lease[x] ELSE Lease[x] - w[x].age]]
              /\ UNCHANGED <<row, late, ghosts>>

\* Worker::process after check_state: starts the handler, or reports the command as interrupted
Read(x) == /\ w[x].pc = "read" /\ w[x].loc > 0
           /\ IF w[x].a > Max[x] THEN Go(x, "interrupted") /\ UNCHANGED starts
              ELSE w' = [w EXCEPT ![x].pc = "run"] /\ starts' = starts + 1
           /\ UNCHANGED <<row, late, rep, ends, wrong>>
\* or it cannot read the state: an older release, or an outage for store_timeout. Drops hold first.
Unreadable(x) == w[x].pc = "read" /\ Go(x, "unread") /\ UNCHANGED <<row, late, ghosts>>
\* reschedule.sql with AttemptUse::Unused, one call: Worker::process, and Worker::give_back without a delay
Unused(x) == /\ w[x].pc \in {"unread", "back"}
             /\ IF Passes(w[x].a)
                THEN st' = "queued" /\ att' = att - 1 /\ due' = (IF w[x].pc = "back" THEN 0 ELSE Delay)
                ELSE UNCHANGED row
             /\ Go(x, "idle") \/ (Mode = "again" /\ UNCHANGED w)
             /\ UNCHANGED <<late, ghosts>>

Extended(l) == IF Mode = "longer" /\ due > l THEN due ELSE l
\* Worker::hold, reschedule.sql with AttemptUse::Continues: it was sent k ticks ago, after the last one that counts
Renew(x) == /\ Holding(x) /\ ~w[x].ren /\ w[x].loc > 0
            /\ IF Passes(w[x].a)
               THEN /\ due' = Extended(Lease[x])
                    /\ \E k \in 0..D : /\ Lease[x] - k >= w[x].loc
                                       /\ w' = [w EXCEPT ![x].ren = TRUE, ![x].age = k]
               ELSE Go(x, "idle") /\ UNCHANGED due
            /\ UNCHANGED <<st, att, late, ghosts>>
Renewed(x) == /\ Holding(x) /\ w[x].ren
              /\ w' = [w EXCEPT ![x].ren = FALSE, ![x].age = 0,
                                ![x].loc = IF Mode = "fromanswer" THEN Lease[x] ELSE Lease[x] - w[x].age]
              /\ UNCHANGED <<row, late, ghosts>>
\* Worker::finish: renews while it stores, whether or not hold has ended
RenewStoring(x) == /\ Storing(x) /\ Passes(w[x].a) /\ due' = Extended(Lease[x])
                   /\ UNCHANGED <<st, att, w, late, ghosts>>
\* A renewal that failed for its caller, or was dropped with hold, but reaches the database
SendLate(x) == /\ Late > 0 /\ late = None /\ (Holding(x) \/ Storing(x))
               /\ late' = [a |-> w[x].a, lease |-> Lease[x], ttl |-> Late]
               /\ UNCHANGED <<row, w, ghosts>>
Arrives == /\ late # None /\ late' = None
           /\ due' = (IF Passes(late.a) THEN Extended(late.lease) ELSE due)
           /\ UNCHANGED <<st, att, w, ghosts>>

\* The handler ends: Ok, or an error, with a retry if this worker allows another attempt
Return(x) == /\ w[x].pc = "run"
             /\ \/ Go(x, "ok")
                \/ Go(x, IF w[x].a < Max[x] THEN "retry" ELSE "failed")
             /\ UNCHANGED <<row, late, ghosts>>
\* reschedule.sql with AttemptUse::Counts; the backoff is one tick
Retry(x) == /\ w[x].pc = "retry" /\ Go(x, "idle")
            /\ IF Passes(w[x].a) THEN st' = "queued" /\ due' = 1 /\ rep' = TRUE
               ELSE UNCHANGED <<st, due, rep>>
            /\ UNCHANGED <<att, late, starts, ends, wrong>>
\* Worker::finish, remove_task.sql
Finish(x) == /\ Storing(x) /\ Go(x, "idle")
             /\ IF Passes(w[x].a)
                THEN /\ st' = "gone" /\ due' = 0 /\ ends' = ends + 1
                     /\ wrong' = (wrong \/ (w[x].pc = "interrupted" /\ rep))
                ELSE UNCHANGED <<st, due, ends, wrong>>
             /\ UNCHANGED <<att, late, rep, starts>>
\* A crash, a call that failed for good, or hold that returns and drops the handler
Quit(x) == w[x].pc # "idle" /\ Go(x, "idle") /\ UNCHANGED <<row, late, ghosts>>

Tick == /\ ~Urgent /\ st # "gone"
        /\ due' = Down(due)
        /\ w' = [x \in Workers |-> [w[x] EXCEPT !.loc = Down(w[x].loc),
                   !.age = IF w[x].pc = "claimed" \/ w[x].ren THEN w[x].age + 1 ELSE 0]]
        /\ late' = (IF late.ttl <= 1 THEN None ELSE [late EXCEPT !.ttl = late.ttl - 1])
        /\ UNCHANGED <<st, att, ghosts>>

Next == \/ \E x \in Workers : \/ Claim(x) \/ Claimed(x) \/ Read(x) \/ Unreadable(x) \/ Unused(x)
                              \/ Renew(x) \/ Renewed(x) \/ RenewStoring(x) \/ SendLate(x)
                              \/ Return(x) \/ Retry(x) \/ Finish(x) \/ Quit(x)
        \/ Arrives \/ Tick
Spec == Init /\ [][Next]_vars

\* While a handler runs, no one else has claimed its task, or ended the command.
NoOverlap == \A x \in Workers : w[x].pc = "run" => Passes(w[x].a)
\* The worker never thinks that it has the lease for longer than the database does.
LocalIsSafe == \A x \in Workers : Holding(x) /\ Passes(w[x].a) => w[x].loc <= due
\* No more starts than the greatest maximum allows, and at most one end.
StartLimit == \E x \in Workers : starts <= Max[x]
EndOnce == ends <= 1
\* Failure::Interrupted: the last attempt never reported back.
ReasonIsTrue == ~wrong

\* For the configs
LongShort == <<6, 3>>
Same      == <<4, 4>>
LowHigh   == <<1, 2>>
HighLow   == <<2, 1>>
Two       == <<2, 2>>
One       == <<1, 1>>
=============================================================================
