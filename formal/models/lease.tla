------------------------------ MODULE lease ------------------------------
(* The lease of one running command with a clock: Worker::start, process and hold against the
   due_at in the database. Can another worker start the command while the handler still runs?
   Times are countdowns in ticks, so the length of a run and the number of renewals, errors and stops
   are not bounded. A step takes no time; calls take up to D ticks.
   Left out, and the commit: see ../README.md. *)
EXTENDS Integers

CONSTANTS L,     \* lease
          R,     \* lease_renewals
          D,     \* longest call of claim or reschedule, until its answer or error
          Stops, \* whether stops of other instances on this engine wake hold early
          Mode   \* "code", or broken on purpose: "nodeadline" and "notimeout" (hold does not
                 \* notice the end of the lease while it sleeps or renews), "fromanswer",
                 \* "fullpart" (hold always sleeps the same time, also if less is left), "spread"
                 \* (hold sends R renewals, and spreads those still due over the time that is left),
                 \* "shorten" (a renewal can move the end of a lease to an earlier time)

VARIABLES pc,    \* claiming, sleep, renew (in hold, while the handler runs), or dropped
          db,    \* ticks until due_at of the lease in the database
          loc,   \* ticks until leased_at + lease, by which the worker goes: lease_end below
          nap,   \* ticks left of the sleep in hold
          due,   \* R minus the renewals sent of this lease, but not below 0, without those after a stop
          rest,  \* ticks until lease_end when this sleep began
          age,   \* ticks since the call was sent
          ran,   \* what the statement of this call did: "no" (not yet), "yes", "refused"
          late,  \* a renewal whose caller gave up may still reach the database
          taken, \* another worker has claimed the task
          over   \* ticks that the handler has run since lease_end
vars == <<pc, db, loc, nap, due, rest, age, ran, late, taken, over>>

Part == L \div (R + 1)
FullPart == Mode \in {"nodeadline", "fullpart"} \* hold as it was at first
\* Enough for one more try: half of it is a tenth of a part or more, and at least one tick here
Worth(left) == left >= 2 /\ 5 * left >= Part
Tried(n) == n < R \* hold: tried
\* Whether the sleep ends with a renewal, or only with the lease
Sends(left, n) == IF FullPart THEN TRUE ELSE IF Mode = "spread" THEN n > 0 ELSE ~Tried(n) \/ Worth(left)
Nap(left, n) == IF FullPart THEN Part
                ELSE IF Mode = "spread" THEN left \div (n + 1)
                ELSE IF left > Part THEN Part
                ELSE IF Sends(left, n) THEN left \div 2 ELSE left
Down(n) == IF n > 0 THEN n - 1 ELSE 0
Running == pc \in {"sleep", "renew"}

Init == /\ pc = "claiming" /\ db = 0 /\ loc = L /\ nap = 0 /\ due = R /\ rest = 0 /\ age = 0
        /\ ran = "no" /\ late = FALSE /\ taken = FALSE /\ over = 0

\* The top of the loop in hold, with `left` ticks of the lease and n renewals due
Loop(left, n) == /\ IF Mode # "nodeadline" /\ left = 0
                    THEN pc' = "dropped" /\ nap' = 0 /\ rest' = 0
                    ELSE pc' = "sleep" /\ nap' = Nap(left, n) /\ rest' = left
                 /\ due' = n /\ age' = 0 /\ ran' = "no"

\* claim.sql
ClaimRuns == /\ pc = "claiming" /\ ran = "no" /\ ran' = "yes" /\ db' = L
             /\ UNCHANGED <<pc, loc, nap, due, rest, age, late, taken, over>>
\* Worker::start gets the tasks. If the lease is over already, it gives the attempts back (attempts.tla)
\* and process never runs: also `dropped` here. Else process polls hold first, which begins with a sleep. Then
\* it reads the state (check_state) and polls the handler. Here the handler runs at once, as after a quick
\* read: a slow one only starts it later.
ClaimAnswer == /\ pc = "claiming" /\ ran = "yes"
               /\ Loop(loc, R)
               /\ UNCHANGED <<db, loc, late, taken, over>>

\* hold: the sleep is over, or stops.changed() after a stop of any instance
Wake == /\ pc = "sleep"
        /\ \/ nap = 0 /\ Sends(rest, due) /\ due' = Down(due)
           \/ Stops /\ UNCHANGED due
        /\ pc' = "renew" /\ nap' = 0 /\ rest' = 0 /\ age' = 0 /\ ran' = "no"
        /\ UNCHANGED <<db, loc, late, taken, over>>
\* reschedule.sql with AttemptUse::Continues
RenewalRuns == /\ pc = "renew" /\ ran = "no"
               /\ IF taken THEN ran' = "refused" /\ UNCHANGED db ELSE ran' = "yes" /\ db' = L
               /\ UNCHANGED <<pc, loc, nap, due, rest, age, late, taken, over>>
\* hold: Ok((renewed_at, Ok(true))). timeout looks at the call first, so also at lease_end.
Renewed == /\ pc = "renew" /\ ran = "yes"
           /\ loc' = (IF Mode = "fromanswer" THEN L ELSE L - age) /\ Loop(loc', R)
           /\ over' = 0 /\ UNCHANGED <<db, late, taken>>
Drop == /\ pc' = "dropped" /\ nap' = 0 /\ rest' = 0 /\ age' = 0 /\ ran' = "no" /\ over' = 0
        /\ late' = (late \/ (pc = "renew" /\ ran = "no"))
        /\ UNCHANGED <<db, loc, due, taken>>
Refused == pc = "renew" /\ ran = "refused" /\ Drop      \* hold: Ok((_, Ok(false)))
\* hold: an error, also after the statement ran. Sleeps again if lease_end is not reached.
Failed == /\ pc = "renew"
          /\ IF loc = 0 THEN Drop
             ELSE /\ Loop(loc, due)
                  /\ late' = (late \/ ran = "no")
                  /\ UNCHANGED <<db, loc, taken, over>>
\* hold: the timeout, during the renewal or the sleep before it
TimedOut == pc = "renew" /\ loc = 0 /\ Mode # "notimeout" /\ Drop
Deadline == pc = "sleep" /\ loc = 0 /\ Mode # "nodeadline" /\ Drop

LateRuns == /\ late /\ late' = FALSE /\ db' = (IF taken THEN db ELSE L)
            /\ UNCHANGED <<pc, loc, nap, due, rest, age, ran, taken, over>>

\* reschedule.sql for a late renewal of an earlier holder, which gave back the same attempt number
\* (attempts.tla) and whose lease is half as long. All other renewals set db to L, which is never less.
Short == L \div 2
OldRenewal == /\ ~taken /\ (pc = "claiming" => ran = "yes")
              /\ db' = (IF Mode # "shorten" /\ db > Short THEN db ELSE Short)
              /\ UNCHANGED <<pc, loc, nap, due, rest, age, ran, late, taken, over>>

\* What the worker does at once, before time goes on
Urgent == \/ pc = "sleep" /\ (nap = 0 \/ (Mode # "nodeadline" /\ loc = 0))
          \/ pc = "renew" /\ loc = 0 /\ Mode # "notimeout"
          \/ pc \in {"claiming", "renew"} /\ age = D
\* claim.sql of another worker, which then starts the command, or reports it as interrupted
TakeOver == /\ ~taken /\ db = 0 /\ ~Urgent /\ (pc = "claiming" => ran = "yes") /\ taken' = TRUE
            /\ UNCHANGED <<pc, db, loc, nap, due, rest, age, ran, late, over>>
Tick == /\ ~Urgent /\ pc # "dropped"
        /\ db' = Down(db) /\ loc' = Down(loc) /\ nap' = Down(nap)
        /\ age' = (IF pc = "sleep" THEN 0 ELSE age + 1)
        /\ over' = (IF Running /\ loc = 0 THEN (IF over > L THEN over ELSE over + 1) ELSE 0)
        /\ UNCHANGED <<pc, due, rest, ran, late, taken>>

Next == \/ ClaimRuns \/ ClaimAnswer \/ Wake \/ RenewalRuns \/ Renewed \/ Refused \/ Failed
        \/ TimedOut \/ Deadline \/ LateRuns \/ OldRenewal \/ TakeOver \/ Tick
Spec == Init /\ [][Next]_vars

\* The worker never thinks that it has the lease for longer than the database does.
LocalIsSafe == Running /\ ~taken => loc <= db
\* The handler does not go on after lease_end.
NoOverrun == over = 0
\* No one else claims the task while its handler runs.
NoOverlap == ~(Running /\ taken)
\* A lease ends in a sleep only if hold has tried, and too little was left for another try. So
\* an outage that ends well before the lease does not cost the command.
RenewsInTime == pc = "sleep" /\ loc = 0 => Tried(due) /\ ~Worth(rest)
\* Must fail, to show that a lease does end while hold sleeps.
NeverEndsAsleep == ~(pc = "sleep" /\ loc = 0)
=============================================================================
