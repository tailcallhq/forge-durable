------------------------------- MODULE pool -------------------------------
(* The connection pool after the network silently dropped every idle connection, while new ones
   work at once: Database::run and connect (database.rs), timeout_get of the deadpool crate, and
   hold and run (worker.rs). Do running commands keep their leases?
   Times are countdowns in ticks, so the length of a run has no limit. A query on a working
   connection, and a new connection, take no time. Left out: see ../README.md. *)
EXTENDS Integers, FiniteSets

CONSTANTS M,      \* max_connections
          L,      \* lease
          P,      \* the wait between two renewals: lease / (lease_renewals + 1)
          O, C,   \* operation_timeout and connection_timeout, with C <= O
          Poll,   \* poll_interval
          Jobs,   \* running commands
          Mode    \* "code"; "fresh", a changed pool: a connection that does not answer also
                  \* drops all the idle ones; or broken on purpose: "leak" (a caller that gives
                  \* up frees its place, although its task still connects)

VARIABLES silent, \* idle connections that the network has dropped, without closing them
          good,   \* idle connections that work
          conn,   \* the connections that a task of connect() has in its hands
          call,   \* of each caller: asleep, waiting for a place, connecting, or its lease is lost
          lease   \* of each command: ticks until leased_at + lease, by which the worker goes
vars == <<silent, good, conn, call, lease>>

Callers == Jobs \cup {"claim"}
Slots == 1..(M + 1) \* one more than M, so that a pool that opens too many can be seen
None == [st |-> "none", left |-> 0, who |-> "nobody"]
Busy == {s \in Slots : conn[s].st # "none"}
Places == IF Mode = "leak" THEN {s \in Busy : conn[s].who # "nobody"} ELSE Busy \* taken ones

\* hold: how long it sleeps with l ticks of the lease left
Wait(l) == IF l > P THEN P ELSE l \div 2
Asleep(t) == [st |-> "sleep", left |-> t]

\* The network goes silent at any moment between two renewals and two claims.
Init == /\ silent = M /\ good = 0 /\ conn = [s \in Slots |-> None]
        /\ \E w \in [Callers -> 0..P] :
              /\ w["claim"] <= Poll
              /\ call = [c \in Callers |-> Asleep(w[c])]
              /\ lease = [j \in Jobs |-> L - P + w[j]]

\* Database::run, called by hold or by Worker::start
Begin(c) == /\ call[c] = Asleep(0)
            /\ c \in Jobs => lease[c] > 0
            /\ call' = [call EXCEPT ![c] = [st |-> "queue", left |-> O]]
            /\ UNCHANGED <<silent, good, conn, lease>>

\* What timeout_get does next. The pool is a queue, so the silent connections come before those
\* that were used since. Each one is checked first, which takes up to recycle_timeout.
Next(s, who) == IF silent > 0
                THEN /\ silent' = silent - 1 /\ good' = good
                     /\ conn' = [conn EXCEPT ![s] = [st |-> "check", left |-> C, who |-> who]]
                ELSE /\ silent' = silent /\ good' = IF good > 0 THEN good - 1 ELSE 0
                     /\ conn' = [conn EXCEPT ![s] = [st |-> "ready", left |-> 0, who |-> who]]

\* connect() gets a place, and its task calls pool.get().
Connect(c) == /\ call[c].st = "queue" /\ call[c].left > 0 /\ Cardinality(Places) < M
              /\ \E s \in Slots : /\ conn[s].st = "none" /\ \A q \in Slots : q < s => conn[q].st # "none"
                                  /\ Next(s, c)
              /\ call' = [call EXCEPT ![c].st = "connect"]
              /\ UNCHANGED lease

\* No answer within recycle_timeout: timeout_get drops the connection and goes on.
Checked(s) == /\ conn[s].st = "check" /\ conn[s].left = 0
              /\ IF Mode = "fresh"
                 THEN silent' = 0 /\ good' = 0 /\ conn' = [conn EXCEPT ![s].st = "ready"]
                 ELSE Next(s, conn[s].who)
              /\ UNCHANGED <<call, lease>>

\* Runs the query, unless the caller has given up, and puts the connection back into the pool.
\* hold counts the new lease from before the call.
Ready(s) == /\ conn[s].st = "ready"
            /\ conn' = [conn EXCEPT ![s] = None] /\ good' = good + 1
            /\ LET c == conn[s].who
                   left == L - (O - call[c].left)
               IN CASE c = "nobody" -> UNCHANGED <<call, lease>>
                    [] c = "claim"  -> call' = [call EXCEPT ![c] = Asleep(Poll)] /\ UNCHANGED lease
                    [] OTHER        -> /\ call' = [call EXCEPT ![c] = Asleep(Wait(left))]
                                       /\ lease' = [lease EXCEPT ![c] = left]
            /\ UNCHANGED silent

\* The task of connect() goes on without its caller, and keeps the place.
Left(c) == [s \in Slots |-> IF conn[s].who = c THEN [conn[s] EXCEPT !.who = "nobody"] ELSE conn[s]]

\* Error::Timeout, after operation_timeout, or after connection_timeout without a place
GiveUp(c) == /\ \/ call[c].st = "connect" /\ call[c].left = 0
                \/ call[c].st = "queue" /\ call[c].left = O - C
             /\ c \in Jobs => lease[c] > 0
             /\ call' = [call EXCEPT ![c] = Asleep(IF c \in Jobs THEN Wait(lease[c]) ELSE Poll)]
             /\ conn' = Left(c)
             /\ UNCHANGED <<silent, good, lease>>

\* hold returns at the end of the lease, also in the middle of a renewal, and the handler is dropped.
Lose(j) == /\ call[j].st # "lost" /\ lease[j] = 0
           /\ call' = [call EXCEPT ![j] = [st |-> "lost", left |-> 0]]
           /\ conn' = Left(j)
           /\ UNCHANGED <<silent, good, lease>>

Now == \/ \E c \in Callers : Begin(c) \/ Connect(c) \/ GiveUp(c)
       \/ \E s \in Slots : Checked(s) \/ Ready(s)
       \/ \E j \in Jobs : Lose(j)

Less(n) == IF n > 0 THEN n - 1 ELSE 0
\* Time goes on once nothing is left to do at this moment.
Tick == /\ ~ENABLED Now
        /\ conn' = [s \in Slots |-> [conn[s] EXCEPT !.left = Less(@)]]
        /\ call' = [c \in Callers |-> [call[c] EXCEPT !.left = Less(@)]]
        /\ lease' = [j \in Jobs |-> Less(lease[j])]
        /\ UNCHANGED <<silent, good>>

Spec == Init /\ [][Now \/ Tick]_vars

\* There are never more connections than max_connections.
AtMostMax == silent + good + Cardinality(Busy) <= M
\* New connections work all the time, so no running command loses its lease.
KeepsLease == \A j \in Jobs : call[j].st # "lost"
=============================================================================
