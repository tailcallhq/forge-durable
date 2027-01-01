------------------------------- MODULE locks -------------------------------
(* The storage calls of crates/durable-postgres/src/postgres.rs as SQL statements that take  *)
(* row locks (READ COMMITTED), with a pool of connections and callers that give up halfway.  *)
(*                                                                                           *)
(* Only transactions take several steps: commit (`write`) and `stop`. A call with a single   *)
(* statement never waits while it holds a lock, so it is one atomic step here: claim.sql,    *)
(* reschedule.sql and remove_task.sql. Statements that hold a row for a while without        *)
(* changing what matters here, such as renewals, are the slots `Renewals`.                   *)
(*                                                                                           *)
(* Time, versions and attempts are not counted. A lease can be taken over at any time;       *)
(* `own` says that an operation still has the current lease of its task, and `fresh` that    *)
(* the version it loaded is still the current one. So a run has no limit in length.          *)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Insts, Tasks, InstOf, Jobs, Callers, Dropped, Renewals, Pool, Break, None
VARIABLES stopped, row, ilock, tlock, op, job, kept
vars == <<stopped, row, ilock, tlock, op, job, kept>>

OneInst == [t \in Tasks |-> CHOOSE i \in Insts : TRUE]
\* For two instances: one task belongs to one of them, all others to the other.
TwoInsts == LET t0 == CHOOSE t \in Tasks : TRUE  i0 == CHOOSE i \in Insts : TRUE
            IN [t \in Tasks |-> IF t = t0 THEN i0 ELSE CHOOSE i \in Insts : i # i0]

Live == Jobs \cup Callers             \* someone waits for the answer
Slots == Live \cup Dropped \cup Renewals
Idle == [k |-> "none", i |-> None, t |-> None, pc |-> "idle", fresh |-> FALSE, own |-> FALSE, seen |-> {}]
NoJob == [t |-> None, own |-> FALSE]

Init ==
  /\ stopped = [i \in Insts |-> FALSE]
  /\ row = [t \in Tasks |-> "free"]           \* gone, free, or held: is_held, by a stop
  /\ ilock = [i \in Insts |-> None] /\ tlock = [t \in Tasks |-> None]
  /\ op = [o \in Slots |-> Idle] /\ job = [j \in Jobs |-> NoJob]
  /\ kept = {}                                \* only for the break "keepheld"

\* database.rs, Database::run: a call that was dropped or timed out gives its place in the pool
\* back at once, as its connection is closed and not reused.
Connections == Cardinality({o \in Live \cup Renewals : op[o].k # "none"}) + Cardinality(kept)
CanGet == Connections < Pool

Rows(i) == {t \in Tasks : InstOf[t] = i /\ row[t] # "gone"}
FreeT(o) == [t \in Tasks |-> IF tlock[t] = o THEN None ELSE tlock[t]]
FreeI(o) == [i \in Insts |-> IF ilock[i] = o THEN None ELSE ilock[i]]
LoseJobs(T) == [j \in Jobs |-> IF job[j].t \in T THEN [job[j] EXCEPT !.own = FALSE] ELSE job[j]]
LoseOps(f, T) == [o \in Slots |-> IF f[o].t \in T THEN [f[o] EXCEPT !.own = FALSE] ELSE f[o]]

\* ---- start of a transaction ----
\* engine.rs loads the instance, without a lock, and then commits. The wait for a connection is
\* not a step of its own: who waits for one holds no lock. A resume of an instance that is not stopped
\* commits the state unchanged (`is_current`), which is a "send" without a new task here.
Begin(o, k, i, t, own) ==
  /\ op[o].k = "none" /\ CanGet
  /\ k # "stop" => (k = "resume") = stopped[i]
  /\ op' = [op EXCEPT ![o] = [k |-> k, i |-> i, t |-> t, fresh |-> k # "stop", own |-> own,
                 pc |-> IF Break = "taskfirst" /\ k \in {"run", "task"} THEN "task" ELSE "inst",
                 seen |-> IF Break = "onestatement" /\ k \in {"stop", "resume"} THEN Rows(i) ELSE {}]]
  /\ UNCHANGED <<stopped, row, ilock, tlock, job, kept>>
\* worker.rs, store: events while the handler runs (Cause::Running), or the last ones (Cause::Task).
\* Also again after a lost answer, and after the lease is gone.
JobBegins(j, k) == job[j].t # None /\ j \notin kept /\ Begin(j, k, InstOf[job[j].t], job[j].t, job[j].own)
CallerBegins(x, k, i) == Begin(x, k, i, None, FALSE)

\* ---- its statements ----
\* lock_instance.sql, update_instance.sql: the first statement of both transactions. A stop also locks
\* an instance that is stopped already, and then changes only its version (stop_instance.sql).
WantsInst(o) == op[o].pc = "inst" /\ (op[o].k = "stop" \/ op[o].fresh)
LockInst(o) == LET i == op[o].i IN
  /\ op[o].pc = "inst"
  /\ \/ /\ ~WantsInst(o)                      \* Outcome::Conflict
        /\ op' = [op EXCEPT ![o] = Idle] /\ tlock' = FreeT(o) /\ UNCHANGED ilock
     \/ /\ WantsInst(o) /\ ilock[i] = None
        /\ ilock' = [ilock EXCEPT ![i] = o]
        /\ op' = [op EXCEPT
             ![o].pc = CASE op[o].k \in {"run", "task"} /\ Break # "taskfirst" -> "task"
                         [] op[o].k = "stop" /\ stopped[i] -> "commit"
                         [] op[o].k \in {"stop", "resume"} -> "rows"
                         [] OTHER -> "commit",
             \* hold_tasks.sql and release_tasks.sql see the rows of their own start.
             ![o].seen = IF Break = "onestatement" \/ op[o].k \notin {"stop", "resume"} THEN @ ELSE Rows(i)]
        /\ UNCHANGED tlock
  /\ UNCHANGED <<stopped, row, job, kept>>
\* lock_task.sql, remove_task.sql. Without the lease: RollbackTransaction.
LockTask(o) == LET t == op[o].t IN
  /\ op[o].pc = "task"
  /\ \/ /\ ~op[o].own
        /\ op' = [op EXCEPT ![o] = Idle] /\ tlock' = FreeT(o) /\ ilock' = FreeI(o)
     \/ /\ op[o].own /\ tlock[t] = None
        /\ tlock' = [tlock EXCEPT ![t] = o]
        /\ op' = [op EXCEPT ![o].pc = IF Break = "taskfirst" THEN "inst" ELSE "commit"]
        /\ UNCHANGED ilock
  /\ UNCHANGED <<stopped, row, job, kept>>
\* hold_tasks.sql, release_tasks.sql: one row after the other, in any order.
LockRows(o) ==
  /\ op[o].pc = "rows"
  /\ \/ /\ op[o].seen = {} /\ op' = [op EXCEPT ![o].pc = "commit"] /\ UNCHANGED tlock
     \/ \E t \in op[o].seen :
        /\ tlock[t] = None
        /\ op' = [op EXCEPT ![o].seen = @ \ {t}]
        /\ tlock' = IF row[t] = "gone" THEN tlock ELSE [tlock EXCEPT ![t] = o]
  /\ UNCHANGED <<stopped, row, ilock, job, kept>>
\* insert_tasks.sql with at most one new task, and COMMIT. No one can wait for a new row.
Commit(o) == LET i == op[o].i  k == op[o].k
                 T == {t \in Tasks : tlock[t] = o}
                 ends == IF k \in {"stop", "task"} THEN T ELSE {} IN
  /\ op[o].pc = "commit" /\ o \notin Renewals
  /\ \E N \in {{}} \cup (IF k = "stop" THEN {} ELSE {{t} : t \in {u \in Tasks : InstOf[u] = i /\ row[u] = "gone"}}) :
       row' = [t \in Tasks |-> CASE t \in N -> "free"
                                 [] t \in T /\ k = "stop" -> "held"
                                 [] t \in T /\ k = "resume" -> "free"
                                 [] t \in T /\ k = "task" -> "gone"
                                 [] OTHER -> row[t]]
  /\ stopped' = [stopped EXCEPT ![i] = k = "stop"]
  /\ tlock' = FreeT(o) /\ ilock' = FreeI(o)
  /\ op' = LET f == LoseOps([op EXCEPT ![o] = Idle], ends)
           IN [p \in Slots |-> IF f[p].i = i THEN [f[p] EXCEPT !.fresh = FALSE] ELSE f[p]]
  /\ job' = IF k = "task" /\ o \in Jobs THEN [LoseJobs(ends) EXCEPT ![o] = NoJob] ELSE LoseJobs(ends)
  /\ UNCHANGED kept

\* ---- callers that give up ----
\* The future is dropped (a lost lease, a cancelled caller, a worker that is dropped) or timed out.
\* Postgres goes on with the statement and notices only after it that the connection is closed.
\* Without a lock there is nothing left to follow.
Drop(o) ==
  /\ o \in Live /\ op[o].k # "none"
  /\ IF \A i \in Insts, t \in Tasks : ilock[i] # o /\ tlock[t] # o
     THEN op' = [op EXCEPT ![o] = Idle] /\ UNCHANGED <<ilock, tlock>>
     ELSE \E z \in Dropped :
            /\ op[z].k = "none"
            /\ op' = [op EXCEPT ![z] = op[o], ![o] = Idle]
            /\ ilock' = [i \in Insts |-> IF ilock[i] = o THEN z ELSE ilock[i]]
            /\ tlock' = [t \in Tasks |-> IF tlock[t] = o THEN z ELSE tlock[t]]
  /\ UNCHANGED <<stopped, row, job, kept>>
\* The transaction is rolled back, or COMMIT was sent already: then it is the step Commit.
RollBack(z) ==
  /\ z \in Dropped /\ op[z].pc = "commit"
  /\ op' = [op EXCEPT ![z] = Idle] /\ tlock' = FreeT(z) /\ ilock' = FreeI(z)
  /\ UNCHANGED <<stopped, row, job, kept>>

\* ---- calls with a single statement ----
\* claim.sql, for each of its rows: also one with a lease, which may be over.
Claim(j, t) ==
  /\ job[j].t = None /\ CanGet /\ row[t] = "free" /\ tlock[t] = None
  /\ job' = [LoseJobs({t}) EXCEPT ![j] = [t |-> t, own |-> TRUE]]
  /\ op' = LoseOps(op, {t})
  /\ UNCHANGED <<stopped, row, ilock, tlock, kept>>
\* worker.rs, process: a failed attempt, or one given back as the state cannot be read, goes back to the
\* queue (reschedule.sql), and a command without events is removed (remove_task.sql). The read of the state
\* before a start (check_state) is no step: it takes no lock, and the renewal beside it is polled.
Single(j, k) == LET t == job[j].t IN
  /\ t # None /\ op[j].k = "none" /\ CanGet
  /\ job[j].own => tlock[t] = None
  /\ job' = [(IF job[j].own THEN LoseJobs({t}) ELSE job) EXCEPT ![j] = NoJob]
  /\ op' = IF job[j].own THEN LoseOps(op, {t}) ELSE op
  /\ row' = IF job[j].own /\ k = "finish" THEN [row EXCEPT ![t] = "gone"] ELSE row
  /\ kept' = kept \ {j}
  /\ UNCHANGED <<stopped, ilock, tlock>>
\* The break: the renewal has a connection, but no one polls it while `process` needs another one.
KeepHeld(j) ==
  /\ Break = "keepheld" /\ job[j].t # None /\ j \notin kept /\ op[j].k = "none" /\ CanGet
  /\ kept' = kept \cup {j} /\ UNCHANGED <<stopped, row, ilock, tlock, op, job>>
\* The worker crashes, or gives up on the task, whose lease then ends.
JobEnds(j) ==
  /\ job[j].t # None /\ op[j].k = "none" /\ j \notin kept
  /\ job' = [job EXCEPT ![j] = NoJob] /\ UNCHANGED <<stopped, row, ilock, tlock, op, kept>>
\* reschedule.sql of a renewal (worker.rs, hold), between its lock and its end.
Renew(r, t) ==
  /\ op[r].k = "none" /\ CanGet /\ row[t] = "free" /\ tlock[t] = None
  /\ tlock' = [tlock EXCEPT ![t] = r] /\ op' = [op EXCEPT ![r] = [Idle EXCEPT !.k = "renew", !.pc = "commit"]]
  /\ UNCHANGED <<stopped, row, ilock, job, kept>>
Renewed(r) ==
  /\ op[r].k = "renew" /\ op' = [op EXCEPT ![r] = Idle] /\ tlock' = FreeT(r)
  /\ UNCHANGED <<stopped, row, ilock, job, kept>>

Next ==
  \/ \E j \in Jobs : \/ \E k \in {"run", "task"} : JobBegins(j, k)
                     \/ \E t \in Tasks : Claim(j, t)
                     \/ \E k \in {"fail", "finish"} : Single(j, k)
                     \/ KeepHeld(j) \/ JobEnds(j)
  \/ \E x \in Callers, k \in {"stop", "resume", "send"}, i \in Insts : CallerBegins(x, k, i)
  \/ \E o \in Slots : LockInst(o) \/ LockTask(o) \/ LockRows(o) \/ Commit(o) \/ Drop(o) \/ RollBack(o)
  \/ \E r \in Renewals : Renewed(r) \/ \E t \in Tasks : Renew(r, t)

\* ---- properties ----
InstWait(o) == WantsInst(o) /\ ilock[op[o].i] # None
\* Can it go on once all of S have ended? A job in `kept` needs one more connection.
Goes(o, S) ==
  /\ ~(Break = "staysopen" /\ o \in Dropped)    \* its connection is reused with the transaction open
  /\ InstWait(o) => ilock[op[o].i] \in S
  /\ (op[o].pc = "task" /\ op[o].own) => tlock[op[o].t] \in S \cup {None}
  /\ op[o].pc = "rows" => \A t \in op[o].seen : tlock[t] \in S \cup {None}
  /\ o \in kept => CanGet \/ S \cap (Live \cup Renewals) # {}
Busy == {o \in Slots : op[o].k # "none"} \cup kept
RECURSIVE Ends(_)
Ends(S) == LET N == S \cup {o \in Busy : Goes(o, S)} IN IF N = S THEN S ELSE Ends(N)
\* Every operation waits, in the end, only for one that can go on: no deadlock of rows and pool.
NoStuck == Ends({}) = Busy
\* The comment at `write`: no one waits for the instance with a lock that a renewal needs.
RenewalNotHeldUp == \A t \in Tasks : tlock[t] # None => ~InstWait(tlock[t])
\* A stop and a resume reach every task, and a stop ends every lease.
StopReachesAll == \A t \in Tasks : row[t] # "gone" => (row[t] = "held") = stopped[InstOf[t]]
StopEndsLeases == \A j \in Jobs : job[j].own => row[job[j].t] = "free" /\ ~stopped[InstOf[job[j].t]]
OneHolder == \A a, b \in Jobs : a # b /\ job[a].own /\ job[b].own => job[a].t # job[b].t
\* These must fail, to show that the waits happen: for a row, and for a dropped transaction.
NeverWaitsForRow == \A o \in Slots : op[o].pc = "rows" => \A t \in op[o].seen : tlock[t] = None
NeverWaitsForDropped == \A o \in Live : InstWait(o) => ilock[op[o].i] \notin Dropped

Symm == Permutations(Jobs) \cup Permutations(Callers) \cup Permutations(Dropped)
=============================================================================
