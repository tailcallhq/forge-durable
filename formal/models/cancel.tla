------------------------------- MODULE cancel -------------------------------
(* Callers that give up halfway: Database::run in crates/durable-postgres/src/database.rs    *)
(* around the transactions of postgres.rs (`write`, `stop`), called by engine.rs (`apply`,   *)
(* `stop`, `resume`). One instance, which may not exist yet, and one task.                   *)
(*                                                                                           *)
(* A call is dropped or times out at any point. Its connection is closed: Postgres rolls the *)
(* transaction back, or completes a COMMIT that was already sent. `Dropped` are such         *)
(* transactions. `fresh` says that the version that a call loaded is still the current one,  *)
(* `own` that its lease on the task is. So a run has no limit in length.                     *)
EXTENDS Integers, FiniteSets, TLC
CONSTANTS Senders, Workers, Control, Dropped, Drops, Break, None
VARIABLES ex, stopped, task, known, sent, result, ilock, tlock, op, own, sentOk, said, drops
vars == <<ex, stopped, task, known, sent, result, ilock, tlock, op, own, sentOk, said, drops>>
db == <<ex, stopped, task, known, sent, result>>

Live == Senders \cup Workers \cup Control
Slots == Live \cup Dropped
Idle == [k |-> "none", pc |-> "idle", fresh |-> FALSE, own |-> FALSE]
Unlimited == 99

Init ==
  /\ ex \in BOOLEAN /\ stopped = FALSE
  /\ task = IF ex THEN "queued" ELSE "gone"   \* queued: also while it is leased
  /\ known = FALSE                            \* the id of `send_once`, in durable.events
  /\ sent = 0 /\ result = 0                   \* how often the state has the event, and the result
  /\ ilock = None /\ tlock = None
  /\ op = [o \in Slots |-> Idle]
  /\ own = [w \in Workers |-> FALSE]          \* whether it holds the current lease
  /\ sentOk = FALSE                           \* whether `send_once` has returned Ok
  /\ said = "nothing"                         \* what the last call of `Control` promised
  /\ drops = Drops

More(n) == IF n = 2 THEN 2 ELSE n + 1
Free(l, o) == IF l = o THEN None ELSE l
End(o) == op' = [op EXCEPT ![o] = Idle] /\ ilock' = Free(ilock, o) /\ tlock' = Free(tlock, o)

\* ---- calls ----
\* All senders use the same event id: they try again until one has an answer, and one may be late.
Call(o, k) ==
  /\ op[o].k = "none"
  /\ \/ o \in Senders /\ k = "send" /\ ~sentOk
     \/ o \in Workers /\ k = "task" /\ own[o]
     \/ o \in Control /\ k \in {"stop", "resume"}
  /\ op' = [op EXCEPT ![o] = [k |-> k, fresh |-> FALSE, own |-> o \in Workers,
                              pc |-> IF k = "stop" THEN "inst" ELSE "load"]]
  /\ said' = IF o \in Control THEN "nothing" ELSE said
  /\ UNCHANGED <<db, ilock, tlock, own, sentOk, drops>>
\* engine.rs, apply: load.sql takes no lock, so it can miss a stop that is under way. A resume of an
\* instance that is not stopped therefore commits the unchanged state (`is_current`, here "check").
\* The break "resumeearly" trusts what it loaded instead.
Load(o) ==
  /\ op[o].pc = "load" /\ o \in Live
  /\ IF (op[o].k = "resume") = stopped
     THEN /\ op' = [op EXCEPT ![o].fresh = TRUE, ![o].pc = IF op[o].k = "send" THEN "known" ELSE "inst"]
          /\ UNCHANGED said
     ELSE IF op[o].k = "resume" /\ ex /\ Break # "resumeearly"
     THEN /\ op' = [op EXCEPT ![o].fresh = TRUE, ![o].k = "check", ![o].pc = "inst"]
          /\ UNCHANGED said
     ELSE /\ op' = [op EXCEPT ![o] = Idle]    \* Error::Stopped, or there is no instance to resume
          /\ said' = IF op[o].k = "resume" /\ ex THEN "running" ELSE said
  /\ UNCHANGED <<db, ilock, tlock, own, sentOk, drops>>
\* postgres.rs, write: known_event.sql, the first statement for Cause::Named.
Known(o) ==
  /\ op[o].pc = "known"
  /\ IF known /\ Break # "eventid"
     THEN End(o) /\ sentOk' = (sentOk \/ o \in Live)
     ELSE op' = [op EXCEPT ![o].pc = "inst"] /\ UNCHANGED <<ilock, tlock, sentOk>>
  /\ UNCHANGED <<db, own, said, drops>>
\* lock_instance.sql, stop_instance.sql. It locks the row whether or not it is stopped, and makes a new
\* version, but holds the tasks only if it was not. The break "stopearly" does not wait for the lock of
\* a row that is stopped.
StopInst(o) ==
  /\ op[o].pc = "inst" /\ op[o].k = "stop"
  /\ IF ex /\ (~stopped \/ Break # "stopearly")
     THEN /\ ilock = None /\ ilock' = o
          /\ op' = [op EXCEPT ![o].pc = IF stopped THEN "ready" ELSE "rest"]
          /\ UNCHANGED <<tlock, said>>
     ELSE End(o) /\ said' = IF o \in Control /\ ex THEN "stopped" ELSE said
  /\ UNCHANGED <<db, own, sentOk, drops>>
\* update_instance.sql, insert_instance.sql: also the first event waits for another first one.
WriteInst(o) ==
  /\ op[o].pc = "inst" /\ op[o].k # "stop"
  /\ \/ /\ ~op[o].fresh                        \* Outcome::Conflict: `apply` starts over
        /\ op' = [op EXCEPT ![o] =
             IF o \in Live THEN [@ EXCEPT !.pc = "load", !.k = IF @ = "check" THEN "resume" ELSE @] ELSE Idle]
        /\ UNCHANGED <<ex, sent, result, ilock>>
     \/ /\ op[o].fresh /\ ilock = None
        /\ op' = [op EXCEPT ![o].pc = IF op[o].k = "check" THEN "ready" ELSE "rest"]
        /\ IF Break = "autocommit"            \* each statement is a transaction of its own
           THEN /\ ex' = TRUE /\ UNCHANGED ilock
                /\ sent' = IF op[o].k = "send" THEN More(sent) ELSE sent
                /\ result' = IF op[o].k = "task" THEN More(result) ELSE result
           ELSE ilock' = o /\ UNCHANGED <<ex, sent, result>>
  /\ UNCHANGED <<stopped, task, known, tlock, own, sentOk, said, drops>>
\* insert_event.sql, remove_task.sql, hold_tasks.sql, release_tasks.sql. locks.tla has the order of rows.
Rest(o) ==
  /\ op[o].pc = "rest"
  /\ \/ op[o].k = "task" /\ ~op[o].own /\ End(o)  \* RollbackTransaction: the lease is lost
     \/ /\ op[o].k = "task" => op[o].own
        /\ op[o].k # "send" => tlock = None
        /\ tlock' = IF op[o].k # "send" THEN o ELSE tlock
        /\ op' = [op EXCEPT ![o].pc = "ready"] /\ UNCHANGED ilock
  /\ UNCHANGED <<db, own, sentOk, said, drops>>
SendCommit(o) ==
  /\ op[o].pc = "ready" /\ o \in Live
  /\ op' = [op EXCEPT ![o].pc = "commit"]
  /\ UNCHANGED <<db, ilock, tlock, own, sentOk, said, drops>>
\* COMMIT takes effect in Postgres, also if no one waits for it any more.
Commit(o) == LET k == op[o].k  split == Break = "autocommit"  ends == k \in {"stop", "task"} IN
  /\ op[o].pc = "commit"
  /\ ex' = TRUE
  /\ stopped' = IF k = "stop" THEN TRUE ELSE IF k = "resume" THEN FALSE ELSE stopped
  /\ task' = IF k = "task" THEN "gone" ELSE task
  /\ known' = (known \/ k = "send")
  /\ sent' = IF k = "send" /\ ~split THEN More(sent) ELSE sent
  /\ result' = IF k = "task" /\ ~split THEN More(result) ELSE result
  /\ own' = IF ends THEN [w \in Workers |-> FALSE] ELSE own
  /\ op' = [p \in Slots |->
       IF p = o THEN (IF o \in Live THEN [op[o] EXCEPT !.pc = "answer"] ELSE Idle)
       ELSE [op[p] EXCEPT !.fresh = @ /\ k = "stop" /\ Break = "stopversion", !.own = @ /\ ~ends]]
  /\ ilock' = Free(ilock, o) /\ tlock' = Free(tlock, o)
  /\ UNCHANGED <<sentOk, said, drops>>
Answer(o) ==
  /\ op[o].pc = "answer" /\ op' = [op EXCEPT ![o] = Idle]
  /\ sentOk' = (sentOk \/ op[o].k = "send")
  /\ said' = CASE op[o].k = "stop" -> "stopped" [] op[o].k \in {"resume", "check"} -> "running" [] OTHER -> said
  /\ UNCHANGED <<db, ilock, tlock, own, drops>>

\* ---- calls that are dropped or time out ----
Drop(o) ==
  /\ o \in Live /\ op[o].k # "none" /\ drops > 0
  /\ drops' = IF drops = Unlimited THEN drops ELSE drops - 1
  /\ IF op[o].pc \in {"load", "answer"}       \* no transaction is open
     THEN op' = [op EXCEPT ![o] = Idle] /\ UNCHANGED <<ilock, tlock>>
     ELSE \E z \in Dropped :
            /\ op[z].k = "none" /\ op' = [op EXCEPT ![z] = op[o], ![o] = Idle]
            /\ ilock' = (IF ilock = o THEN z ELSE ilock) /\ tlock' = (IF tlock = o THEN z ELSE tlock)
  /\ UNCHANGED <<db, own, sentOk, said>>
\* database.rs: the guard closes the connection. Before, it went back to the pool with the transaction
\* open (the break "reuse"), which may never be used again.
RollBack(z) ==
  /\ z \in Dropped /\ op[z].k # "none" /\ op[z].pc # "commit" /\ Break # "reuse"
  /\ End(z) /\ UNCHANGED <<db, own, sentOk, said, drops>>

\* ---- workers ----
\* claim.sql. Also a task with a lease, which may be over.
Claim(w) ==
  /\ task = "queued" /\ ~stopped /\ tlock = None /\ ~own[w]
  /\ own' = [v \in Workers |-> v = w]
  /\ op' = [p \in Slots |-> [op[p] EXCEPT !.own = FALSE]]
  /\ UNCHANGED <<db, ilock, tlock, sentOk, said, drops>>

Step(o) == Load(o) \/ Known(o) \/ StopInst(o) \/ WriteInst(o) \/ Rest(o) \/ SendCommit(o) \/ Commit(o) \/ Answer(o)
Next ==
  \/ \E o \in Live : Drop(o) \/ \E k \in {"send", "task", "stop", "resume"} : Call(o, k)
  \/ \E o \in Slots : Step(o)
  \/ \E z \in Dropped : RollBack(z)
  \/ \E w \in Workers : Claim(w)
Fair ==
  /\ \A o \in Slots : WF_vars(Step(o))
  /\ \A z \in Dropped : WF_vars(RollBack(z))
  /\ \A s \in Senders : WF_vars(Call(s, "send"))
Spec == Init /\ [][Next]_vars /\ Fair

\* ---- properties ----
Once == sent <= 1 /\ result <= 1
\* A transaction is stored as a whole, or not at all.
NoHalf == known = (sent > 0) /\ (result > 0 => task = "gone")
\* What `send_once` confirmed is stored.
OkIsStored == sentOk => sent = 1
\* After `stop` has returned, whether `true` or `false`, and until `Control` calls again. Not if it found
\* no instance: the COMMIT of a first event can still be on its way, and there is no row to lock.
StopHolds == said = "stopped" => stopped
ResumeHolds == said = "running" => ~stopped
\* Once `stop` has returned, no event and no result is applied, also none of a call that was dropped.
\* The break "stopversion" lets `stop` keep the version, so a call that loaded before it does not conflict.
StopFreezes == [][said = "stopped" /\ said' = "stopped" => UNCHANGED <<sent, result>>]_vars
\* `send_once`, tried again, ends at some point, whatever was dropped before. No stops here.
SendEnds == <>sentOk
\* Must fail, to show that a call waits for a transaction that no one waits for.
NeverWaitsForDropped == ~\E o \in Live : op[o].pc = "inst" /\ op[o].fresh /\ ilock \in Dropped
Symm == Permutations(Senders) \cup Permutations(Workers) \cup Permutations(Dropped)
=============================================================================
