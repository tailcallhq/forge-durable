------------------------------ MODULE fair ------------------------------
(* Who waits for whom: the tasks of several instances, leftovers and their pace.
   Comments name the code that a step follows. No clock: a wait ends at some point, in any order.
   So a handler may take longer than the wait between two takeovers.
   Left out, and the commit: see ../README.md. *)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS Workers, Others,
          Conc,       \* concurrency
          Paced,      \* whether takeover_interval is not zero
          Max,        \* max_attempts
          Counted,    \* FALSE: an attempt that leaves its lease behind does not count, as with a huge max_attempts
          Order,      \* "code": leftovers first; "due": all by due_at, within the pace
          Crashes     \* whether whole workers crash

Victim == "victim"    \* the task that is watched, of an instance of its own
Tasks == Others \cup {Victim}

VARIABLES st,    \* idle, delayed, queued, running, orphan (leased, its worker is gone), left (a leftover)
          own,   \* the worker that runs it
          att,   \* attempts
          due,   \* the tasks that can be claimed, by due_at
          on,    \* worker: takeover_wait is not over
          turns, \* how often others were claimed while the victim could be
          late   \* how many of these became due after the victim
vars == <<st, own, att, due, on, turns, late>>
None == "none"
Min(a, b) == IF a < b THEN a ELSE b
Range(s) == {s[i] : i \in 1..Len(s)}
Running(w) == {t \in Tasks : st[t] = "running" /\ own[t] = w}
Waits == st[Victim] = "queued"
Pos(t) == CHOOSE i \in 1..Len(due) : due[i] = t
Bound == Cardinality(Others) * (Max + 1)

Init ==
  /\ st = [t \in Tasks |-> "idle"] /\ own = [t \in Tasks |-> None]
  /\ att = [t \in Tasks |-> 0] /\ due = <<>>
  /\ on = [w \in Workers |-> FALSE] /\ turns = 0 /\ late = 0

\* Engine::apply, insert_tasks.sql: a new task. It can be sent again once it is done.
Send(t) ==
  /\ st[t] = "idle"
  /\ st' = [st EXCEPT ![t] = "queued"] /\ att' = [att EXCEPT ![t] = 0]
  /\ due' = Append(due, t)
  /\ UNCHANGED <<own, on, turns, late>>

\* Worker::start with claim.sql
First(s, n) == SubSeq(s, 1, Min(n, Len(s)))
IsLeft(t) == st[t] = "left"
IsQueued(t) == st[t] = "queued"
Picked(free, most) ==
  LET l == First(SelectSeq(due, IsLeft), Min(free, most))
      q == SelectSeq(due, IsQueued)
      May(t) == IsQueued(t) \/ t \in Range(l)
  IN IF Order = "code" THEN Range(l) \cup Range(First(q, free - Len(l)))
     ELSE Range(First(SelectSeq(due, May), free))
Claim(w) ==
  LET free == Conc - Cardinality(Running(w))
      most == IF ~Paced THEN free ELSE IF on[w] THEN 0 ELSE 1
      T    == Picked(free, most)
      O    == T \ {Victim}
  IN /\ free > 0 /\ T # {}
     /\ st' = [t \in Tasks |-> IF t \in T THEN "running" ELSE st[t]]
     /\ own' = [t \in Tasks |-> IF t \in T THEN w ELSE own[t]]
     /\ att' = [t \in Tasks |-> IF t \in T /\ (Counted \/ ~IsLeft(t)) THEN att[t] + 1 ELSE att[t]]
     /\ due' = SelectSeq(due, LAMBDA t : t \notin T)
     /\ on' = [on EXCEPT ![w] = @ \/ (Paced /\ \E t \in T : IsLeft(t))]
     /\ IF Waits /\ Victim \notin T
        THEN /\ turns' = Min(turns + Cardinality(O), Bound + 1)
             /\ late' = Min(late + Cardinality({t \in O : Pos(t) > Pos(Victim)}), Bound + 1)
        ELSE turns' = 0 /\ late' = 0

\* Worker::process: the result is stored; also Failure::Interrupted, without the handler
Done(t) ==
  /\ st[t] = "running"
  /\ st' = [st EXCEPT ![t] = "idle"] /\ own' = [own EXCEPT ![t] = None]
  /\ att' = [att EXCEPT ![t] = 0]
  /\ UNCHANGED <<due, on, turns, late>>
\* The handler fails and its task is rescheduled: Worker::reschedule, AttemptUse::Counts
Fail(t) ==
  /\ st[t] = "running" /\ att[t] < Max
  /\ st' = [st EXCEPT ![t] = "delayed"] /\ own' = [own EXCEPT ![t] = None]
  /\ UNCHANGED <<att, due, on, turns, late>>
\* The handler panics: log_panic. The slot is free, the task stays leased.
Panic(t) ==
  /\ st[t] = "running" /\ att[t] <= Max
  /\ st' = [st EXCEPT ![t] = "orphan"] /\ own' = [own EXCEPT ![t] = None]
  /\ UNCHANGED <<att, due, on, turns, late>>
End(t) == Done(t) \/ Fail(t) \/ Panic(t)
\* Not while it stores Failure::Interrupted: such crashes do not count and have no limit.
Crash(w) ==
  /\ Crashes /\ Running(w) # {} /\ \A t \in Running(w) : att[t] <= Max
  /\ st' = [t \in Tasks |-> IF t \in Running(w) THEN "orphan" ELSE st[t]]
  /\ own' = [t \in Tasks |-> IF t \in Running(w) THEN None ELSE own[t]]
  /\ on' = [on EXCEPT ![w] = FALSE]
  /\ UNCHANGED <<att, due, turns, late>>

\* A backoff or a lease ends: due_at <= now()
Mature(t) ==
  /\ st[t] \in {"delayed", "orphan"}
  /\ st' = [st EXCEPT ![t] = IF @ = "delayed" THEN "queued" ELSE "left"]
  /\ due' = Append(due, t)
  /\ UNCHANGED <<own, att, on, turns, late>>
\* takeover_wait.take_if in Worker::start
PaceEnds(w) == /\ on[w] /\ on' = [on EXCEPT ![w] = FALSE]
               /\ UNCHANGED <<st, own, att, due, turns, late>>

Next == \/ \E t \in Tasks : Send(t) \/ End(t) \/ Mature(t)
        \/ \E w \in Workers : Claim(w) \/ PaceEnds(w) \/ Crash(w)
Spec == Init /\ [][Next]_vars
\* Handlers end, waits end, and a worker with a free slot looks at some point (see wake.tla).
Fair == /\ \A t \in Tasks : WF_vars(End(t)) /\ WF_vars(Mature(t))
        /\ \A w \in Workers : WF_vars(Claim(w)) /\ WF_vars(PaceEnds(w))
FairSpec == Spec /\ Fair

Slots == \A w \in Workers : Cardinality(Running(w)) <= Conc
\* While a task waits, every other one is claimed at most max_attempts + 1 times.
TurnBound == turns <= Bound
\* ... and at most once each, in the order of due_at.
OneTurnEach == turns <= Cardinality(Others)
\* No task that became due later goes first: "other tasks do not wait for them".
NotOvertaken == late = 0
NoStarvation == (st[Victim] = "queued") ~> (st[Victim] # "queued")
Sym == Permutations(Others) \cup Permutations(Workers)
=============================================================================
