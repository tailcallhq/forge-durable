------------------------------- MODULE events -------------------------------
(* The events that a handler dispatches, and the shutdown of a worker: `run`, `start`,       *)
(* `process`, `perform`, `store` and `finish` in crates/durable/src/worker.rs, with the      *)
(* channel of `Context` in program.rs.                                                       *)
(*                                                                                           *)
(* One command. Each worker has one slot, and without `Shutdowns` it claims whenever it can. *)
(* An attempt dispatches the events 1, 2, and so on.                                         *)
(* One poll of `perform` is one step: it polls the handler first, which may dispatch several *)
(* events and end, and then the channel. One call of `Storage` is one atomic step, with the  *)
(* load of the state in `apply`, as `durable.tla` has the conflicts of versions.             *)
EXTENDS Integers, Sequences, FiniteSets, TLC
CONSTANTS Workers, MaxEvents, MaxBatch, MaxAttempts, Faults, LostAnswers, Shutdowns, Break
VARIABLES log, task, w, loop, shut, rec, faults
vars == <<log, task, w, loop, shut, rec, faults>>

Failed == 0                                   \* the event of `Program::failed`
Attempts == 1..(MaxAttempts + Faults + 1)
Idle == [pc |-> "idle", a |-> 0, sent |-> 0, taken |-> 0, hi |-> 0, res |-> "none"]
NoRec == [res |-> "none", n |-> 0, k |-> 0]

Init ==
  /\ log = <<>>                               \* the applied events: <<attempt, number>>
  /\ task = [st |-> "queued", a |-> 0]        \* `a` counts the attempts, as in durable.tasks
  /\ w = [x \in Workers |-> Idle]             \* the slot of each worker
  /\ loop = [x \in Workers |-> "claiming"]    \* where `run` is
  /\ shut = [x \in Workers |-> FALSE]         \* whether the future `shutdown` is complete
  /\ rec = NoRec                              \* for the properties: how the handler of the current lease
                                              \* ended, and how many events it dispatched, also in its last poll
  /\ faults = Faults

Holds(x) == task.st = "leased" /\ task.a = w[x].a
Held == \E x \in Workers : w[x].pc # "idle" /\ Holds(x)
Min(a, b) == IF a < b THEN a ELSE b
Entries(a, from, to) == [i \in 1..(to - from + 1) |-> <<a, from + i - 1>>]
Fault == faults > 0 /\ faults' = faults - 1
Free(x) == w' = [w EXCEPT ![x] = Idle]

\* ---- run ----
\* start, claim.sql: also a task with a lease that is over. That of a live holder ends by a fault.
Claim(x) ==
  /\ loop[x] = "claiming" /\ w[x].pc = "idle"
  /\ \/ task.st = "queued" /\ UNCHANGED faults
     \/ task.st = "leased" /\ IF Held THEN Fault ELSE UNCHANGED faults
  /\ task' = [st |-> "leased", a |-> task.a + 1]
  /\ w' = [w EXCEPT ![x] = [Idle EXCEPT !.a = task.a + 1,
                                        !.pc = IF task.a + 1 > MaxAttempts THEN "fail" ELSE "run"]]
  /\ loop' = IF Shutdowns THEN [loop EXCEPT ![x] = "waiting"] ELSE loop
  /\ rec' = NoRec /\ UNCHANGED <<log, shut>>
\* Nothing is due, or the claim fails.
ClaimNone(x) ==
  /\ Shutdowns /\ loop[x] = "claiming" /\ loop' = [loop EXCEPT ![x] = "waiting"]
  /\ UNCHANGED <<log, task, w, shut, rec, faults>>
\* The claim is stored, but its answer is lost: the task is leased, and no one runs it.
ClaimLost(x) ==
  /\ loop[x] = "claiming" /\ task.st # "gone" /\ ~Held /\ Fault
  /\ task' = [st |-> "leased", a |-> task.a + 1]
  /\ loop' = IF Shutdowns THEN [loop EXCEPT ![x] = "waiting"] ELSE loop
  /\ rec' = NoRec /\ UNCHANGED <<log, w, shut>>
\* The select of the loop looks at the shutdown first.
Look(x) ==
  /\ loop[x] = "waiting" /\ (~shut[x] \/ Break = "unbiased") /\ w[x].pc = "idle"
  /\ loop' = [loop EXCEPT ![x] = "claiming"]
  /\ UNCHANGED <<log, task, w, shut, rec, faults>>
Shutdown(x) ==
  /\ Shutdowns /\ ~shut[x] /\ shut' = [shut EXCEPT ![x] = TRUE]
  /\ UNCHANGED <<log, task, w, loop, rec, faults>>
Leave(x) ==
  /\ loop[x] = "waiting" /\ shut[x]
  /\ loop' = [loop EXCEPT ![x] = "draining"]
  /\ IF Break = "abort" THEN Free(x) ELSE UNCHANGED w  \* drops the JoinSet with its tasks
  /\ UNCHANGED <<log, task, shut, rec, faults>>
Return(x) ==
  /\ loop[x] = "draining" /\ w[x].pc = "idle"
  /\ loop' = [loop EXCEPT ![x] = "ended"]
  /\ UNCHANGED <<log, task, w, shut, rec, faults>>

\* ---- perform ----
\* A poll of the handler: it dispatches `k` events, and then it may end. In `run`, the channel is
\* next, and a batch is taken out of it. In `store`, a batch is being stored meanwhile.
Poll(x) == \E k \in 0..(MaxEvents - w[x].sent), res \in {"none", "ok", "err"} :
  LET s == w[x]  sent == s.sent + k  hi == Min(sent, s.taken + MaxBatch) IN
  /\ s.pc \in {"run", "store"} /\ s.res = "none"
  /\ k > 0 \/ res # "none" \/ (s.pc = "run" /\ s.sent > s.taken)
  /\ w' = [w EXCEPT ![x] =
       IF s.pc = "store" THEN
         IF Break = "dropbatch" /\ res # "none"     \* the end of the handler drops the batch
         THEN [s EXCEPT !.sent = sent, !.res = res, !.taken = s.hi, !.pc = "left"]
         ELSE [s EXCEPT !.sent = sent, !.res = res]
       ELSE IF res # "none" THEN [s EXCEPT !.sent = sent, !.res = res, !.pc = "left"]
       ELSE [s EXCEPT !.sent = sent, !.hi = hi, !.pc = "store"]]
  /\ rec' = IF res = "none" \/ ~Holds(x) THEN rec ELSE [res |-> res, n |-> sent, k |-> k]
  /\ UNCHANGED <<log, task, loop, shut, faults>>

\* What the next commit has: a batch, what is left after an error, or the last commit.
Left(s) == s.pc = "left" /\ s.sent > s.taken /\ (s.res = "err" \/ Break = "split") /\ Break # "droperr"
Running(s) == s.pc = "store" \/ Left(s)
Upto(s) == IF s.pc = "store" THEN s.hi ELSE s.sent
\* store with Cause::Running.
Stored(x) == LET s == w[x] IN
  /\ Running(s) /\ Holds(x)
  /\ log' = log \o Entries(s.a, s.taken + 1, Upto(s))
  /\ \/ /\ w' = [w EXCEPT ![x] = [s EXCEPT !.taken = Upto(s), !.hi = 0,
                                           !.pc = IF s.res = "none" THEN "run" ELSE "left"]]
        /\ UNCHANGED faults
     \/ LostAnswers /\ Fault /\ UNCHANGED w   \* the answer is lost, so `store` tries again
  /\ UNCHANGED <<task, loop, shut, rec>>

\* ---- the end of an attempt ----
Last(s) == s.pc = "fail" \/ (s.pc = "left" /\ ~Left(s) /\ (s.res = "ok" \/ s.a >= MaxAttempts))
Events(s) == IF s.pc = "fail" \/ s.res = "err" THEN <<<<s.a, Failed>>>>
             ELSE Entries(s.a, s.taken + 1, s.sent)
\* finish with Cause::Task, or finish_task.sql without events. After a lost answer, the next try is refused.
Finish(x) ==
  /\ Last(w[x]) /\ Holds(x)
  /\ log' = log \o Events(w[x]) /\ task' = [task EXCEPT !.st = "gone"]
  /\ \/ Free(x) /\ UNCHANGED faults
     \/ Fault /\ UNCHANGED w
  /\ UNCHANGED <<loop, shut, rec>>
\* reschedule with AttemptUse::Counts. An error is not tried again: see GiveUp.
Retry(x) == LET s == w[x] IN
  /\ s.pc = "left" /\ ~Left(s) /\ ~Last(s) /\ Holds(x)
  /\ task' = [task EXCEPT !.st = "queued"] /\ Free(x)
  /\ UNCHANGED <<log, loop, shut, rec, faults>>
\* The lease is gone: the storage refuses a statement, or `hold` notices it and drops the handler.
Refused(x) ==
  /\ w[x].pc # "idle" /\ ~Holds(x) /\ Free(x)
  /\ UNCHANGED <<log, task, loop, shut, rec, faults>>
\* `store` gives up after `store_timeout`, a retry cannot be queued, `hold` cannot renew, or a panic.
GiveUp(x) ==
  /\ w[x].pc # "idle" /\ Fault /\ Free(x)
  /\ UNCHANGED <<log, task, loop, shut, rec>>
\* The process dies, or the future of `run` is dropped. Another one starts in its place.
Crash(x) ==
  /\ loop[x] # "ended" /\ Fault /\ Free(x)
  /\ loop' = [loop EXCEPT ![x] = "claiming"] /\ shut' = [shut EXCEPT ![x] = FALSE]
  /\ UNCHANGED <<log, task, rec>>

Work(x) == Poll(x) \/ Stored(x) \/ Finish(x) \/ Retry(x) \/ Refused(x)
Run(x) == Claim(x) \/ ClaimNone(x) \/ Look(x) \/ Leave(x) \/ Return(x)
Next == \E x \in Workers : Work(x) \/ Run(x) \/ ClaimLost(x) \/ Shutdown(x) \/ GiveUp(x) \/ Crash(x)
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ \A x \in Workers : WF_vars(Work(x)) /\ WF_vars(Run(x))

\* ---- properties ----
Of(a) == LET Mine(e) == e[1] = a /\ e[2] # Failed IN SelectSeq(log, Mine)
Times(a, i) == Cardinality({j \in 1..Len(log) : log[j] = <<a, i>>})
Symmetry == Permutations(Workers)
\* The program gets the events of an attempt in order, and none is left out.
NoGap == \A a \in Attempts : LET l == Of(a) IN
  \A j \in 1..Len(l) : l[j][2] <= (IF j = 1 THEN 1 ELSE l[j - 1][2] + 1)
\* Nor twice. Fails after a lost answer: MidOnce in durable.tla.
InOrder == \A a \in Attempts : LET l == Of(a) IN \A j \in 1..Len(l) : l[j][2] = j
\* Nothing of an attempt comes after an event of a later one.
AttemptsApart == \A j \in 1..(Len(log) - 1) : log[j][1] <= log[j + 1][1]
\* After Ok, all events are applied, and those of the last poll exactly once.
OkComplete == (task.st = "gone" /\ log # <<>> /\ rec.res = "ok" /\ log[Len(log)][2] # Failed) =>
      /\ \A i \in 1..rec.n : Times(task.a, i) >= 1
    /\ \A i \in (rec.n - rec.k + 1)..rec.n : Times(task.a, i) = 1
\* A handler whose events are all missing would leave the log empty.
OkNotEmpty == (task.st = "gone" /\ log = <<>>) => (rec.res = "ok" /\ rec.n = 0)
\* The events of a failed attempt count, before its retry and before the event of `failed`.
ErrComplete == (rec.res = "err" /\ task.st \in {"queued", "gone"}) =>
  \A i \in 1..rec.n : Times(task.a, i) >= 1
\* `failed` is called once, and its event is the last one.
FailedIsLast == \A j \in 1..Len(log) : log[j][2] = Failed => (j = Len(log) /\ task.st = "gone")
\* Nothing is applied once the command has ended.
EndIsEnd == [][task.st = "gone" => UNCHANGED <<log, task>>]_vars
\* `run` finishes what it has started: without a fault, no task is left with a lease and no holder.
NothingAbandoned == (faults = Faults /\ task.st = "leased") => Held
\* No command starts once `run` has seen the shutdown.
NoStartAfterLeave == [][\A x \in Workers : (loop[x] \in {"draining", "ended"} /\ w[x].pc = "idle"
                          /\ loop'[x] # "claiming") => w'[x].pc = "idle"]_vars
\* `run` ends at some point after the shutdown, if every handler ends.
ShutdownEnds == \A x \in Workers : shut[x] ~> (loop[x] = "ended" \/ ~shut[x])
\* Must fail, to show that a command can still start after `shutdown` is complete, if a claim was under way.
NeverStartsLate == [][\A x \in Workers : (shut[x] /\ w[x].pc = "idle") => w'[x].pc = "idle"]_vars
=============================================================================
