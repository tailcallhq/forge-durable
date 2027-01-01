------------------------------ MODULE wake ------------------------------
(* Wake-ups of Worker::run, and how long a due task waits for a worker with a free slot.
   Comments name the code that a step follows. All times are countdowns, so the length of a run,
   the number of faults, stops and commands is not bounded. One tick is one unit of time; a step takes
   no time, except a claim, whose call takes at most D ticks.
   Left out, and the commit: see ../README.md. *)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS Workers, Engines, Tasks, EngineOf, \* EngineOf[w]: workers on clones share an engine
          Conc,      \* concurrency
          Poll,      \* poll_interval
          Pace, Jitter, \* takeover_interval (0: off), takeover_jitter
          Delay,     \* longest Cmd::after or backoff
          LeaseLeft, \* longest rest of a lease after a crash
          D,         \* longest call of claim
          Faults,    \* whether claims fail, answers get lost, workers and callers crash
          Break      \* "none", or a step broken on purpose

VARIABLES st,     \* task: none, queued, leased
          held,   \* task: its instance is stopped (is_held)
          left,   \* task: ticks until due_at
          owner,  \* task: the worker that runs it, or "nobody" (crash or lost answer)
          over,   \* task: for how long its lease has been over, for ORDER BY due_at
          pend,   \* engine: tasks committed, notify_waiters not yet called
          pc, sig, free, maxLeft, age, got, new, stale, ended, paceOn, paceLeft, sleepLeft,
          wait,   \* worker, task: ticks that it was claimable while the worker had a free slot
          ann     \* worker: tasks it was told about while they were due
tv == <<st, held, left, owner, over>>
wv == <<pc, sig, free, maxLeft, age, got, new, stale, ended, paceOn, paceLeft, sleepLeft>>
vars == <<tv, wv, pend, wait, ann>>

CONSTANTS w1, e1, e2
\* w1 on e1, others on e2; e2 also stands for a process without a worker.
OnE1 == [w \in Workers |-> IF w = w1 THEN e1 ELSE e2]

Min(a, b) == IF a < b THEN a ELSE b
Cap == Poll + 2 * D + Cardinality(Tasks) * (Pace + Jitter + 2 * D) + 2
Nobody == "nobody"
Mine(w) == {t \in Tasks : st[t] = "leased" /\ owner[t] = w}
\* running.len(): handlers, handlers of stopped tasks, and ended ones that are not joined
Len(w) == Cardinality(Mine(w)) + stale[w] + ended[w]
HasRoom(w) == Len(w) < Conc
Queued(t) == st[t] = "queued" /\ ~held[t] /\ left[t] = 0
Leftover(t) == st[t] = "leased" /\ owner[t] = Nobody /\ left[t] = 0
Claimable(t) == Queued(t) \/ Leftover(t)

Init ==
  /\ st = [t \in Tasks |-> "none"] /\ held = [t \in Tasks |-> FALSE]
  /\ left = [t \in Tasks |-> 0] /\ owner = [t \in Tasks |-> Nobody] /\ over = [t \in Tasks |-> 0]
  /\ pend = [e \in Engines |-> {}]
  /\ pc = [w \in Workers |-> "top"] /\ sig = [w \in Workers |-> FALSE]
  /\ free = [w \in Workers |-> 0] /\ maxLeft = [w \in Workers |-> 0]
  /\ age = [w \in Workers |-> 0] /\ got = [w \in Workers |-> FALSE]
  /\ new = [w \in Workers |-> {}]
  /\ stale = [w \in Workers |-> 0] /\ ended = [w \in Workers |-> 0]
  /\ paceOn = [w \in Workers |-> FALSE] /\ paceLeft = [w \in Workers |-> 0]
  /\ sleepLeft = [w \in Workers |-> 0]
  /\ wait = [w \in Workers |-> [t \in Tasks |-> 0]] /\ ann = [w \in Workers |-> {}]

Forget(T) == /\ wait' = [w \in Workers |-> [t \in Tasks |-> IF t \in T THEN 0 ELSE wait[w][t]]]
             /\ ann' = [w \in Workers |-> ann[w] \ T]
\* A failed claim starts a new wait: only what follows it is measured.
Restart(w) == /\ wait' = [wait EXCEPT ![w] = [t \in Tasks |-> 0]]
              /\ ann' = [ann EXCEPT ![w] = {}]

Restart2(w, T) ==
  /\ wait' = [x \in Workers |-> [t \in Tasks |-> IF x = w \/ t \in T THEN 0 ELSE wait[x][t]]]
  /\ ann' = [x \in Workers |-> IF x = w THEN {} ELSE ann[x] \ T]

(* ---- Worker::run, Worker::start: the future is created, takeover_wait.take_if, max_leftovers ---- *)
Top(w) ==
  /\ pc[w] = "top"
  /\ sig' = [sig EXCEPT ![w] = FALSE]
  /\ LET f  == Conc - Len(w)
         on == paceOn[w] /\ paceLeft[w] > 0
     IN IF f > 0
        THEN /\ pc' = [pc EXCEPT ![w] = "claim"]
             /\ free' = [free EXCEPT ![w] = f]
             /\ paceOn' = [paceOn EXCEPT ![w] = on]
             /\ maxLeft' = [maxLeft EXCEPT ![w] = IF on THEN 0 ELSE IF Pace > 0 THEN 1 ELSE f]
             /\ UNCHANGED sleepLeft
        ELSE /\ pc' = [pc EXCEPT ![w] = "select"]      \* no free slot: the sleep is not used
             /\ UNCHANGED <<free, paceOn, maxLeft, sleepLeft>>
  /\ age' = [age EXCEPT ![w] = 0]
  /\ UNCHANGED <<tv, pend, got, new, stale, ended, paceLeft, wait, ann>>

(* ---- claim.sql, Memory::claim: leftovers by due_at first, then others, up to the limit ---- *)
Claim(w) ==
  /\ pc[w] = "claim"
  /\ LET L  == {t \in Tasks : Leftover(t)}
         Q  == {t \in Tasks : Queued(t)}
         nl == Min(Min(free[w], maxLeft[w]), Cardinality(L))
         nq == Min(free[w] - nl, Cardinality(Q))
     IN \E A \in SUBSET L, B \in SUBSET Q :
          /\ Cardinality(A) = nl /\ Cardinality(B) = nq
          /\ \A a \in A, x \in L \ A : over[a] >= over[x]
          /\ st' = [t \in Tasks |-> IF t \in A \cup B THEN "leased" ELSE st[t]]
          /\ owner' = [t \in Tasks |-> IF t \in A \cup B THEN w ELSE owner[t]]
          /\ over' = [t \in Tasks |-> IF t \in A \cup B THEN 0 ELSE over[t]]
          /\ got' = [got EXCEPT ![w] = A # {}]
          /\ new' = [new EXCEPT ![w] = A \cup B]
          \* With D > 0 a wait also starts over when this claim fills the last slot, even if one is
          \* free again within the same tick. With D = 0 the stricter form holds, so it is checked.
          /\ IF D > 0 /\ nl + nq = free[w] THEN Restart2(w, A \cup B) ELSE Forget(A \cup B)
  /\ pc' = [pc EXCEPT ![w] = "answer"]
  /\ UNCHANGED <<held, left, pend, sig, free, maxLeft, age, stale, ended, paceOn, paceLeft, sleepLeft>>

(* ---- Worker::start, then `next_look` in Worker::run ---- *)
NextLook(on, l) == IF ~on THEN Poll ELSE IF Break = "nomin" THEN l ELSE Min(l, Poll)
Return(w) ==
  /\ pc[w] = "answer"
  /\ pc' = [pc EXCEPT ![w] = "select"]
  /\ IF Pace > 0 /\ got[w]
     THEN \E j \in 0..Jitter :
            /\ paceOn' = [paceOn EXCEPT ![w] = TRUE]
            /\ paceLeft' = [paceLeft EXCEPT ![w] = Pace + j]
            /\ sleepLeft' = [sleepLeft EXCEPT ![w] = NextLook(TRUE, Pace + j)]
     ELSE /\ UNCHANGED <<paceOn, paceLeft>>
          /\ sleepLeft' = [sleepLeft EXCEPT ![w] = NextLook(paceOn[w], paceLeft[w])]
  /\ got' = [got EXCEPT ![w] = FALSE]
  /\ new' = [new EXCEPT ![w] = {}]
  /\ sig' = IF Break = "late" THEN [sig EXCEPT ![w] = FALSE] ELSE sig
  /\ UNCHANGED <<tv, pend, free, maxLeft, age, stale, ended, wait, ann>>

\* The claim fails before or after it was stored: Worker::start.
ClaimFails(w) ==
  /\ Faults /\ pc[w] \in {"claim", "answer"}
  /\ pc' = [pc EXCEPT ![w] = "select"]
  /\ sleepLeft' = [sleepLeft EXCEPT ![w] = NextLook(paceOn[w], paceLeft[w])]
  /\ got' = [got EXCEPT ![w] = FALSE]
  /\ new' = [new EXCEPT ![w] = {}]
  /\ Restart(w)
  /\ UNCHANGED <<sig, free, maxLeft, age, stale, ended, paceOn, paceLeft, pend, st, held, over>>
  \* Not after a stop of a task that this claim brought: nobody counts its slot then.
  /\ Len(w) = Conc - free[w] + Cardinality(new[w])
  /\ \E l \in 0..LeaseLeft :
       /\ owner' = [t \in Tasks |-> IF t \in new[w] THEN Nobody ELSE owner[t]]
       /\ left' = [t \in Tasks |-> IF t \in new[w] THEN l ELSE left[t]]

(* ---- the `select!` in Worker::run, biased ---- *)
CanWake(w) == pc[w] = "select" /\ (ended[w] > 0 \/ (HasRoom(w) /\ (sig[w] \/ sleepLeft[w] = 0)))
Wake(w) ==
  /\ CanWake(w)
  /\ ended' = [ended EXCEPT ![w] = IF @ > 0 THEN @ - 1 ELSE 0]
  /\ pc' = [pc EXCEPT ![w] = "top"]
  /\ UNCHANGED <<tv, pend, sig, free, maxLeft, age, got, new, stale, paceOn, paceLeft, sleepLeft, wait, ann>>

(* ---- A handler ends: done, or queued again after a backoff (Worker::reschedule) ---- *)
Running(w, t) == t \in Mine(w) \ new[w]
End(w, t) ==
  /\ Running(w, t)
  /\ ended' = [ended EXCEPT ![w] = @ + 1]
  /\ \/ st' = [st EXCEPT ![t] = "none"] /\ UNCHANGED left
     \/ \E d \in 0..Delay : st' = [st EXCEPT ![t] = "queued"] /\ left' = [left EXCEPT ![t] = d]
  /\ owner' = [owner EXCEPT ![t] = Nobody]
  /\ UNCHANGED <<held, over, pend, pc, sig, free, maxLeft, age, got, new, stale, paceOn, paceLeft, sleepLeft, wait, ann>>
EndStale(w) ==
  /\ stale[w] > 0
  /\ stale' = [stale EXCEPT ![w] = @ - 1] /\ ended' = [ended EXCEPT ![w] = @ + 1]
  /\ UNCHANGED <<tv, pend, pc, sig, free, maxLeft, age, got, new, paceOn, paceLeft, sleepLeft, wait, ann>>

(* ---- Engine::apply: commit, then notify_waiters as a second step ---- *)
Commit(e, t) ==
  /\ st[t] = "none" /\ \A x \in Engines : t \notin pend[x]
  /\ \E d \in 0..Delay : left' = [left EXCEPT ![t] = d]
  /\ st' = [st EXCEPT ![t] = "queued"]
  /\ pend' = [pend EXCEPT ![e] = @ \cup {t}]
  /\ UNCHANGED <<held, owner, over, wv, wait, ann>>
Notify(e, t) ==
  /\ t \in pend[e] /\ pend' = [pend EXCEPT ![e] = @ \ {t}]
  \* A future that exists gets the wake-up also before its first poll (Tokio, notify_waiters).
  /\ sig' = [w \in Workers |-> sig[w] \/ (EngineOf[w] = e /\ pc[w] # "top")]
  /\ ann' = [w \in Workers |-> IF EngineOf[w] = e /\ Queued(t) THEN ann[w] \cup {t} ELSE ann[w]]
  /\ UNCHANGED <<tv, pc, free, maxLeft, age, got, new, stale, ended, paceOn, paceLeft, sleepLeft, wait>>
CallerDies(e, t) ==
  /\ Faults /\ t \in pend[e] /\ pend' = [pend EXCEPT ![e] = @ \ {t}]
  /\ UNCHANGED <<tv, wv, wait, ann>>

(* ---- Engine::stop, hold_tasks.sql: ends the lease; the worker drops the handler at once on a
   clone of that engine, and later elsewhere ---- *)
Stop(e, t) ==
  /\ st[t] # "none" /\ ~held[t]
  /\ held' = [held EXCEPT ![t] = TRUE]
  /\ st' = [st EXCEPT ![t] = "queued"]
  /\ left' = [left EXCEPT ![t] = IF st[t] = "leased" THEN 0 ELSE @]
  /\ over' = [over EXCEPT ![t] = 0]
  /\ owner' = [owner EXCEPT ![t] = Nobody]
  /\ IF st[t] = "leased" /\ owner[t] # Nobody
     THEN LET w == owner[t] IN
          IF EngineOf[w] = e
          THEN ended' = [ended EXCEPT ![w] = @ + 1] /\ UNCHANGED stale
          ELSE stale' = [stale EXCEPT ![w] = @ + 1] /\ UNCHANGED ended
     ELSE UNCHANGED <<stale, ended>>
  /\ Forget({t})
  /\ new' = [w \in Workers |-> new[w] \ {t}]
  /\ UNCHANGED <<pend, pc, sig, free, maxLeft, age, got, paceOn, paceLeft, sleepLeft>>
Resume(e, t) ==                                         \* Engine::apply, release_tasks.sql
  /\ held[t] /\ \A x \in Engines : t \notin pend[x]
  /\ held' = [held EXCEPT ![t] = FALSE]
  /\ pend' = IF Break = "resume" THEN pend ELSE [pend EXCEPT ![e] = @ \cup {t}]
  /\ ann' = IF Break = "resume" /\ left[t] = 0
            THEN [w \in Workers |-> IF EngineOf[w] = e THEN ann[w] \cup {t} ELSE ann[w]] ELSE ann
  /\ UNCHANGED <<st, left, owner, over, wv, wait>>

\* The process dies and a new one starts.
Crash(w) ==
  /\ Faults
  /\ \E l \in 0..LeaseLeft :
       left' = [t \in Tasks |-> IF t \in Mine(w) THEN l ELSE left[t]]
  /\ owner' = [t \in Tasks |-> IF owner[t] = w THEN Nobody ELSE owner[t]]
  /\ pc' = [pc EXCEPT ![w] = "top"] /\ sig' = [sig EXCEPT ![w] = FALSE]
  /\ got' = [got EXCEPT ![w] = FALSE]
  /\ new' = [new EXCEPT ![w] = {}]
  /\ stale' = [stale EXCEPT ![w] = 0] /\ ended' = [ended EXCEPT ![w] = 0]
  /\ paceOn' = [paceOn EXCEPT ![w] = FALSE]
  /\ paceLeft' = [paceLeft EXCEPT ![w] = 0]
  /\ Restart(w)
  /\ UNCHANGED <<st, held, over, pend, free, maxLeft, age, sleepLeft>>

(* ---- Time goes on only when nobody can take a step that takes no time ---- *)
Dec(n) == IF n > 0 THEN n - 1 ELSE 0
Tick ==
  /\ \A e \in Engines : pend[e] = {}
  /\ \A w \in Workers : /\ pc[w] # "top" /\ ~CanWake(w)
                        /\ pc[w] \in {"claim", "answer"} => age[w] < D
  /\ age' = [w \in Workers |-> IF pc[w] \in {"claim", "answer"} THEN age[w] + 1 ELSE 0]
  /\ left' = [t \in Tasks |-> Dec(left[t])]
  /\ over' = [t \in Tasks |-> IF Leftover(t) THEN Min(over[t] + 1, Cap) ELSE 0]
  /\ paceLeft' = [w \in Workers |-> Dec(paceLeft[w])]
  /\ sleepLeft' = [w \in Workers |-> Dec(sleepLeft[w])]
  /\ wait' = [w \in Workers |-> [t \in Tasks |->
                IF Claimable(t) /\ HasRoom(w) THEN Min(wait[w][t] + 1, Cap) ELSE 0]]
  /\ UNCHANGED <<st, held, owner, pend, pc, sig, free, maxLeft, got, new, stale, ended, paceOn, ann>>

Next ==
  \/ Tick
  \/ \E w \in Workers : Top(w) \/ Claim(w) \/ Return(w) \/ ClaimFails(w) \/ Wake(w) \/ EndStale(w) \/ Crash(w)
  \/ \E w \in Workers, t \in Tasks : End(w, t)
  \/ \E e \in Engines, t \in Tasks : Commit(e, t) \/ Notify(e, t) \/ CallerDies(e, t) \/ Stop(e, t) \/ Resume(e, t)
Spec == Init /\ [][Next]_vars

(* ---- Properties ---- *)
Symmetry == Permutations(Tasks)
Slots == \A w \in Workers : Len(w) <= Conc
\* WorkerOptions::poll_interval: a worker with a free slot notices any due task within poll_interval.
PollBound == \A w \in Workers, t \in Tasks : Queued(t) => wait[w][t] <= Poll + 2 * D
\* Engine::queued: told about it, it does not wait for the poll. 2 D: a claim on its way and the next one.
AtOnce == \A w \in Workers : \A t \in ann[w] : Queued(t) => wait[w][t] <= 2 * D
\* WorkerOptions::takeover_interval: leftovers one at a time, each after the wait of the one before.
LeftoverBound == \A w \in Workers, t \in Tasks :
  Leftover(t) => wait[w][t] <= Poll + 2 * D + Cardinality(Tasks) * (Pace + Jitter + 2 * D)
\* Must fail, to see that the cases are reached.
NeverPolls == \A w \in Workers, t \in Tasks : Queued(t) => wait[w][t] < Poll + 2 * D
=============================================================================
