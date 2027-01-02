------------------------------- MODULE deploy -------------------------------
(* An old and a new release that share one instance with one task, as during a deploy.
   The state has the fields of the old release and one field that only the new one knows.
   Follows `Engine::apply` and `Engine::state` (engine.rs), and `Worker::process`,
   `check_state`, `store` and `reschedule` (worker.rs). One storage call is one atomic step.

   serde ignores a field that a type does not know, unless the type has
   `deny_unknown_fields`. So an old release reads a newer state, and writes all of it back
   without the new field. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
  OldSenders, NewSenders,   \* each sends one event, and tries again until it is stored
  OldWorkers, NewWorkers,
  Lenient,      \* the old release reads a state with the new field, and ignores that field
  NewField,     \* the new release has a new field in the state
  NewCommand,   \* the old release cannot read the command
  MaxAttempts, MaxFaults,
  Faults,       \* of "crash" and "giveback"
  Break         \* "none", "version", "giveback"

Senders == OldSenders \cup NewSenders
Workers == OldWorkers \cup NewWorkers
Procs == Senders \cup Workers
Old(p) == p \in OldSenders \cup OldWorkers
None == "none"

VARIABLES
  version, common, added, hasField, \* the state: `common` and `added` hold events
  applied,      \* ghost: the events whose commit was stored
  task,         \* "queued", "leased" or "gone"
  attempts, holder,                 \* holder = None: the lease is over
  pc, snap, number,                 \* of each process: where, what it loaded, its attempt
  started, interrupted, faults      \* ghosts: starts, whether `failed` was stored
vars == <<version, common, added, hasField, applied, task, attempts, holder, pc, snap,
          number, started, interrupted, faults>>

Empty == [version |-> 0, common |-> {}, added |-> {}, hasField |-> FALSE]
State == [version |-> version, common |-> common, added |-> added, hasField |-> hasField]

Init ==
  /\ version = 0 /\ common = {} /\ added = {} /\ hasField = FALSE /\ applied = {}
  /\ task = "queued" /\ attempts = 0 /\ holder = None
  /\ pc = [p \in Procs |-> "idle"] /\ snap = [p \in Procs |-> Empty]
  /\ number = [p \in Procs |-> 0]
  /\ started = 0 /\ interrupted = FALSE /\ faults = 0

CanReadState(p) == ~Old(p) \/ Lenient \/ ~hasField
CanReadCommand(p) == ~Old(p) \/ ~NewCommand

(* Engine::apply: load and decode. A sender that cannot decode gets an error. *)
LoadSender(p) ==
  /\ p \in Senders /\ pc[p] = "idle" /\ CanReadState(p)
  /\ snap' = [snap EXCEPT ![p] = State] /\ pc' = [pc EXCEPT ![p] = "loaded"]
  /\ UNCHANGED <<version, common, added, hasField, applied, task, attempts, holder, number,
                 started, interrupted, faults>>

(* Encodes the whole state from the type of this release. *)
Write(p, event) ==
  LET s == snap[p] IN
  /\ version' = version + 1
  /\ IF Old(p) \/ ~NewField
     THEN common' = s.common \cup {event} /\ added' = IF Old(p) THEN {} ELSE s.added
     ELSE common' = s.common /\ added' = s.added \cup {event}
  /\ hasField' = (~Old(p) /\ NewField)
  /\ applied' = applied \cup {event}

Current(p) == snap[p].version = version \/ Break = "version"

CommitSender(p) ==
  /\ p \in Senders /\ pc[p] = "loaded"
  /\ IF Current(p)
     THEN Write(p, p) /\ pc' = [pc EXCEPT ![p] = "done"]
     ELSE /\ pc' = [pc EXCEPT ![p] = "idle"]  \* Outcome::Conflict: it starts over
          /\ UNCHANGED <<version, common, added, hasField, applied>>
  /\ UNCHANGED <<task, attempts, holder, snap, number, started, interrupted, faults>>

Holds(w) == task = "leased" /\ holder = w /\ attempts = number[w]

(* Storage::claim. A lease ends only after its holder is gone: see lease.tla. *)
Claim(w) ==
  /\ w \in Workers /\ pc[w] = "idle"
  /\ task = "queued" \/ (task = "leased" /\ holder = None)
  /\ task' = "leased" /\ holder' = w /\ attempts' = attempts + 1
  /\ number' = [number EXCEPT ![w] = attempts + 1]
  /\ pc' = [pc EXCEPT ![w] = "claimed"]
  /\ UNCHANGED <<version, common, added, hasField, applied, snap, started, interrupted, faults>>

(* Worker::process up to the start: reads the command, then the state. *)
Start(w) ==
  /\ w \in Workers /\ pc[w] = "claimed"
  /\ CanReadCommand(w) /\ CanReadState(w)
  /\ IF number[w] > MaxAttempts
     THEN pc' = [pc EXCEPT ![w] = "failing"] /\ UNCHANGED started
     ELSE pc' = [pc EXCEPT ![w] = "running"] /\ started' = started + 1
  /\ UNCHANGED <<version, common, added, hasField, applied, task, attempts, holder, snap,
                 number, interrupted, faults>>

(* `reschedule` with AttemptUse::Unused, sent once. If it fails, the lease just ends. *)
GiveBack(w) ==
  /\ w \in Workers /\ pc[w] = "claimed" /\ ~(CanReadCommand(w) /\ CanReadState(w))
  /\ pc' = [pc EXCEPT ![w] = "idle"] /\ holder' = None
  /\ \/ /\ task' = "queued" /\ attempts' = IF Break = "giveback" THEN attempts ELSE attempts - 1
        /\ UNCHANGED faults
     \/ /\ "giveback" \in Faults /\ faults < MaxFaults /\ faults' = faults + 1
        /\ UNCHANGED <<task, attempts>>
  /\ UNCHANGED <<version, common, added, hasField, applied, snap, number, started, interrupted>>

(* Worker::store: loads the state again. If it cannot be read by now, the result is lost
   and the lease ends. *)
LoadWorker(w) ==
  /\ w \in Workers /\ pc[w] \in {"running", "failing"}
  /\ IF CanReadState(w)
     THEN /\ snap' = [snap EXCEPT ![w] = State]
          /\ pc' = [pc EXCEPT ![w] = IF pc[w] = "running" THEN "storing" ELSE "reporting"]
          /\ UNCHANGED holder
     ELSE /\ pc' = [pc EXCEPT ![w] = "idle"] /\ holder' = None /\ UNCHANGED snap
  /\ UNCHANGED <<version, common, added, hasField, applied, task, attempts, number, started,
                 interrupted, faults>>

CommitWorker(w) ==
  /\ w \in Workers /\ pc[w] \in {"storing", "reporting"} /\ Holds(w)
  /\ IF Current(w)
     THEN /\ Write(w, IF pc[w] = "storing" THEN "result" ELSE "failed")
          /\ interrupted' = (interrupted \/ pc[w] = "reporting")
          /\ task' = "gone" /\ holder' = None /\ pc' = [pc EXCEPT ![w] = "idle"]
     ELSE /\ pc' = [pc EXCEPT ![w] = IF pc[w] = "storing" THEN "running" ELSE "failing"]
          /\ UNCHANGED <<version, common, added, hasField, applied, task, holder, interrupted>>
  /\ UNCHANGED <<attempts, snap, number, started, faults>>

(* The process dies, and another one of the same release takes its place. *)
Crash(w) ==
  /\ w \in Workers /\ pc[w] # "idle" /\ "crash" \in Faults /\ faults < MaxFaults
  /\ faults' = faults + 1 /\ holder' = None /\ pc' = [pc EXCEPT ![w] = "idle"]
  /\ UNCHANGED <<version, common, added, hasField, applied, task, attempts, snap, number,
                 started, interrupted>>

Next == \E p \in Procs :
  \/ LoadSender(p) \/ CommitSender(p) \/ Claim(p) \/ Start(p) \/ GiveBack(p)
  \/ LoadWorker(p) \/ CommitWorker(p) \/ Crash(p)
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* What an applied event put into the state is still there. *)
EffectsStay == applied \subseteq common \cup added
(* Without a crash, a command that no release started is not reported as interrupted. *)
NoBlindFailure == interrupted => started > 0
StartLimit == started <= MaxAttempts
ResultOnce == ~({"result", "failed"} \subseteq applied)
=============================================================================
