------------------------------ MODULE jsonfile ------------------------------
\* The protocol of the JSON file: crates/durable-json/src/file.rs and json_file.rs.
\* A change adds an id, like `send_once`: one that is there already changes nothing. Calls are dropped,
\* processes are killed, writes fail, and the power can fail. A content is a set of ids, or Torn.
EXTENDS Naturals, FiniteSets, TLC
CONSTANTS
  Live,      \* callers, each in a process of its own
  Dropped,   \* places for changes that go on after their caller gave up
  Ids, Files,
  Power,     \* whether the power can fail
  Moves,     \* how often the link is pointed at another file
  Syncs,     \* FALSE: the code. TRUE: a changed version, which syncs the directory also without a change
  Break, None, Torn
VARIABLES
  vis,       \* file -> the content that everyone sees
  new,       \* file -> the content of the file that ends in .new
  disk,      \* file -> the contents that a power failure can leave
  lock,      \* file -> who has the lock of the file that ends in .lock
  link,      \* the file that the path of every caller leads to
  moves, op, said
vars == <<vis, new, disk, lock, link, moves, op, said>>
store == <<vis, new, disk>>

Slots == Live \cup Dropped
First == CHOOSE f \in Files : TRUE
Idle == [pc |-> "idle", f |-> First, id |-> None, read |-> {}, ok |-> FALSE, after |-> {}, late |-> FALSE]
Init ==
  /\ vis = [f \in Files |-> {}] /\ new = [f \in Files |-> {}] /\ disk = [f \in Files |-> {{}}]
  /\ lock = [f \in Files |-> None] /\ link \in Files /\ moves = Moves
  /\ op = [o \in Slots |-> Idle] /\ said = {}

\* ---- one change ----
\* file::follow_links. `after`: the dropped changes that were still under way at this moment.
Call(o, id) ==
  /\ op[o].pc = "idle" /\ o \in Live
  /\ op' = [op EXCEPT ![o] = [Idle EXCEPT !.pc = "wait", !.f = link, !.id = id,
              !.read = IF Break = "readearly" THEN vis[link] ELSE {},
              !.after = {z \in Dropped : op[z].pc # "idle" /\ op[z].f = link}]]
  /\ UNCHANGED <<store, lock, link, moves, said>>
\* file::lock
Lock(o) ==
  /\ op[o].pc = "wait" /\ lock[op[o].f] = None
  /\ lock' = [lock EXCEPT ![op[o].f] = o] /\ op' = [op EXCEPT ![o].pc = "read"]
  /\ UNCHANGED <<store, link, moves, said>>
\* file::update_locked. Without a change it writes nothing. A part of a file cannot be decoded: an error.
Read(o) == LET f == op[o].f  seen == IF Break = "readearly" THEN op[o].read ELSE vis[f] IN
  /\ op[o].pc = "read"
  /\ op' = IF seen = Torn THEN [op EXCEPT ![o].pc = "unlock"]
            ELSE [op EXCEPT ![o].read = seen, ![o].ok = op[o].id \in seen,
                    ![o].pc = IF op[o].id \notin seen THEN "create" ELSE IF Syncs THEN "dir" ELSE "unlock"]
  /\ UNCHANGED <<store, lock, link, moves, said>>
\* file::replace, one system call after the other.
Create(o) == LET f == op[o].f IN
  /\ op[o].pc = "create" /\ op' = [op EXCEPT ![o].pc = "write"]
  /\ IF Break = "inplace" THEN vis' = [vis EXCEPT ![f] = Torn] /\ UNCHANGED new
                          ELSE new' = [new EXCEPT ![f] = Torn] /\ UNCHANGED vis
  /\ UNCHANGED <<disk, lock, link, moves, said>>
Write(o) == LET f == op[o].f  text == op[o].read \cup {op[o].id} IN
  /\ op[o].pc = "write"
  /\ op' = [op EXCEPT ![o].pc = IF Break \in {"inplace", "nosync"} THEN "rename" ELSE "sync"]
  /\ IF Break = "inplace" THEN vis' = [vis EXCEPT ![f] = text] /\ UNCHANGED new
                          ELSE new' = [new EXCEPT ![f] = text] /\ UNCHANGED vis
  /\ UNCHANGED <<disk, lock, link, moves, said>>
Sync(o) ==
  /\ op[o].pc = "sync" /\ op' = [op EXCEPT ![o].pc = "rename"]
  /\ UNCHANGED <<store, lock, link, moves, said>>
\* Until the directory is synced, a power failure can leave the name with the old file or the new one.
Rename(o) == LET f == op[o].f  text == IF Break = "inplace" THEN vis[f] ELSE new[f] IN
  /\ op[o].pc = "rename" /\ op' = [op EXCEPT ![o].pc = "dir"]
  /\ vis' = [vis EXCEPT ![f] = text]
  /\ disk' = [disk EXCEPT ![f] = @ \cup {text} \cup (IF Break = "nosync" THEN {Torn} ELSE {})]
  /\ UNCHANGED <<new, lock, link, moves, said>>
SyncDir(o) == LET f == op[o].f IN
  /\ op[o].pc = "dir" /\ op' = [op EXCEPT ![o].pc = "unlock", ![o].ok = TRUE]
  /\ disk' = [disk EXCEPT ![f] = {vis[f]}]
  /\ UNCHANGED <<vis, new, lock, link, moves, said>>
\* Any of these calls can fail. After the rename, the change stays visible.
Fail(o) ==
  /\ op[o].pc \in {"create", "write", "sync", "rename", "dir"}
  /\ op' = [op EXCEPT ![o].pc = "unlock", ![o].ok = FALSE]
  /\ UNCHANGED <<store, lock, link, moves, said>>
Free(o) == [f \in Files |-> IF lock[f] = o THEN None ELSE lock[f]]
\* A slot gets empty: no one remembers it any more.
Gone(o, table) == [p \in Slots |-> IF p = o THEN Idle ELSE [table[p] EXCEPT !.after = @ \ {o}]]
Unlock(o) ==
  /\ op[o].pc = "unlock" /\ lock' = Free(o)
  /\ op' = IF o \in Live THEN [op EXCEPT ![o].pc = "answer"] ELSE Gone(o, op)
  /\ UNCHANGED <<store, link, moves, said>>
\* Every dropped change that was under way before this call began, and still is, is late now.
Answer(o) ==
  /\ op[o].pc = "answer"
  /\ said' = IF op[o].ok THEN said \cup {op[o].id} ELSE said
  /\ op' = Gone(o, [p \in Slots |-> [op[p] EXCEPT !.late = @ \/ p \in op[o].after]])
  /\ UNCHANGED <<store, lock, link, moves>>

\* ---- faults ----
\* JsonFile::update: a caller that waits for the lock leaves nothing behind. Later, the blocking call goes
\* on with the lock. The break "latewait" goes on waiting, "droplock" frees the lock with the caller.
Drop(o) ==
  /\ o \in Live /\ op[o].pc # "idle"
  /\ IF op[o].pc = "answer" \/ (op[o].pc = "wait" /\ Break # "latewait")
     THEN op' = Gone(o, op) /\ UNCHANGED lock
     ELSE \E z \in Dropped :
            /\ op[z].pc = "idle"
            /\ op' = [op EXCEPT ![z] = [op[o] EXCEPT !.after = {}], ![o] = Idle]
            /\ lock' = [f \in Files |-> IF lock[f] # o THEN lock[f] ELSE IF Break = "droplock" THEN None ELSE z]
  /\ UNCHANGED <<store, link, moves, said>>
\* The process is killed, or its runtime drops a blocking call that has not started.
Kill(o) ==
  /\ op[o].pc # "idle" /\ op' = Gone(o, op) /\ lock' = Free(o)
  /\ UNCHANGED <<store, link, moves, said>>
PowerFails ==
  /\ Power
  /\ \E left \in [Files -> UNION {disk[f] : f \in Files}] :
       /\ \A f \in Files : left[f] \in disk[f]
       /\ vis' = left /\ disk' = [f \in Files |-> {left[f]}]
  /\ new' = [f \in Files |-> Torn] /\ lock' = [f \in Files |-> None]
  /\ op' = [o \in Slots |-> Idle] /\ UNCHANGED <<link, moves, said>>
\* Someone copies the file and points the link at the copy.
Move ==
  /\ moves > 0 /\ moves' = moves - 1
  /\ \E f \in Files \ {link} :
       /\ link' = f /\ vis' = [vis EXCEPT ![f] = vis[link]] /\ disk' = [disk EXCEPT ![f] = {vis[link]}]
  /\ UNCHANGED <<new, lock, op, said>>

Step(o) == Lock(o) \/ Read(o) \/ Create(o) \/ Write(o) \/ Sync(o) \/ Rename(o) \/ SyncDir(o) \/ Unlock(o) \/ Answer(o)
Next ==
  \/ \E o \in Live, id \in Ids : Call(o, id)
  \/ \E o \in Slots : Step(o) \/ Fail(o) \/ Kill(o)
  \/ \E o \in Live : Drop(o)
  \/ PowerFails \/ Move

\* ---- properties ----
\* A change that a caller was told about is in the file, also after the power failed.
OkStays == said \subseteq (IF vis[link] = Torn THEN {} ELSE vis[link])
\* No one ever sees, and no power failure leaves, a part of a file.
Whole == \A f \in Files : vis[f] # Torn /\ Torn \notin disk[f]
\* Only the holder of the lock reads and writes.
OneWriter == \A o \in Slots : op[o].pc \notin {"idle", "wait", "answer"} => lock[op[o].f] = o
\* A dropped change never takes effect once a later call for the same file has returned.
NoLate == \A z \in Dropped : ~op[z].late
\* Must fail, to show that a call waits for a change that no one waits for.
NeverWaitsForDropped == ~\E o \in Live : op[o].pc = "wait" /\ lock[op[o].f] \in Dropped
Symm == Permutations(Live) \cup Permutations(Dropped) \cup Permutations(Ids)
=============================================================================
