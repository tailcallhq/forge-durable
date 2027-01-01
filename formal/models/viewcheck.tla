----------------------------- MODULE viewcheck -----------------------------
(* Tests `View` of durable.tla: prints the view of every state that is reached. *)
(* With and without VIEW, the sets of printed lines must be the same.           *)
EXTENDS durable
PrintView == PrintT(<<"V", View>>)
=============================================================================
