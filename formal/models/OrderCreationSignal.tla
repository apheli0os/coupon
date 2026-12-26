---- MODULE OrderCreationSignal ----
EXTENDS Naturals, FiniteSets
Buyers == {1, 2}
Keys == {<<1, 1, 10>>, <<1, 2, 10>>, <<1, 1, 11>>, <<2, 1, 10>>}
VARIABLES phase, captured, committed, notified, released, current, answer, reads
vars == <<phase, captured, committed, notified, released, current, answer, reads>>
Empty == <<0, 0, 0>>
Init ==
    /\ phase = "start" /\ captured \in Keys /\ current = captured[2]
    /\ committed = FALSE /\ notified = FALSE /\ released = FALSE
    /\ answer = Empty /\ reads = 0
Register ==
    /\ phase = "start" /\ phase' \in IF notified THEN {"lookup"} ELSE {"waiting", "lookup"}
    /\ UNCHANGED <<captured, committed, notified, released, current, answer, reads>>
Commit ==
    /\ ~committed /\ committed' = TRUE
    /\ UNCHANGED <<phase, captured, notified, released, current, answer, reads>>
Wake(key) ==
    /\ committed \/ key # captured
    /\ notified' = (notified \/ key = captured)
    /\ phase' = IF phase = "waiting" /\ key = captured THEN "lookup" ELSE phase
    /\ UNCHANGED <<captured, committed, released, current, answer, reads>>
Timeout ==
    /\ phase = "waiting" /\ phase' = "lookup"
    /\ UNCHANGED <<captured, committed, notified, released, current, answer, reads>>
Release ==
    /\ ~released /\ released' = TRUE
    /\ UNCHANGED <<phase, captured, committed, notified, current, answer, reads>>
ChangeSession ==
    /\ current = captured[2] /\ current' \in Buyers \ {current}
    /\ answer' = Empty
    /\ UNCHANGED <<phase, captured, committed, notified, released, reads>>
Read ==
    /\ phase = "lookup" /\ phase' = "done" /\ reads' = reads + 1
    /\ answer' = IF committed /\ ~released /\ current = captured[2] THEN captured ELSE Empty
    /\ UNCHANGED <<captured, committed, notified, released, current>>
Cancel ==
    /\ phase \in {"waiting", "lookup"} /\ phase' = "done"
    /\ UNCHANGED <<captured, committed, notified, released, current, answer, reads>>
Next == Register \/ Commit \/ Timeout \/ Read \/ Cancel \/ Release \/ ChangeSession \/ (\E k \in Keys : Wake(k))
Spec == Init /\ [][Next]_vars /\ WF_vars(Register) /\ WF_vars(Timeout) /\ WF_vars(Read)
ReadBound == reads \in 0..1 /\ (reads = 1 => phase = "done")
Authoritative == answer = Empty \/ (answer = captured /\ current = captured[2] /\ reads = 1 /\ committed)
NoFalseWake == notified => committed
NeverReadReleased == [][(Read /\ released) => answer' = Empty]_vars
WrongEventIgnored == [][(\E k \in Keys \ {captured} : Wake(k)) => UNCHANGED <<phase, answer, notified>>]_vars
EventualRelease == <>(phase = "done")
====
