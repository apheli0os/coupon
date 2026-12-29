---- MODULE OrderCreationSignal ----
EXTENDS Naturals, FiniteSets
Buyers == {1, 2}
Keys == {<<1, 1, 10>>, <<1, 2, 10>>, <<1, 1, 11>>, <<2, 1, 10>>}
VARIABLES phase, captured, committed, notified, released, current, answer, reads, extended
vars == <<phase, captured, committed, notified, released, current, answer, reads, extended>>
Empty == <<0, 0, 0>>
Init ==
    /\ phase = "start" /\ captured \in Keys /\ current = captured[2]
    /\ committed = FALSE /\ notified = FALSE /\ released = FALSE
    /\ answer = Empty /\ reads = 0 /\ extended = FALSE
Register ==
    /\ phase = "start" /\ phase' \in IF notified THEN {"lookup"} ELSE {"waiting", "lookup"}
    /\ extended' \in IF phase' = "waiting" THEN BOOLEAN ELSE {FALSE}
    /\ UNCHANGED <<captured, committed, notified, released, current, answer, reads>>
Commit ==
    /\ ~committed /\ committed' = TRUE
    /\ UNCHANGED <<phase, captured, notified, released, current, answer, reads, extended>>
Wake(key) ==
    /\ committed \/ key # captured
    /\ notified' = (notified \/ key = captured)
    /\ phase' = IF phase \in {"waiting", "extended"} /\ key = captured THEN "lookup" ELSE phase
    /\ UNCHANGED <<captured, committed, released, current, answer, reads, extended>>
Timeout ==
    /\ phase \in {"waiting", "extended"}
    /\ phase' = IF phase = "waiting" /\ extended THEN "extended" ELSE "lookup"
    /\ UNCHANGED <<captured, committed, notified, released, current, answer, reads, extended>>
Release ==
    /\ ~released /\ released' = TRUE
    /\ UNCHANGED <<phase, captured, committed, notified, current, answer, reads, extended>>
ChangeSession ==
    /\ current = captured[2] /\ current' \in Buyers \ {current}
    /\ answer' = Empty
    /\ UNCHANGED <<phase, captured, committed, notified, released, reads, extended>>
Read ==
    /\ phase = "lookup" /\ phase' = "done" /\ reads' = reads + 1 /\ extended' = FALSE
    /\ answer' = IF committed /\ ~released /\ current = captured[2] THEN captured ELSE Empty
    /\ UNCHANGED <<captured, committed, notified, released, current>>
Cancel ==
    /\ phase \in {"waiting", "extended", "lookup"} /\ phase' = "done" /\ extended' = FALSE
    /\ UNCHANGED <<captured, committed, notified, released, current, answer, reads>>
Next == Register \/ Commit \/ Timeout \/ Read \/ Cancel \/ Release \/ ChangeSession \/ (\E k \in Keys : Wake(k))
Spec == Init /\ [][Next]_vars /\ WF_vars(Register) /\ WF_vars(Timeout) /\ WF_vars(Read)
ExtensionBound ==
    /\ (extended => phase \in {"waiting", "extended", "lookup"})
    /\ (phase = "extended" => extended /\ reads = 0 /\ ~notified)
ReadBound == reads \in 0..1 /\ (reads = 1 => phase = "done")
Authoritative == answer = Empty \/ (answer = captured /\ current = captured[2] /\ reads = 1 /\ committed)
NoFalseWake == notified => committed
NeverReadReleased == [][(Read /\ released) => answer' = Empty]_vars
WrongEventIgnored == [][(\E k \in Keys \ {captured} : Wake(k)) => UNCHANGED <<phase, answer, notified>>]_vars
PriceContextRequiresOwnedRead == [][answer = Empty /\ answer' # Empty =>
    committed /\ ~released /\ current = captured[2] /\ answer' = captured]_vars
EventualRelease == <>(phase = "done")
====
