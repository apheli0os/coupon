---- MODULE OrderCreationSignal ----
EXTENDS Naturals, FiniteSets
Buyers == {1, 2}
Keys == {<<1, 1, 10>>, <<1, 2, 10>>, <<1, 1, 11>>, <<2, 1, 10>>}
VARIABLES ownerRead, phase, captured, committed, notified, released, current, answer, reads, extended, rechecked
vars == <<ownerRead, phase, captured, committed, notified, released, current, answer, reads, extended, rechecked>>
Empty == <<0, 0, 0>>
Init ==
    /\ ownerRead \in BOOLEAN
    /\ phase = "start" /\ captured \in Keys /\ current = captured[2]
    /\ committed = FALSE /\ notified = FALSE /\ released = FALSE
    /\ answer = Empty /\ reads = 0 /\ extended = FALSE /\ rechecked = FALSE
Register ==
    /\ phase \in {"start", "recheck"}
    /\ phase' \in IF notified THEN {"lookup"} ELSE {"waiting", "lookup"}
    /\ extended' \in IF phase' = "waiting" THEN BOOLEAN ELSE {FALSE}
    /\ UNCHANGED <<ownerRead, captured, committed, notified, released, current, answer, reads, rechecked>>
Commit ==
    /\ ~committed /\ committed' = TRUE
    /\ notified' \in IF ownerRead THEN BOOLEAN ELSE {FALSE}
    /\ IF notified' /\ phase \in {"waiting", "extended"}
       THEN /\ phase' = "lookup" /\ extended' = FALSE
       ELSE UNCHANGED <<phase, extended>>
    /\ UNCHANGED <<ownerRead, captured, released, current, answer, reads, rechecked>>
Wake(key) ==
    /\ ~ownerRead
    /\ committed \/ key # captured
    /\ notified' = (notified \/ key = captured)
    /\ IF phase \in {"waiting", "extended"} /\ key = captured
       THEN /\ phase' = "lookup" /\ extended' = FALSE
       ELSE /\ phase' = phase /\ extended' = extended
    /\ UNCHANGED <<ownerRead, captured, committed, released, current, answer, reads, rechecked>>
Timeout ==
    /\ phase \in {"waiting", "extended"}
    /\ IF phase = "waiting" /\ extended
       THEN /\ phase' = "extended" /\ extended' = TRUE
       ELSE /\ phase' = "lookup" /\ extended' = FALSE
    /\ UNCHANGED <<ownerRead, captured, committed, notified, released, current, answer, reads, rechecked>>
Release ==
    /\ ~released /\ released' = TRUE
    /\ UNCHANGED <<ownerRead, phase, captured, committed, notified, current, answer, reads, extended, rechecked>>
ChangeSession ==
    /\ current = captured[2] /\ current' \in Buyers \ {current}
    /\ answer' = Empty
    /\ phase' = IF phase = "recheck" THEN "done" ELSE phase
    /\ UNCHANGED <<ownerRead, captured, committed, notified, released, reads, extended, rechecked>>
Read ==
    /\ phase = "lookup"
    /\ reads' = reads + 1
    /\ extended' = FALSE
    /\ IF committed /\ ~released /\ current = captured[2]
       THEN /\ answer' = captured /\ phase' = "done" /\ rechecked' = rechecked
       ELSE /\ answer' = Empty
            /\ IF reads = 0 /\ ~rechecked /\ ~released /\ current = captured[2]
               THEN /\ phase' \in {"recheck", "done"} /\ rechecked' = (phase' = "recheck")
               ELSE /\ phase' = "done" /\ rechecked' = rechecked
    /\ UNCHANGED <<ownerRead, captured, committed, notified, released, current>>
Cancel ==
    /\ phase \in {"waiting", "extended", "lookup", "recheck"} /\ phase' = "done" /\ extended' = FALSE
    /\ UNCHANGED <<ownerRead, captured, committed, notified, released, current, answer, reads, rechecked>>
Finished == phase = "done" /\ UNCHANGED vars
Next ==
    Register \/ Commit \/ Timeout \/ Read \/ Cancel \/ Release \/ ChangeSession \/ (\E k \in Keys : Wake(k)) \/ Finished
Spec == Init /\ [][Next]_vars /\ WF_vars(Register) /\ WF_vars(Timeout) /\ WF_vars(Read)
ExtensionBound ==
    /\ (extended => phase \in {"waiting", "extended"})
    /\ (phase = "extended" => extended /\ (reads = 0 \/ (reads = 1 /\ rechecked)) /\ ~notified)
ReadBound ==
    /\ reads \in 0..2
    /\ (~rechecked => reads \in 0..1 /\ (reads = 1 => phase = "done"))
    /\ (rechecked => reads \in 1..2 /\ (reads = 2 => phase = "done"))
    /\ (phase = "recheck" => rechecked /\ reads = 1 /\ answer = Empty /\ ~extended)
Authoritative == answer = Empty \/ (answer = captured /\ current = captured[2] /\ reads \in 1..2 /\ committed)
NoFalseWake == notified => committed
OwnerReadIndependentOfAsyncSales ==
    ownerRead => ((notified => committed) /\ (answer # Empty => committed /\ answer = captured /\ phase = "done"))
LocalWakeAfterCommit == [][ownerRead /\ ~notified /\ notified' => Commit /\ committed' /\ UNCHANGED answer]_vars
NeverReadReleased == [][(Read /\ released) => answer' = Empty]_vars
WrongEventIgnored == [][(\E k \in Keys \ {captured} : Wake(k)) => UNCHANGED <<phase, answer, notified, extended>>]_vars
PriceContextRequiresOwnedRead == [][answer = Empty /\ answer' # Empty =>
    committed /\ ~released /\ current = captured[2] /\ answer' = captured]_vars
FastRecheckOnlyWhenEmpty == [][(~rechecked /\ rechecked') =>
    Read /\ reads = 0 /\ answer' = Empty /\ ~released /\ current = captured[2] /\ phase' = "recheck"]_vars
EventualRelease == <>(phase = "done")
====
