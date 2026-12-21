---- MODULE ProgressiveBacklog ----
EXTENDS Naturals

Signals == {"healthy", "draining", "growing", "hard", "noOrders", "noSales", "unavailable", "stale"}
Faults == {"noOrders", "noSales", "unavailable", "stale"}
Modes == {"strict", "shadow", "progressive"}
VARIABLES mode, signal, step, streak, quiet, warmed
vars == <<mode, signal, step, streak, quiet, warmed>>
Init == /\ mode \in Modes /\ step = "cold" /\ signal = "unavailable"
        /\ streak = 0 /\ quiet = 2 /\ warmed = FALSE

NextStep(s,n) ==
    IF s \in Faults THEN "cold"
    ELSE IF n = 3 THEN "open"
    ELSE IF step = "cold" THEN "cold"
    ELSE IF s = "healthy" THEN IF n = 1 THEN "probe" ELSE "limited"
    ELSE IF s = "hard" \/ step = "paused" THEN "paused"
    ELSE IF step = "open" \/ s = "draining" THEN "limited" ELSE "probe"

Sample(s) ==
    /\ signal' = s
    /\ streak' = IF s = "healthy" THEN IF streak < 3 THEN streak + 1 ELSE 3 ELSE 0
    /\ step' = NextStep(s,streak')
    /\ warmed' = IF s \in Faults THEN FALSE ELSE warmed \/ streak' = 3
    /\ UNCHANGED <<mode,quiet>>

Full == streak = 3
Spacing == IF step = "probe" THEN 2 ELSE 1
Candidate == step \in {"probe", "limited"} /\ quiet >= Spacing
Admit == Full \/ (mode = "progressive" /\ Candidate)

Attempt ==
    /\ quiet' = IF mode # "strict" /\ Candidate THEN 0 ELSE quiet
    /\ UNCHANGED <<mode, signal, step, streak, warmed>>
Tick == /\ quiet < 2 /\ quiet' = quiet + 1
        /\ UNCHANGED <<mode, signal, step, streak, warmed>>
Next == Attempt \/ Tick \/ \E s \in Signals : Sample(s)
Spec == Init /\ [][Next]_vars

NoFaultAdmission == signal \in Faults \cup {"hard"} => ~Admit
StrictAndShadowAgree == mode # "progressive" => Admit = Full
NoColdProbe == ~warmed => ~Admit
FullRequiresThree == (step = "open") = Full /\ (Full => signal = "healthy")
NoBurst == Admit /\ ~Full => quiet >= Spacing
NoTimeCreditOnSample == [][(step' # step) => quiet' = quiet]_vars
FirstAfterGapIsCold ==
    [][(signal \in Faults /\ signal' \notin Faults) => (streak' <= 1 /\ step' = "cold" /\ ~Admit')]_vars
NoReopenWhileOld == [][(step = "paused" /\ signal' \in {"draining", "growing"}) => step' = "paused"]_vars
Recovery == (warmed /\ signal = "healthy" /\ ~Full) => (step = IF streak = 1 THEN "probe" ELSE "limited")
====
