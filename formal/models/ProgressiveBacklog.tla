---- MODULE ProgressiveBacklog ----
EXTENDS Naturals

OrderSignals == {"healthy", "draining", "growing", "hard", "noOrders", "unavailable", "stale"}
OrderFaults == {"noOrders", "unavailable", "stale"}
Signals == OrderSignals \cup {"noSales"}
Faults == OrderFaults \cup {"noSales"}
SalesPolicies == {"enforce", "observe"}
SalesStates == {"ok", "draining", "growing", "hard", "fault"}
Modes == {"strict", "shadow", "progressive"}
VARIABLES mode, salesPolicy, signal, salesState, step, streak, quiet, warmed, sampleTick
vars == <<mode, salesPolicy, signal, salesState, step, streak, quiet, warmed, sampleTick>>
Init == /\ mode \in Modes /\ salesPolicy \in SalesPolicies
        /\ step = "cold" /\ signal = "unavailable" /\ salesState = "fault"
        /\ streak = 0 /\ quiet = 2 /\ warmed = FALSE /\ sampleTick = FALSE

Effective(o, sa) ==
    IF o \in OrderFaults THEN o
    ELSE IF sa = "fault" THEN "noSales"
    ELSE IF o = "hard" \/ sa = "hard" THEN "hard"
    ELSE IF o = "growing" \/ sa = "growing" THEN "growing"
    ELSE IF o = "draining" \/ sa = "draining" THEN "draining"
    ELSE "healthy"

NextStep(s, n) ==
    IF s \in Faults THEN "cold"
    ELSE IF n = 3 THEN "open"
    ELSE IF step = "cold" THEN "cold"
    ELSE IF s = "healthy" THEN IF n = 1 THEN "probe" ELSE "limited"
    ELSE IF s = "hard" \/ step = "paused" THEN "paused"
    ELSE IF step = "open" \/ s = "draining" THEN "limited" ELSE "probe"

SampleEnforce(o, sa) ==
    /\ salesPolicy = "enforce"
    /\ LET s == Effective(o, sa)
       IN /\ signal' = s
          /\ salesState' = sa
          /\ streak' = IF s = "healthy" THEN IF streak < 3 THEN streak + 1 ELSE 3 ELSE 0
          /\ step' = NextStep(s, streak')
          /\ warmed' = IF s \in Faults THEN FALSE ELSE warmed \/ streak' = 3
          /\ sampleTick' = ~sampleTick
          /\ UNCHANGED <<mode, salesPolicy, quiet>>

SampleObserve(o) ==
    /\ salesPolicy = "observe"
    /\ signal' = o
    /\ streak' = IF o = "healthy" THEN IF streak < 3 THEN streak + 1 ELSE 3 ELSE 0
    /\ step' = NextStep(o, streak')
    /\ warmed' = IF o \in Faults THEN FALSE ELSE warmed \/ streak' = 3
    /\ sampleTick' = ~sampleTick
    /\ UNCHANGED <<mode, salesPolicy, salesState, quiet>>

ObserveSales(sa) ==
    /\ salesPolicy = "observe"
    /\ salesState' = sa
    /\ UNCHANGED <<mode, salesPolicy, signal, step, streak, quiet, warmed, sampleTick>>

Full == streak = 3
Spacing == IF step = "probe" THEN 2 ELSE 1
Candidate == step \in {"probe", "limited"} /\ quiet >= Spacing
Admit == Full \/ (mode = "progressive" /\ Candidate)

Attempt ==
    /\ quiet' = IF mode # "strict" /\ Candidate THEN 0 ELSE quiet
    /\ UNCHANGED <<mode, salesPolicy, signal, salesState, step, streak, warmed, sampleTick>>
Tick == /\ quiet < 2 /\ quiet' = quiet + 1
        /\ UNCHANGED <<mode, salesPolicy, signal, salesState, step, streak, warmed, sampleTick>>
Next ==
    \/ Attempt
    \/ Tick
    \/ \E o \in OrderSignals, sa \in SalesStates : SampleEnforce(o, sa)
    \/ \E o \in OrderSignals : SampleObserve(o)
    \/ \E sa \in SalesStates : ObserveSales(sa)
Spec == Init /\ [][Next]_vars

NoFaultAdmission == signal \in Faults \cup {"hard"} => ~Admit
StrictAndShadowAgree == mode # "progressive" => Admit = Full
NoColdProbe == ~warmed => ~Admit
FullRequiresThree == (step = "open") = Full /\ (Full => signal = "healthy")
NoBurst == Admit /\ ~Full => quiet >= Spacing
EnforceBlocksSalesFault == (salesPolicy = "enforce" /\ salesState = "fault") => ~Admit
EnforceBlocksSalesHard == (salesPolicy = "enforce" /\ salesState = "hard") => ~Admit
ObserveNeverEmitsNoSales == salesPolicy = "observe" => signal # "noSales"
ObserveOrderFaultBlocks == signal \in OrderFaults \cup {"hard"} => ~Admit
NoTimeCreditOnSample == [][(step' # step) => quiet' = quiet]_vars
FirstAfterGapIsCold ==
    [][(sampleTick' # sampleTick /\ signal \in Faults /\ signal' \notin Faults) => (streak' <= 1 /\ step' = "cold" /\ ~Admit')]_vars
NoReopenWhileOld ==
    [][(sampleTick' # sampleTick /\ step = "paused" /\ signal' \in {"draining", "growing", "hard"}) => step' = "paused"]_vars
DrainingEases ==
    [][(sampleTick' # sampleTick /\ step \in {"probe", "limited"} /\ signal' = "draining") => step' = "limited"]_vars
GrowingTightens ==
    [][(sampleTick' # sampleTick /\ step \in {"probe", "limited"} /\ signal' = "growing") => step' = "probe"]_vars
AsyncSalesPreservesAdmission ==
    [][(salesPolicy = "observe" /\ sampleTick' = sampleTick /\ salesState' # salesState) => UNCHANGED <<signal, step, streak, warmed>>]_vars
Recovery == (warmed /\ signal = "healthy" /\ ~Full) => (step = IF streak = 1 THEN "probe" ELSE "limited")
====
