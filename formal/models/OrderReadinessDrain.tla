---- MODULE OrderReadinessDrain ----
EXTENDS Naturals
VARIABLES retiring, visible, listener, survivor, response, closing
vars == <<retiring, visible, listener, survivor, response, closing>>
Init ==
    /\ retiring = FALSE /\ visible = TRUE /\ listener = TRUE /\ survivor = TRUE /\ response = "none" /\ closing = FALSE
Begin ==
    /\ ~retiring /\ retiring' = TRUE /\ closing' = TRUE
    /\ UNCHANGED <<visible, listener, survivor, response>>
Propagate ==
    /\ retiring /\ visible /\ visible' = FALSE
    /\ UNCHANGED <<retiring, listener, survivor, response, closing>>
Close ==
    /\ closing /\ listener /\ listener' = FALSE /\ closing' = FALSE
    /\ UNCHANGED <<retiring, visible, survivor, response>>
Read ==
    /\ response' \in IF ~visible THEN {"survivor"}
                      ELSE IF listener THEN {"draining", "survivor"} ELSE {"unavailable", "survivor"}
    /\ UNCHANGED <<retiring, visible, listener, survivor, closing>>
Next == Begin \/ Propagate \/ Close \/ Read
Spec == Init /\ [][Next]_vars /\ WF_vars(Propagate) /\ WF_vars(Close)
RefuseBeforeClose == ~listener => retiring
GracePreservesListener == closing => (listener /\ retiring)
SurvivorReady == survivor
OnlySurvivorAfterPropagation == [][(~visible /\ Read) => response' = "survivor"]_vars
FailureOnlyDuringDiscoveryGap ==
    [][(Read /\ response' = "unavailable") => (visible /\ ~listener /\ retiring)]_vars
GraceKeepsReadsAvailable ==
    [][(Read /\ closing) => response' # "unavailable"]_vars
OnlyOneClose == [][(~listener => ~listener') /\ (retiring => retiring')]_vars
EventuallyDrained == retiring ~> (~visible /\ ~listener)
====
