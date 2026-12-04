---------------------------- MODULE AdaptiveAdmission ----------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, Requests, MinLimit, MaxLimit
VARIABLES inFlight, limit, healthySamples, windowOutcomes, lastEvent

vars == <<inFlight, limit, healthySamples, windowOutcomes, lastEvent>>

CountedOutcomes == {"Success", "Failure"}
Outcomes == CountedOutcomes \cup {"Neutral"}

Init ==
    /\ inFlight = [n \in Nodes |-> {}]
    /\ limit = [n \in Nodes |-> MaxLimit]
    /\ healthySamples = [n \in Nodes |-> 0]
    /\ windowOutcomes = [n \in Nodes |-> {}]
    /\ lastEvent = "None"

Admit(n, r) ==
    /\ healthySamples[n] = 3
    /\ Cardinality(inFlight[n]) < limit[n]
    /\ r \notin UNION {inFlight[m] : m \in Nodes}
    /\ inFlight' = [inFlight EXCEPT ![n] = @ \cup {r}]
    /\ lastEvent' = "Admit"
    /\ UNCHANGED <<limit, healthySamples, windowOutcomes>>

Complete(n, r, result) ==
    /\ r \in inFlight[n]
    /\ inFlight' = [inFlight EXCEPT ![n] = @ \ {r}]
    /\ lastEvent' = result
    /\ windowOutcomes' = IF result \in CountedOutcomes
                         THEN [windowOutcomes EXCEPT ![n] = @ \cup {result}]
                         ELSE windowOutcomes
    /\ UNCHANGED <<limit, healthySamples>>

CloseWindow(n, value) ==
    /\ windowOutcomes[n] # {}
    /\ windowOutcomes' = [windowOutcomes EXCEPT ![n] = {}]
    /\ limit' = [limit EXCEPT ![n] = value]
    /\ lastEvent' = "Control"
    /\ UNCHANGED <<inFlight, healthySamples>>

AdjustDecrease(n) ==
    LET reduced == (limit[n] * 4) \div 5
    IN CloseWindow(n, IF reduced < MinLimit THEN MinLimit ELSE reduced)

AdjustRecover(n) ==
    LET raised == limit[n] + ((limit[n] + 9) \div 10)
    IN /\ "Success" \in windowOutcomes[n]
       /\ CloseWindow(n, IF raised > MaxLimit THEN MaxLimit ELSE raised)

Observe(n, healthy) ==
    /\ healthySamples' = [healthySamples EXCEPT ![n] = IF ~healthy THEN 0 ELSE IF @ < 3 THEN @ + 1 ELSE 3]
    /\ lastEvent' = "Control"
    /\ UNCHANGED <<inFlight, limit, windowOutcomes>>

Next ==
    \/ \E n \in Nodes, r \in Requests : Admit(n, r)
    \/ \E n \in Nodes, r \in Requests, result \in Outcomes : Complete(n, r, result)
    \/ \E n \in Nodes : AdjustDecrease(n) \/ AdjustRecover(n) \/ CloseWindow(n, limit[n])
    \/ \E n \in Nodes, healthy \in BOOLEAN : Observe(n, healthy)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ inFlight \in [Nodes -> SUBSET Requests]
    /\ limit \in [Nodes -> MinLimit..MaxLimit]
    /\ healthySamples \in [Nodes -> 0..3]
    /\ windowOutcomes \in [Nodes -> SUBSET CountedOutcomes]
    /\ lastEvent \in Outcomes \cup {"None", "Admit", "Control"}

CapacityBound == \A n \in Nodes : Cardinality(inFlight[n]) <= MaxLimit

AuthorizedAdmission ==
    \A n \in Nodes : (inFlight'[n] \ inFlight[n] # {}) =>
        /\ healthySamples[n] = 3
        /\ Cardinality(inFlight[n]) < limit[n]
        /\ Cardinality(inFlight'[n]) <= limit[n]

ControlPreservesInFlight ==
    (lastEvent' = "Control" \/ limit' # limit \/ healthySamples' # healthySamples) => inFlight' = inFlight

NeutralReleasesOnly ==
    lastEvent' = "Neutral" =>
        /\ UNCHANGED <<limit, healthySamples, windowOutcomes>>
        /\ \E n \in Nodes : \E r \in inFlight[n] : inFlight' = [inFlight EXCEPT ![n] = @ \ {r}]

AdmitOnlyWithinBudget == [][AuthorizedAdmission]_vars
AdjustWithoutRevocation == [][ControlPreservesInFlight]_vars
NeutralPreservesHealth == [][NeutralReleasesOnly]_vars
==================================================================================
