---------------------------- MODULE AdaptiveAdmission ----------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, Requests, MaxLimit
VARIABLES inFlight, limit, healthySamples

vars == <<inFlight, limit, healthySamples>>

Init ==
    /\ inFlight = [n \in Nodes |-> {}]
    /\ limit = [n \in Nodes |-> MaxLimit]
    /\ healthySamples = [n \in Nodes |-> 0]

Admit(n, r) ==
    /\ healthySamples[n] = 3
    /\ Cardinality(inFlight[n]) < limit[n]
    /\ r \notin UNION {inFlight[m] : m \in Nodes}
    /\ inFlight' = [inFlight EXCEPT ![n] = @ \cup {r}]
    /\ UNCHANGED <<limit, healthySamples>>

Complete(n, r) ==
    /\ r \in inFlight[n]
    /\ inFlight' = [inFlight EXCEPT ![n] = @ \ {r}]
    /\ UNCHANGED <<limit, healthySamples>>

Adjust(n, value) ==
    /\ limit' = [limit EXCEPT ![n] = value]
    /\ UNCHANGED <<inFlight, healthySamples>>

Observe(n, healthy) ==
    /\ healthySamples' = [healthySamples EXCEPT ![n] = IF ~healthy THEN 0 ELSE IF @ < 3 THEN @ + 1 ELSE 3]
    /\ UNCHANGED <<inFlight, limit>>

Next ==
    \/ \E n \in Nodes, r \in Requests : Admit(n, r) \/ Complete(n, r)
    \/ \E n \in Nodes, value \in 1..MaxLimit : Adjust(n, value)
    \/ \E n \in Nodes, healthy \in BOOLEAN : Observe(n, healthy)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ inFlight \in [Nodes -> SUBSET Requests]
    /\ limit \in [Nodes -> 1..MaxLimit]
    /\ healthySamples \in [Nodes -> 0..3]

CapacityBound == \A n \in Nodes : Cardinality(inFlight[n]) <= MaxLimit

AuthorizedAdmission ==
    \A n \in Nodes : (inFlight'[n] \ inFlight[n] # {}) =>
        (healthySamples[n] = 3 /\ Cardinality(inFlight[n]) < limit[n])

ControlPreservesInFlight ==
    (limit' # limit \/ healthySamples' # healthySamples) => inFlight' = inFlight

AdmitOnlyWithinBudget == [][AuthorizedAdmission]_vars
AdjustWithoutRevocation == [][ControlPreservesInFlight]_vars
==================================================================================
