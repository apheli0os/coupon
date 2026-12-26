---------------------------- MODULE AdaptiveAdmission ----------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, Requests, MinLimit, MaxLimit
InitialLimit == MinLimit + ((MaxLimit - MinLimit) \div 2)
VARIABLES inFlight, limit, healthySamples, fresh, windowOutcomes, streak, lastEvent

vars == <<inFlight, limit, healthySamples, fresh, windowOutcomes, streak, lastEvent>>

PollDelayMs == 250
AdminApiTimeoutMs == 2000
BacklogMaxAgeMs == 750
SampleStaleAfterMs == 2500
ASSUME /\ BacklogMaxAgeMs < SampleStaleAfterMs
       /\ AdminApiTimeoutMs + PollDelayMs <= SampleStaleAfterMs

BreakerOpen == "Neutral"
CountedOutcomes == {"Success", "Failure"}
Outcomes == CountedOutcomes \cup {"Neutral"}

Init ==
    /\ inFlight = [n \in Nodes |-> {}]
    /\ limit = [n \in Nodes |-> InitialLimit]
    /\ healthySamples = [n \in Nodes |-> 0]
    /\ fresh = [n \in Nodes |-> FALSE]
    /\ windowOutcomes = [n \in Nodes |-> {}]
    /\ streak = [n \in Nodes |-> "None"]
    /\ lastEvent = "None"

Admit(n, r) ==
    /\ healthySamples[n] = 3 /\ fresh[n]
    /\ Cardinality(inFlight[n]) < limit[n]
    /\ r \notin UNION {inFlight[m] : m \in Nodes}
    /\ inFlight' = [inFlight EXCEPT ![n] = @ \cup {r}]
    /\ lastEvent' = "Admit"
    /\ UNCHANGED <<limit, healthySamples, fresh, windowOutcomes, streak>>

Complete(n, r, result) ==
    /\ r \in inFlight[n]
    /\ inFlight' = [inFlight EXCEPT ![n] = @ \ {r}]
    /\ lastEvent' = result
    /\ windowOutcomes' = IF result \in CountedOutcomes
                         THEN [windowOutcomes EXCEPT ![n] = @ \cup {result}]
                         ELSE windowOutcomes
    /\ UNCHANGED <<limit, healthySamples, fresh, streak>>

Samples ==
    {<<0,0,0,0,0>>, <<99,0,0,0,0>>, <<100,0,0,0,0>>, <<99,1,0,0,0>>,
     <<98,2,0,0,0>>, <<95,0,5,0,5>>, <<94,0,6,0,0>>, <<50,0,50,0,50>>,
     <<49,0,51,0,51>>, <<0,0,0,100,0>>, <<90,0,0,10,0>>, <<99,0,0,1,0>>,
     <<198,1,0,1,0>>, <<0,0,0,99,0>>, <<17,0,0,2,0>>, <<18,0,0,2,0>>,
     <<20,0,0,0,0>>}

Classify(sample, nearCapacity, consecutive) ==
    LET fast == sample[1]
        moderate == sample[2]
        slow == sample[3]
        failed == sample[4]
        severe == sample[5]
        success == fast + moderate + slow
        total == success + failed
        required == IF nearCapacity THEN 20 ELSE 100
    IN IF ~consecutive \/ total < required THEN "Low"
       ELSE IF failed * 10 >= total \/ severe * 2 > success THEN "Failure"
       ELSE IF severe * 20 > success THEN "HardTail"
       ELSE IF nearCapacity /\ slow * 20 > success THEN "Slow"
       ELSE IF failed * 100 >= total \/ (moderate + slow) * 100 > success THEN "Mixed"
       ELSE IF slow = 0 /\ failed = 0 THEN "Clean" ELSE "Healthy"

Recorded(sample) ==
    {kind \in CountedOutcomes :
        IF kind = "Success" THEN sample[1] + sample[2] + sample[3] > 0 ELSE sample[4] > 0}

Rotate(n, sample, consecutive, nearCapacity) ==
    LET measured == Classify(sample, nearCapacity, consecutive)
        decision == IF measured = "HardTail" THEN "Slow" ELSE measured
        canGrow == nearCapacity \/ limit[n] < InitialLimit
        ceiling == IF nearCapacity THEN MaxLimit ELSE InitialLimit
        kind == IF ~canGrow /\ decision \in {"Clean", "Healthy"} THEN "Mixed" ELSE decision
        previous == IF consecutive THEN streak[n] ELSE "None"
        reduced == IF measured = "Slow" THEN (limit[n] * 9) \div 10 ELSE (limit[n] * 4) \div 5
        raised == limit[n] + ((limit[n] + 9) \div 10)
    IN /\ windowOutcomes[n] = Recorded(sample)
       /\ windowOutcomes' = [windowOutcomes EXCEPT ![n] = {}]
       /\ limit' = [limit EXCEPT ![n] =
            IF kind = "Failure" \/ (kind = "Slow" /\ previous = "Slow")
            THEN IF reduced < MinLimit THEN MinLimit ELSE reduced
            ELSE IF kind = "Clean" \/ (kind = "Healthy" /\ previous = "Healthy")
                 THEN IF raised > ceiling THEN ceiling ELSE raised
                 ELSE @]
       /\ streak' = [streak EXCEPT ![n] =
            IF consecutive /\ kind \in {"Healthy", "Slow"} /\ previous # kind THEN kind ELSE "None"]
       /\ lastEvent' = "Control"
       /\ UNCHANGED <<inFlight, healthySamples, fresh>>

Observe(n, ordersReady, salesReady, consecutive, timely) ==
    /\ healthySamples' = [healthySamples EXCEPT ![n] =
         IF ~(timely /\ ordersReady /\ salesReady) THEN 0
         ELSE IF ~fresh[n] \/ ~consecutive THEN 1 ELSE IF @ < 3 THEN @ + 1 ELSE 3]
    /\ fresh' = [fresh EXCEPT ![n] = timely]
    /\ lastEvent' = "Control"
    /\ UNCHANGED <<inFlight, limit, windowOutcomes, streak>>

ExpireSample(n) ==
    /\ fresh[n]
    /\ fresh' = [fresh EXCEPT ![n] = FALSE]
    /\ healthySamples' = [healthySamples EXCEPT ![n] = 0]
    /\ lastEvent' = "Control"
    /\ UNCHANGED <<inFlight, limit, windowOutcomes, streak>>

RejectSaturated(n) ==
    /\ Cardinality(inFlight[n]) >= limit[n]
    /\ lastEvent' = "Saturated"
    /\ UNCHANGED <<inFlight, limit, healthySamples, fresh, windowOutcomes, streak>>

Next ==
    \/ \E n \in Nodes : RejectSaturated(n)
    \/ \E n \in Nodes, r \in Requests : Admit(n, r)
    \/ \E n \in Nodes, r \in Requests, result \in Outcomes : Complete(n, r, result)
    \/ \E n \in Nodes, sample \in Samples, consecutive, nearCapacity \in BOOLEAN :
         Rotate(n, sample, consecutive, nearCapacity)
    \/ \E n \in Nodes, ordersReady, salesReady, consecutive, timely \in BOOLEAN : Observe(n, ordersReady, salesReady, consecutive, timely)
    \/ \E n \in Nodes : ExpireSample(n)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ inFlight \in [Nodes -> SUBSET Requests]
    /\ limit \in [Nodes -> MinLimit..MaxLimit]
    /\ healthySamples \in [Nodes -> 0..3]
    /\ fresh \in [Nodes -> BOOLEAN]
    /\ windowOutcomes \in [Nodes -> SUBSET CountedOutcomes]
    /\ streak \in [Nodes -> {"None", "Healthy", "Slow"}]
    /\ lastEvent \in Outcomes \cup {"None", "Admit", "Control", "Saturated"}

OpenBreakerNeverCuts == BreakerOpen \notin CountedOutcomes
CapacityBound == \A n \in Nodes : Cardinality(inFlight[n]) <= MaxLimit
OnlyFreshHealth == \A n \in Nodes : ~fresh[n] => healthySamples[n] = 0
NewStreakAfterExpiry == [][\A n \in Nodes : ~fresh[n] /\ fresh'[n] => healthySamples'[n] <= 1]_vars

AuthorizedAdmission ==
    \A n \in Nodes : (inFlight'[n] \ inFlight[n] # {}) =>
        /\ healthySamples[n] = 3 /\ fresh[n]
        /\ Cardinality(inFlight[n]) < limit[n]
        /\ Cardinality(inFlight'[n]) <= limit[n]

ControlPreservesInFlight ==
    (lastEvent' = "Control" \/ limit' # limit \/ healthySamples' # healthySamples \/ fresh' # fresh) => inFlight' = inFlight

NeutralReleasesOnly ==
    lastEvent' = "Neutral" =>
        /\ UNCHANGED <<limit, healthySamples, fresh, windowOutcomes, streak>>
        /\ \E n \in Nodes : \E r \in inFlight[n] : inFlight' = [inFlight EXCEPT ![n] = @ \ {r}]

SaturationPreservesFeedback ==
    [][lastEvent' = "Saturated" =>
        /\ \E n \in Nodes : Cardinality(inFlight[n]) >= limit[n]
        /\ UNCHANGED <<inFlight, limit, healthySamples, fresh, windowOutcomes, streak>>]_vars

AdmitOnlyWithinBudget == [][AuthorizedAdmission]_vars
AdjustWithoutRevocation == [][ControlPreservesInFlight]_vars
NeutralPreservesHealth == [][NeutralReleasesOnly]_vars
==================================================================================
