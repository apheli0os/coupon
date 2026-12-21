---- MODULE SeckillDlqReplay ----
EXTENDS Naturals

CONSTANTS Records, Eligible, MaxAttempts, Durable
VARIABLES selected, writes, acks, consumed, reservation, rows
VARIABLES isolated, proven
VARIABLE lastAuto
vars == <<selected, writes, acks, consumed, reservation, rows, isolated, proven, lastAuto>>

Init ==
    /\ selected = {}
    /\ writes = [r \in Records |-> 0]
    /\ acks = [r \in Records |-> 0]
    /\ consumed = [r \in Records |-> 0]
    /\ reservation = [r \in Records |-> "held"]
    /\ rows = [r \in Records |-> 0]
    /\ isolated = {} /\ proven = {}
    /\ lastAuto = [id |-> 0, target |-> "none", known |-> FALSE]

Preview(r) ==
    /\ selected' = {r}
    /\ UNCHANGED <<writes, acks, consumed, reservation, rows>>

Topic(r) == IF r \in Durable THEN "durable" ELSE "legacy"
Append(r, confirmedId, ack, sourceTopic, targetTopic) ==
    /\ r \in selected \cap Eligible
    /\ sourceTopic = Topic(r) /\ targetTopic = sourceTopic
    /\ confirmedId = r
    /\ writes[r] < MaxAttempts
    /\ writes' = [writes EXCEPT ![r] = @ + 1]
    /\ acks' = [acks EXCEPT ![r] = @ + ack]
    /\ UNCHANGED <<selected, consumed, reservation, rows>>

Release(r) ==
    /\ reservation[r] = "held"
    /\ reservation' = [reservation EXCEPT ![r] = "released"]
    /\ UNCHANGED <<selected, writes, acks, consumed, rows>>

Deliver(r) ==
    /\ consumed[r] < writes[r]
    /\ consumed' = [consumed EXCEPT ![r] = @ + 1]
    /\ IF reservation[r] = "held"
       THEN /\ reservation' = [reservation EXCEPT ![r] = "committed"]
            /\ rows' = [rows EXCEPT ![r] = @ + 1]
       ELSE UNCHANGED <<reservation, rows>>
    /\ UNCHANGED <<selected, writes, acks>>

ReplayStep == \E r \in Records :
    \/ Preview(r)
    \/ \E id \in Records, ack \in 0..1, s \in {"legacy","durable"}, t \in {"legacy","durable"} : Append(r, id, ack, s, t)
    \/ Release(r)
    \/ Deliver(r)

RowFailures == {"integrity","45000","1366","3819"}
ObserveFault(r, indexed, confirmed, reason) ==
    /\ r \in Durable /\ indexed /\ confirmed /\ reason \in RowFailures
    /\ proven' = proven \cup {r}
    /\ UNCHANGED <<selected, writes, acks, consumed, reservation, rows, isolated>>
Isolate(r) ==
    /\ r \in proven /\ reservation[r] = "held"
    /\ isolated' = isolated \cup {r}
    /\ UNCHANGED <<selected, writes, acks, consumed, reservation, rows, proven>>
LeaseRetry(r) ==
    /\ r \in Durable /\ reservation[r] = "held"
    /\ writes[r] < MaxAttempts
    /\ lastAuto' = [id |-> r, target |-> IF r \in isolated THEN "retry" ELSE "durable", known |-> r \in isolated]
    /\ writes' = [writes EXCEPT ![r] = @ + 1]
    /\ UNCHANGED <<selected, acks, consumed, reservation, rows, isolated, proven>>
Next == \/ (ReplayStep /\ UNCHANGED <<isolated, proven, lastAuto>>)
        \/ \E r \in Records : LeaseRetry(r)
        \/ \E r \in Records : (Isolate(r) \/ (\E indexed, confirmed \in BOOLEAN, reason \in RowFailures \cup {"connection","deadlock"} :
                              ObserveFault(r, indexed, confirmed, reason)))
                            /\ UNCHANGED lastAuto
IsolateOnlyProven == isolated \subseteq proven /\ proven \subseteq Durable
RouteByEvidence == lastAuto.id # 0 =>
    /\ (lastAuto.target = "retry" <=> lastAuto.known)
    /\ (lastAuto.known => lastAuto.id \in proven)

Spec == Init /\ [][Next]_vars
OnlyEligible == \A r \in Records \ Eligible : writes[r] = 0
AckNeedsWrite == \A r \in Records : acks[r] <= writes[r]
NoDuplicate == \A r \in Records : rows[r] \in 0..1
NoResurrection == \A r \in Records : reservation[r] = "released" => rows[r] = 0
====
