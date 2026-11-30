---- MODULE SeckillDlqReplay ----
EXTENDS Naturals

CONSTANTS Records, Eligible, MaxAttempts, Durable
VARIABLES selected, writes, acks, consumed, reservation, rows
vars == <<selected, writes, acks, consumed, reservation, rows>>

Init ==
    /\ selected = {}
    /\ writes = [r \in Records |-> 0]
    /\ acks = [r \in Records |-> 0]
    /\ consumed = [r \in Records |-> 0]
    /\ reservation = [r \in Records |-> "held"]
    /\ rows = [r \in Records |-> 0]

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

Next == \E r \in Records :
    \/ Preview(r)
    \/ \E id \in Records, ack \in 0..1, s \in {"legacy","durable"}, t \in {"legacy","durable"} : Append(r, id, ack, s, t)
    \/ Release(r)
    \/ Deliver(r)

Spec == Init /\ [][Next]_vars
OnlyEligible == \A r \in Records \ Eligible : writes[r] = 0
AckNeedsWrite == \A r \in Records : acks[r] <= writes[r]
NoDuplicate == \A r \in Records : rows[r] \in 0..1
NoResurrection == \A r \in Records : reservation[r] = "released" => rows[r] = 0
====
