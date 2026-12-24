---- MODULE KafkaOrderCommitWindow ----
EXTENDS Naturals, FiniteSets

CONSTANT Last
VARIABLES limit, broker, pending, ackCount, cursor, durable, effects, crashLeft, failureLeft,
          watched, orderState

vars == <<limit, broker, pending, ackCount, cursor, durable, effects, crashLeft, failureLeft, watched, orderState>>
Terminal == {"paid", "cancelled"}

Init ==
    /\ limit \in {1,2}
    /\ broker = 0 /\ pending = 0 /\ ackCount = 0 /\ cursor = 0
    /\ durable = {} /\ effects = 0
    /\ crashLeft = 1 /\ failureLeft = 1
    /\ watched \in 1..Last /\ orderState = "absent"

Batch == (cursor + 1)..(IF cursor + 2 <= Last THEN cursor + 2 ELSE Last)
Apply(endPos) ==
    /\ durable' = durable \cup ((cursor + 1)..endPos)
    /\ effects' = effects + Cardinality(((cursor + 1)..endPos) \ durable)
    /\ orderState' = IF watched \in (durable' \ durable) THEN "open" ELSE orderState

Settle ==
    /\ orderState = "open" /\ orderState' \in Terminal
    /\ UNCHANGED <<limit, broker, pending, ackCount, cursor, durable, effects, crashLeft, failureLeft, watched>>

Success ==
    /\ ackCount < limit
    /\ \E endPos \in Batch:
         /\ Apply(endPos)
         /\ cursor' = endPos /\ pending' = endPos /\ ackCount' = ackCount + 1
    /\ UNCHANGED <<limit, broker, crashLeft, failureLeft, watched>>

Failure ==
    /\ failureLeft > 0 /\ ackCount < limit
    /\ \E failed \in Batch:
         /\ cursor' = failed - 1
         /\ \E dbEnd \in {failed - 1, failed}: Apply(dbEnd)
    /\ failureLeft' = failureLeft - 1
    /\ IF limit = 1 THEN
           /\ broker' \in {broker, cursor'} /\ pending' = broker'
       ELSE UNCHANGED <<broker, pending>>
    /\ UNCHANGED <<limit, ackCount, crashLeft, watched>>

Flush ==
    /\ ackCount > 0
    /\ broker' = pending /\ ackCount' = 0
    /\ UNCHANGED <<limit, pending, cursor, durable, effects, crashLeft, failureLeft, watched, orderState>>

Crash ==
    /\ crashLeft > 0
    /\ crashLeft' = crashLeft - 1
    /\ cursor' = broker /\ pending' = broker /\ ackCount' = 0
    /\ UNCHANGED <<limit, broker, durable, effects, failureLeft, watched, orderState>>

Next == Success \/ Failure \/ Flush \/ Crash \/ Settle \/ (broker = Last /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Success \/ Flush)

Safe ==
    /\ broker <= pending /\ pending <= cursor /\ cursor <= Last
    /\ 1..cursor \subseteq durable /\ durable \subseteq 1..Last
    /\ ackCount \in 0..limit /\ (ackCount = 0 <=> pending = broker)
    /\ effects = Cardinality(durable)
    /\ (watched \in durable <=> orderState # "absent")
TerminalStable == [][(orderState \in Terminal) => orderState' = orderState]_vars
OffsetOnlyFollowsSuccess ==
    [][broker' # broker =>
        /\ broker' > broker /\ 1..broker' \subseteq durable'
        /\ (broker' = pending \/ (limit = 1 /\ failureLeft' < failureLeft /\ broker' = cursor'))]_vars
NoPrefixCommitOnFailure == [][limit = 2 /\ failureLeft' < failureLeft => UNCHANGED <<broker, pending, ackCount>>]_vars
RestartAtBroker == [][crashLeft' < crashLeft => cursor' = broker /\ durable' = durable /\ effects' = effects]_vars
Drains == <>(broker = Last)
====
