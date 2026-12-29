---- MODULE OrderShardBatchRouting ----
EXTENDS Naturals, FiniteSets, Sequences

Shards == 1..2
Orders == 1..4
ShardOf(k) == IF k \in {1, 2} THEN 1 ELSE 2
Tickets == 1..4
OrderOf(i) == i
ShardOfTicket(i) == ShardOf(OrderOf(i))

VARIABLES phase, fifo, active, batch, charged, bound, writes, uncertain

vars == <<phase, fifo, active, batch, charged, bound, writes, uncertain>>

Init ==
    /\ phase = [i \in Tickets |-> "waiting"]
    /\ fifo = [s \in Shards |-> IF s = 1 THEN <<1, 2>> ELSE <<3, 4>>]
    /\ active = [s \in Shards |-> FALSE]
    /\ batch = [s \in Shards |-> {}]
    /\ charged = {}
    /\ bound = {}
    /\ writes = [k \in Orders |-> 0]
    /\ uncertain = {}

PlanSlots(size) == 1..size
Binding(group) ==
    [slot \in PlanSlots(Cardinality(group)) |->
        CHOOSE i \in group : Cardinality({j \in group : j <= i}) = slot]
BoundOrders(group) == {OrderOf(Binding(group)[i]) : i \in DOMAIN Binding(group)}
BindingsFollowCurrentBatch ==
    \A s \in Shards :
        /\ BoundOrders(batch[s]) = {OrderOf(i) : i \in batch[s]}
        /\ \A k \in BoundOrders(batch[s]) : ShardOf(k) = s
        /\ \A t \in Shards \ {s} :
             DOMAIN Binding(batch[s]) = DOMAIN Binding(batch[t]) =>
                 BoundOrders(batch[s]) \cap BoundOrders(batch[t]) = {}

SetPhase(group, st) == [i \in Tickets |-> IF i \in group THEN st ELSE phase[i]]

Promote(s) ==
    /\ ~active[s]
    /\ fifo[s] # <<>>
    /\ LET leader == Head(fifo[s])
           rest == Tail(fifo[s]) IN
           /\ active' = [active EXCEPT ![s] = TRUE]
           /\ batch' = [batch EXCEPT ![s] = {leader}]
           /\ fifo' = [fifo EXCEPT ![s] = rest]
           /\ phase' = SetPhase({leader}, "leader")
    /\ UNCHANGED <<charged, bound, writes, uncertain>>

Take(s, takeExtra) ==
    /\ active[s]
    /\ Cardinality(batch[s]) = 1
    /\ \A i \in batch[s] : phase[i] = "leader"
    /\ takeExtra \in {0, 1}
    /\ takeExtra <= Len(fifo[s])
    /\ LET extra == IF takeExtra = 1 THEN {Head(fifo[s])} ELSE {}
           group == batch[s] \cup extra IN
           /\ batch' = [batch EXCEPT ![s] = group]
           /\ fifo' = [fifo EXCEPT ![s] = IF takeExtra = 1 THEN Tail(fifo[s]) ELSE fifo[s]]
           /\ phase' = SetPhase(group, "claimed")
    /\ UNCHANGED <<active, charged, bound, writes, uncertain>>

CommitShard(s, kind, outcome) ==
    /\ active[s]
    /\ batch[s] # {}
    /\ \A i \in batch[s] : phase[i] = "claimed"
    /\ kind \in {"charge", "bind"}
    /\ outcome \in {"ack", "fallback", "lostAck"}
    /\ LET group == batch[s]
           keys == BoundOrders(group)
           eligible == IF kind = "charge"
                       THEN keys \cap charged = {}
                       ELSE keys \cap (charged \cup bound) = {} IN
           /\ active' = [active EXCEPT ![s] = FALSE]
           /\ batch' = [batch EXCEPT ![s] = {}]
           /\ IF outcome = "fallback" THEN
                 /\ phase' = SetPhase(group, "single")
                 /\ UNCHANGED <<charged, bound, writes, uncertain>>
              ELSE
                 /\ eligible
                 /\ IF kind = "charge" THEN
                       /\ charged' = charged \cup keys
                       /\ UNCHANGED bound
                    ELSE
                       /\ bound' = bound \cup keys
                       /\ UNCHANGED charged
                 /\ writes' = [k \in Orders |-> IF k \in keys THEN writes[k] + 1 ELSE writes[k]]
                 /\ IF outcome = "ack" THEN
                       /\ phase' = SetPhase(group, "done")
                       /\ UNCHANGED uncertain
                    ELSE
                       /\ phase' = SetPhase(group, "unknown")
                       /\ uncertain' = uncertain \cup group
    /\ UNCHANGED fifo

Single(i, kind) ==
    /\ phase[i] = "single"
    /\ kind \in {"charge", "bind"}
    /\ LET k == OrderOf(i) IN
           IF (kind = "charge" /\ k \notin charged) THEN
              /\ charged' = charged \cup {k}
              /\ writes' = [writes EXCEPT ![k] = @ + 1]
              /\ phase' = SetPhase({i}, "done")
              /\ UNCHANGED bound
           ELSE IF (kind = "bind" /\ k \notin (charged \cup bound)) THEN
              /\ bound' = bound \cup {k}
              /\ writes' = [writes EXCEPT ![k] = @ + 1]
              /\ phase' = SetPhase({i}, "done")
              /\ UNCHANGED charged
           ELSE
              /\ phase' = SetPhase({i}, "done")
              /\ UNCHANGED <<charged, bound, writes>>
    /\ UNCHANGED <<fifo, active, batch, uncertain>>

GuardedSingle(i, chargeShard, activeNow, replyLost) ==
    /\ phase[i] = "single"
    /\ LET k == OrderOf(i) IN
           IF chargeShard # ShardOfTicket(i) \/ ~activeNow \/ k \in charged THEN
               UNCHANGED vars
           ELSE
               /\ charged' = charged \cup {k}
               /\ writes' = [writes EXCEPT ![k] = @ + 1]
               /\ phase' = SetPhase({i}, IF replyLost THEN "unknown" ELSE "done")
               /\ uncertain' = IF replyLost THEN uncertain \cup {i} ELSE uncertain
               /\ UNCHANGED <<bound, fifo, active, batch>>

GuardedDebitStaysLocal ==
    [][\A i \in Tickets :
        (phase[i] = "single" /\ phase'[i] # "single" /\ charged' # charged) =>
           /\ charged' \ charged = {OrderOf(i)}
           /\ {ShardOf(k) : k \in charged' \ charged} = {ShardOfTicket(i)}
           /\ (phase'[i] = "unknown" => i \in uncertain')]_vars

Next ==
    \/ \E s \in Shards : Promote(s)
    \/ \E s \in Shards, extra \in {0, 1} : Take(s, extra)
    \/ \E s \in Shards, kind \in {"charge", "bind"}, outcome \in {"ack", "fallback", "lostAck"} :
           CommitShard(s, kind, outcome)
    \/ \E i \in Tickets, kind \in {"charge", "bind"} : Single(i, kind)
    \/ \E i \in Tickets, s \in Shards, activeNow, lost \in BOOLEAN : GuardedSingle(i, s, activeNow, lost)

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

SingleShardBatches ==
    \A s \in Shards :
        /\ \A i \in batch[s] : ShardOfTicket(i) = s
        /\ \A idx \in 1..Len(fifo[s]) : ShardOfTicket(fifo[s][idx]) = s

DisjointShardLanes ==
    \A s1, s2 \in Shards : s1 # s2 => batch[s1] \cap batch[s2] = {}

SingleShardCommitStep ==
    [][\A s \in Shards :
        (batch[s] # {} /\ batch'[s] = {}) =>
            Cardinality({ShardOf(OrderOf(i)) : i \in batch[s]}) = 1]_vars

NoDoubleWrite ==
    \A k \in Orders : writes[k] <= 1

NoRetryAfterUnknown ==
    \A i \in uncertain : phase[i] = "unknown"

Resolves == <>(\A i \in Tickets : phase[i] \in {"done", "unknown"})
PostingFailureIsLocal ==
    \A s \in Shards : \A i \in batch[s] : \A t \in Shards \ {s} : i \notin batch[t]

TargetShards(keys) == {ShardOf(k) : k \in keys}
ExpiredUpdates(keys, eligible) ==
    UNION { {k \in eligible : k \in keys /\ ShardOf(k) = s} : s \in TargetShards(keys)}
ExpiryRouting ==
    \A keys \in SUBSET Orders :
        /\ ExpiredUpdates(keys, Orders \ charged) = keys \ charged
        /\ \A s \in Shards :
            (s \in TargetShards(keys)) <=> (\E k \in keys : ShardOf(k) = s)

OrderRef(k) == IF k \in {1, 2, 3} THEN 1 ELSE 2
OwnedKeys == {<<k, OrderRef(k)>> : k \in Orders}
JoinedPayments(buyer, ref) ==
    LET shardKeys == {key \in OwnedKeys : ShardOf(key[1]) = ShardOf(buyer)}
        scoped == {key \in shardKeys : key[1] = buyer /\ key[2] = ref}
    IN {key \in scoped : key[1] \in charged}
CheckoutFields(buyer, ref) ==
    IF OrderRef(buyer) = ref
    THEN [owner |-> buyer, payments |-> JoinedPayments(buyer, ref)]
    ELSE [owner |-> 0, payments |-> {}]
CheckoutMatchesOwner ==
    \A k \in Orders :
      LET details == CheckoutFields(k, OrderRef(k))
      IN /\ details.owner = k
         /\ \A payment \in details.payments :
             payment[1] = details.owner /\ payment[2] = OrderRef(k) /\ payment[1] \in charged
JoinedReadMatchesOwnedLookup ==
    \A buyer \in Orders : \A ref \in {1, 2} :
        JoinedPayments(buyer, ref) =
            IF buyer \in charged /\ OrderRef(buyer) = ref THEN {<<buyer,ref>>} ELSE {}
====
