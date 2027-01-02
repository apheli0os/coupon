---- MODULE PartitionedSeckillOwnership ----
EXTENDS Naturals, FiniteSets, Sequences

Lanes == {0, 1}
Buyers == 1..4
Slots == 1..3
MaxLogLen == 3

LoadedWidth == Cardinality(Lanes)
ASSUME LoadedWidth \in {1, 2, 4, 8} /\ Lanes = 0..(LoadedWidth - 1)
BuyerLane(u) == u % LoadedWidth
SlotLane(s) == (s - 1) % LoadedWidth
PartitionOf(l) == l

VARIABLES redisOwner, redisBuyer, slotVer, log, nextOffset, winners, quarantined, released, crashed, misroutedInjected

vars == <<redisOwner, redisBuyer, slotVer, log, nextOffset, winners, quarantined, released, crashed, misroutedInjected>>

Init ==
    /\ redisOwner = [s \in Slots |-> 0]
    /\ redisBuyer = [u \in Buyers |-> FALSE]
    /\ slotVer = [s \in Slots |-> 0]
    /\ log = [p \in Lanes |-> <<>>]
    /\ nextOffset = [p \in Lanes |-> 1]
    /\ winners = [p \in Lanes |-> {}]
    /\ quarantined = {}
    /\ released = {}
    /\ crashed = FALSE
    /\ misroutedInjected = FALSE

ActiveWinners == (UNION {winners[p] : p \in Lanes}) \ released

ReserveAndProduce(u, s) ==
    /\ LET l == BuyerLane(u)
           p == PartitionOf(l) IN
           /\ SlotLane(s) = l
           /\ ~redisBuyer[u]
           /\ redisOwner[s] = 0
           /\ slotVer[s] < 2
           /\ Len(log[p]) < MaxLogLen
           /\ LET nextVer == slotVer[s] + 1
                  rec == [buyer |-> u, slot |-> s, ver |-> nextVer] IN
                  /\ redisBuyer' = [redisBuyer EXCEPT ![u] = TRUE]
                  /\ redisOwner' = [redisOwner EXCEPT ![s] = u]
                  /\ slotVer' = [slotVer EXCEPT ![s] = nextVer]
                  /\ log' = [log EXCEPT ![p] = Append(@, rec)]
    /\ UNCHANGED <<nextOffset, winners, quarantined, released, crashed, misroutedInjected>>

AppendMisrouted(p, u, s) ==
    /\ ~misroutedInjected
    /\ (BuyerLane(u) # p \/ SlotLane(s) # p)
    /\ Len(log[p]) < MaxLogLen
    /\ misroutedInjected' = TRUE
    /\ LET rec == [buyer |-> u, slot |-> s, ver |-> 1] IN
           log' = [log EXCEPT ![p] = Append(@, rec)]
    /\ UNCHANGED <<redisOwner, redisBuyer, slotVer, nextOffset, winners, quarantined, released, crashed>>

RedisCrashReset ==
    /\ ~crashed
    /\ crashed' = TRUE
    /\ redisOwner' = [s \in Slots |-> 0]
    /\ redisBuyer' = [u \in Buyers |-> FALSE]
    /\ UNCHANGED <<slotVer, log, nextOffset, winners, quarantined, released, misroutedInjected>>

Arbitrate(p) ==
    /\ nextOffset[p] <= Len(log[p])
    /\ LET rec == log[p][nextOffset[p]]
           ownershipOk == BuyerLane(rec.buyer) = p /\ SlotLane(rec.slot) = p
           activeOnPartition == winners[p] \ released
           conflict == \E e \in activeOnPartition :
                           (e.buyer = rec.buyer \/ e.slot = rec.slot) /\ e # rec IN
           /\ nextOffset' = [nextOffset EXCEPT ![p] = @ + 1]
           /\ IF ownershipOk /\ ~conflict THEN
                 /\ winners' = [winners EXCEPT ![p] = @ \cup {rec}]
                 /\ UNCHANGED quarantined
              ELSE
                 /\ quarantined' = quarantined \cup {[partition |-> p, buyer |-> rec.buyer, slot |-> rec.slot]}
                 /\ UNCHANGED winners
    /\ UNCHANGED <<redisOwner, redisBuyer, slotVer, log, released, crashed, misroutedInjected>>

ReleaseOrder(p, w) ==
    /\ w \in winners[p]
    /\ w \notin released
    /\ released' = released \cup {w}
    /\ IF redisOwner[w.slot] = w.buyer /\ slotVer[w.slot] = w.ver
          /\ SlotLane(w.slot) = p /\ BuyerLane(w.buyer) = p
       THEN /\ redisOwner' = [redisOwner EXCEPT ![w.slot] = 0]
            /\ redisBuyer' = [redisBuyer EXCEPT ![w.buyer] = FALSE]
       ELSE UNCHANGED <<redisOwner, redisBuyer>>
    /\ UNCHANGED <<slotVer, log, nextOffset, winners, quarantined, crashed, misroutedInjected>>

Next ==
    \/ \E u \in Buyers, s \in Slots : ReserveAndProduce(u, s)
    \/ \E p \in Lanes, u \in Buyers, s \in Slots : AppendMisrouted(p, u, s)
    \/ RedisCrashReset
    \/ \E p \in Lanes : Arbitrate(p)
    \/ \E p \in Lanes : \E w \in winners[p] : ReleaseOrder(p, w)

Spec == Init /\ [][Next]_vars

ZeroOversell ==
    /\ Cardinality(ActiveWinners) <= Cardinality(Slots)
    /\ \A a, b \in ActiveWinners : a # b => a.slot # b.slot

CrossPartitionBuyerUniqueness ==
    \A a, b \in ActiveWinners : a # b => a.buyer # b.buyer

RedisReservationOwnership ==
    /\ \A s \in Slots : redisOwner[s] # 0 => BuyerLane(redisOwner[s]) = SlotLane(s)
    /\ \A u \in Buyers :
        Cardinality({s \in Slots : redisOwner[s] = u}) = (IF redisBuyer[u] THEN 1 ELSE 0)

StrictPartitionOwnership ==
    \A p \in Lanes : \A w \in winners[p] :
        BuyerLane(w.buyer) = p /\ SlotLane(w.slot) = p

DisjointPartitionState ==
    \A p1, p2 \in Lanes : p1 # p2 =>
        /\ ({w.buyer : w \in winners[p1]} \cap {w.buyer : w \in winners[p2]}) = {}
        /\ ({w.slot : w \in winners[p1]} \cap {w.slot : w \in winners[p2]}) = {}

CredentialPreservesOwnership ==
    \A p \in Lanes : \A w \in winners[p] :
        /\ w.buyer \in Buyers
        /\ w.slot \in Slots
        /\ w.ver >= 1
        /\ BuyerLane(w.buyer) = p
        /\ SlotLane(w.slot) = p
====
