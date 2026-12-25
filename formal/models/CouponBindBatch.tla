---- MODULE CouponBindBatch ----
EXTENDS Naturals, FiniteSets, Sequences

CONSTANT MaxWorkers
Tickets == 1..3
Orders == 1..2
Workers == 1..MaxWorkers
Order(i) == IF i = 3 THEN 1 ELSE i
Keys(group) == {Order(i) : i \in group}

VARIABLES phase, fifo, batches, workerLimit, orderState, boundCoupon, uncertain, withdrawn, unlocked, totalMismatch
VARIABLES couponOf
static == <<couponOf>>
vars == <<phase, fifo, batches, workerLimit, orderState, boundCoupon, uncertain, withdrawn, unlocked, totalMismatch, static>>

CouponSamples == {
    [i \in Tickets |-> i],
    [i \in Tickets |-> IF i = 3 THEN 1 ELSE i],
    [i \in Tickets |-> IF i = 2 THEN 1 ELSE i]
}

Init ==
    /\ phase = [i \in Tickets |-> "waiting"] /\ fifo = <<1, 2, 3>>
    /\ batches = [w \in Workers |-> {}] /\ workerLimit \in Workers
    /\ orderState = [k \in Orders |-> "open"]
    /\ boundCoupon = [k \in Orders |-> 0]
    /\ uncertain = {} /\ withdrawn = {} /\ unlocked = {}
    /\ totalMismatch \in {{}, {2}}
    /\ couponOf \in CouponSamples

SetPhase(group, state) == [i \in Tickets |-> IF i \in group THEN state ELSE phase[i]]
Waiting == {i \in Tickets : phase[i] = "waiting"}

Reserve(w) ==
    /\ w <= workerLimit /\ batches[w] = {} /\ fifo # <<>>
    /\ LET i == Head(fifo) IN
           /\ fifo' = Tail(fifo)
           /\ batches' = [batches EXCEPT ![w] = {i}]
           /\ phase' = SetPhase({i}, "leader")
    /\ UNCHANGED <<workerLimit, orderState, boundCoupon, uncertain, withdrawn, unlocked, totalMismatch>>

Take(w, n) ==
    /\ Cardinality(batches[w]) = 1
    /\ \A i \in batches[w] : phase[i] = "leader"
    /\ n \in 0..1 /\ n <= Len(fifo)
    /\ LET group == batches[w] \cup {fifo[i] : i \in 1..n} IN
           /\ batches' = [batches EXCEPT ![w] = group]
           /\ fifo' = SubSeq(fifo, n + 1, Len(fifo))
           /\ phase' = SetPhase(group, "claimed")
    /\ UNCHANGED <<workerLimit, orderState, boundCoupon, uncertain, withdrawn, unlocked, totalMismatch>>

Withdraw(i) ==
    /\ i \in Waiting /\ withdrawn' = withdrawn \cup {i}
    /\ phase' = SetPhase({i}, "single")
    /\ fifo' = SelectSeq(fifo, LAMBDA ticket: ticket # i)
    /\ UNCHANGED <<batches, workerLimit, orderState, boundCoupon, uncertain, unlocked, totalMismatch>>

AdvanceOrder(k) ==
    /\ orderState[k] = "open"
    /\ \E nextState \in {"charged", "debited", "paid", "cancelled", "expired"} :
           orderState' = [orderState EXCEPT ![k] = nextState]
    /\ UNCHANGED <<phase, fifo, batches, workerLimit, boundCoupon, uncertain, withdrawn, unlocked, totalMismatch>>

Eligible(group) ==
    /\ Cardinality(Keys(group)) = Cardinality(group)
    /\ Cardinality({couponOf[i] : i \in group}) = Cardinality(group)
    /\ group \cap totalMismatch = {}
    /\ \A i \in group : orderState[Order(i)] = "open" /\ boundCoupon[Order(i)] = 0

ApplyGroup(group) ==
    [k \in Orders |-> IF \E i \in group : Order(i) = k
                      THEN couponOf[CHOOSE i \in group : Order(i) = k]
                      ELSE boundCoupon[k]]

Finish(w, outcome) ==
    /\ LET group == batches[w] IN
           /\ group # {}
           /\ \A i \in group : phase[i] = "claimed"
           /\ batches' = [batches EXCEPT ![w] = {}]
           /\ IF outcome = "fallback" THEN
                 /\ ~Eligible(group) /\ phase' = SetPhase(group, "single")
                 /\ UNCHANGED <<boundCoupon, uncertain>>
              ELSE
                 /\ IF outcome = "rollback" THEN UNCHANGED boundCoupon
                    ELSE /\ Eligible(group) /\ boundCoupon' = ApplyGroup(group)
                 /\ IF outcome = "ack" THEN
                       /\ phase' = SetPhase(group, "bound") /\ UNCHANGED uncertain
                    ELSE
                       /\ phase' = SetPhase(group, "unknown") /\ uncertain' = uncertain \cup group
    /\ UNCHANGED <<fifo, workerLimit, orderState, withdrawn, unlocked, totalMismatch>>

MayUpdateSingle(i) ==
    LET k == Order(i) IN
        /\ orderState[k] = "open"
        /\ boundCoupon[k] = 0
        /\ i \notin totalMismatch

Single(i) ==
    /\ phase[i] = "single"
    /\ LET k == Order(i)
           c == couponOf[i]
           st == orderState[k]
           cur == boundCoupon[k] IN
           IF cur = c THEN
              /\ phase' = SetPhase({i}, "replayed")
              /\ UNCHANGED <<boundCoupon, unlocked>>
           ELSE IF cur # 0 THEN
              /\ phase' = SetPhase({i}, "rejected")
              /\ unlocked' = unlocked \cup {i}
              /\ UNCHANGED boundCoupon
           ELSE IF i \in totalMismatch THEN
              /\ phase' = SetPhase({i}, "rejected")
              /\ unlocked' = IF st \in {"debited", "paid", "cancelled"} THEN unlocked \cup {i} ELSE unlocked
              /\ UNCHANGED boundCoupon
           ELSE IF st \in {"charged", "debited", "paid", "cancelled"} THEN
              /\ phase' = SetPhase({i}, "rejected")
              /\ unlocked' = unlocked \cup {i}
              /\ UNCHANGED boundCoupon
           ELSE IF st = "expired" THEN
              /\ phase' = SetPhase({i}, "rejected")
              /\ UNCHANGED <<boundCoupon, unlocked>>
           ELSE
              /\ MayUpdateSingle(i)
              /\ phase' = SetPhase({i}, "bound")
              /\ boundCoupon' = [boundCoupon EXCEPT ![k] = c]
              /\ UNCHANGED unlocked
    /\ UNCHANGED <<fifo, batches, workerLimit, orderState, uncertain, withdrawn, totalMismatch>>

Advance == \/ \E w \in Workers : Reserve(w)
           \/ \E w \in Workers, n \in 0..1 : Take(w, n)
           \/ \E i \in Tickets : Withdraw(i) \/ Single(i)
           \/ \E w \in Workers, result \in {"ack", "lostAck", "rollback", "fallback"} : Finish(w, result)
Next == (Advance \/ \E k \in Orders : AdvanceOrder(k)) /\ UNCHANGED static
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance /\ UNCHANGED static)

Assigned == UNION {batches[w] : w \in Workers}
OneWriter == /\ Assigned = {i \in Tickets : phase[i] \in {"leader", "claimed"}}
             /\ withdrawn \cap Assigned = {}
             /\ Cardinality({w \in Workers : batches[w] # {}}) <= workerLimit
             /\ \A w \in Workers : Cardinality(batches[w]) <= 2
             /\ \A w, other \in Workers : w # other => batches[w] \cap batches[other] = {}
             /\ \A i \in uncertain : phase[i] = "unknown"
FifoConsistent == /\ Waiting = {fifo[i] : i \in 1..Len(fifo)}
                  /\ Cardinality(Waiting) = Len(fifo)
BindMatchesOrder ==
    \A i \in Tickets : phase[i] \in {"bound", "replayed"} => boundCoupon[Order(i)] = couponOf[i]
GuardedAssignment ==
    [][\A i \in Tickets :
       (phase[i] = "single" /\ phase'[i] = "bound") =>
         (MayUpdateSingle(i) /\ boundCoupon'[Order(i)] = couponOf[i] /\ i \notin unlocked')]_vars
NoBindAfterCharge ==
    [][\A k \in Orders : boundCoupon'[k] # boundCoupon[k] => orderState[k] = "open" /\ boundCoupon[k] = 0]_vars
ImmutableBinding ==
    [][\A k \in Orders : boundCoupon[k] # 0 => boundCoupon'[k] = boundCoupon[k]]_vars
NeverUnlockBoundOrUnknown ==
    \A i \in unlocked : /\ phase[i] = "rejected"
                        /\ i \notin uncertain
                        /\ boundCoupon[Order(i)] # couponOf[i]
DebitedRejectReleasesUnusedLock ==
    [][\A i \in Tickets :
        (phase[i] # "rejected" /\ phase'[i] = "rejected"
         /\ orderState[Order(i)] = "debited" /\ boundCoupon[Order(i)] = 0)
        => i \in unlocked']_vars
Resolves == <>(\A i \in Tickets : phase[i] \in {"bound", "replayed", "rejected", "unknown"})
====
