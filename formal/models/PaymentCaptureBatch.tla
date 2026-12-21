---- MODULE PaymentCaptureBatch ----
EXTENDS Naturals, FiniteSets, Sequences

CONSTANT MaxWorkers
Tickets == 1..3
Orders == 1..2
Workers == 1..MaxWorkers
Order(i) == IF i = 3 THEN 1 ELSE i
Keys(group) == {Order(i) : i \in group}
VARIABLES phase, fifo, batches, workerLimit, charged, writes, expired, valid, uncertain, withdrawn, merchant
VARIABLES confirmed, stale
protocol == <<confirmed, stale>>
vars == <<phase, fifo, batches, workerLimit, charged, writes, expired, valid, uncertain, withdrawn, merchant, protocol>>
Matches(i) == i \notin confirmed \/ i \notin stale
SameProtocol(group) == group \subseteq confirmed \/ group \cap confirmed = {}

Init ==
    /\ phase = [i \in Tickets |-> "waiting"] /\ fifo = <<1, 2, 3>>
    /\ batches = [w \in Workers |-> {}] /\ workerLimit \in Workers
    /\ charged = {} /\ writes = [k \in Orders |-> 0] /\ expired = {}
    /\ valid \in {Tickets, {1, 2}, {1, 3}}
    /\ \E sample \in {<<{}, {}>>, <<Tickets, {}>>, <<Tickets, {2}>>, <<Tickets, {3}>>,
                      <<{1, 2}, {1}>>, <<{1, 3}, {}>>} :
           confirmed = sample[1] /\ stale = sample[2]
    /\ uncertain = {} /\ withdrawn = {} /\ merchant = {}

SetPhase(group, state) == [i \in Tickets |-> IF i \in group THEN state ELSE phase[i]]
Waiting == {i \in Tickets : phase[i] = "waiting"}
Reserve(w) ==
    /\ w <= workerLimit /\ batches[w] = {} /\ fifo # <<>>
    /\ LET i == Head(fifo) IN
           /\ fifo' = Tail(fifo)
           /\ batches' = [batches EXCEPT ![w] = {i}]
           /\ phase' = SetPhase({i}, "leader")
    /\ UNCHANGED <<workerLimit, charged, writes, expired, valid, uncertain, withdrawn, merchant>>

Take(w, n) ==
    /\ Cardinality(batches[w]) = 1
    /\ \A i \in batches[w] : phase[i] = "leader"
    /\ n \in 0..1 /\ n <= Len(fifo)
    /\ LET group == batches[w] \cup {fifo[i] : i \in 1..n} IN
           /\ SameProtocol(group)
           /\ batches' = [batches EXCEPT ![w] = group]
           /\ fifo' = SubSeq(fifo, n + 1, Len(fifo))
           /\ phase' = SetPhase(group, "claimed")
    /\ UNCHANGED <<workerLimit, charged, writes, expired, valid, uncertain, withdrawn, merchant>>

Withdraw(i) ==
    /\ i \in Waiting /\ withdrawn' = withdrawn \cup {i}
    /\ phase' = SetPhase({i}, "single")
    /\ fifo' = SelectSeq(fifo, LAMBDA ticket: ticket # i)
    /\ UNCHANGED <<batches, workerLimit, charged, writes, expired, valid, uncertain, merchant>>

Expire(k) ==
    /\ k \notin expired /\ expired' = expired \cup {k}
    /\ UNCHANGED <<phase, fifo, batches, workerLimit, charged, writes, valid, uncertain, withdrawn, merchant>>

Eligible(group) ==
    /\ \A i \in group : Matches(i)
    /\ group \subseteq valid /\ Cardinality(Keys(group)) = Cardinality(group)
    /\ Keys(group) \cap (expired \cup charged) = {}

Record(keys) ==
    /\ charged' = charged \cup keys
    /\ writes' = [k \in Orders |-> IF k \in keys THEN writes[k] + 1 ELSE writes[k]]

Finish(w, outcome) ==
    /\ LET group == batches[w] IN
           /\ group # {}
           /\ \A i \in group : phase[i] = "claimed"
           /\ batches' = [batches EXCEPT ![w] = {}]
           /\ IF outcome = "fallback" THEN
                 /\ ~Eligible(group) /\ phase' = SetPhase(group, "single")
                 /\ UNCHANGED <<charged, writes, uncertain>>
              ELSE
                 /\ IF outcome = "rollback" THEN UNCHANGED <<charged, writes>>
                    ELSE /\ Eligible(group) /\ Record(Keys(group))
                 /\ IF outcome = "ack" THEN
                       /\ phase' = SetPhase(group, "success") /\ UNCHANGED uncertain
                    ELSE
                       /\ phase' = SetPhase(group, "failed") /\ uncertain' = uncertain \cup group
    /\ UNCHANGED <<fifo, workerLimit, expired, valid, withdrawn, merchant>>

Single(i) ==
    /\ phase[i] = "single"
    /\ IF i \notin valid \/ ~Matches(i) \/ (Order(i) \in expired \ charged) THEN
          /\ phase' = SetPhase({i}, "failed") /\ UNCHANGED <<charged, writes>>
       ELSE
          /\ phase' = SetPhase({i}, "success") /\ Record({Order(i)} \ charged)
    /\ UNCHANGED <<fifo, batches, workerLimit, expired, valid, uncertain, withdrawn, merchant>>

Deliver(k) ==
    /\ k \in charged \ merchant /\ merchant' = merchant \cup {k}
    /\ UNCHANGED <<phase, fifo, batches, workerLimit, charged, writes, expired, valid, uncertain, withdrawn>>

Advance == \/ \E w \in Workers : Reserve(w)
           \/ \E w \in Workers, n \in 0..1 : Take(w, n)
           \/ \E i \in Tickets : Withdraw(i) \/ Single(i)
           \/ \E w \in Workers, result \in {"ack", "lostAck", "rollback", "fallback"} : Finish(w, result)
Next == (Advance \/ \E k \in Orders : Expire(k) \/ Deliver(k)) /\ UNCHANGED protocol
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance /\ UNCHANGED protocol)
        /\ (\A k \in Orders : WF_vars(Deliver(k) /\ UNCHANGED protocol))
Assigned == UNION {batches[w] : w \in Workers}
OneWriter == /\ Assigned = {i \in Tickets : phase[i] \in {"leader", "claimed"}}
             /\ withdrawn \cap Assigned = {}
             /\ Cardinality({w \in Workers : batches[w] # {}}) <= workerLimit
             /\ \A w \in Workers : Cardinality(batches[w]) <= 2
             /\ \A w, other \in Workers : w # other => batches[w] \cap batches[other] = {}
             /\ \A i \in uncertain : phase[i] = "failed"
FifoConsistent == /\ Waiting = {fifo[i] : i \in 1..Len(fifo)}
                  /\ Cardinality(Waiting) = Len(fifo)
OwnedSuccess == \A i \in Tickets : phase[i] = "success" => i \in valid /\ Order(i) \in charged
SnapshotSafety == /\ \A w \in Workers : SameProtocol(batches[w])
                  /\ \A i \in confirmed : phase[i] = "success" => i \notin stale
                  /\ \A k \in charged : \E i \in valid : Order(i) = k /\ Matches(i)
                                         /\ (phase[i] = "success" \/ i \in uncertain)
NoDuplicate == /\ merchant \subseteq charged
               /\ \A k \in Orders : writes[k] = (IF k \in charged THEN 1 ELSE 0)
Resolves == <>(\A i \in Tickets : phase[i] \in {"success", "failed"})
Recovers == \A k \in Orders : (k \in charged) ~> (k \in merchant)
====
