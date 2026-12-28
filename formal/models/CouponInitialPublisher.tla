---- MODULE CouponInitialPublisher ----
EXTENDS Naturals, FiniteSets, Sequences
CONSTANT Capacity
Ids == 1..3
VARIABLES ledger, queued, worker, closing, sent, pending, wallet, attempts, buffered
vars == <<ledger, queued, worker, closing, sent, pending, wallet, attempts, buffered>>
Members(q) == {q[i] : i \in DOMAIN q}

Init == /\ ledger = {} /\ queued = <<>> /\ worker = 0 /\ closing = FALSE
        /\ sent = {} /\ pending = {} /\ wallet = {} /\ buffered = {}
        /\ attempts = [i \in Ids |-> 0]

Commit(i) == /\ i \notin ledger /\ ledger' = ledger \cup {i}
             /\ pending' = pending \cup {i}
             /\ UNCHANGED <<queued, worker, closing, sent, wallet, attempts, buffered>>

Offer(i) ==
  \/ /\ sent' = sent \cup {i} /\ UNCHANGED buffered
  \/ /\ buffered' \in {buffered, buffered \cup {i}} /\ UNCHANGED sent

Flush(batch) ==
  /\ batch # {} /\ batch \subseteq buffered
  /\ buffered' = buffered \ batch
  /\ sent' = sent \cup batch
  /\ UNCHANGED <<ledger, queued, worker, closing, pending, wallet, attempts>>

First(i) ==
  /\ i \in ledger /\ attempts[i] = 0
  /\ attempts' = [attempts EXCEPT ![i] = 1]
  /\ IF closing \/ Len(queued) = Capacity
        THEN /\ Offer(i) /\ UNCHANGED queued
        ELSE /\ queued' = Append(queued, i) /\ UNCHANGED <<sent, buffered>>
  /\ UNCHANGED <<ledger, worker, closing, pending, wallet>>

Start == /\ queued # <<>> /\ worker = 0
         /\ worker' = Head(queued) /\ queued' = Tail(queued)
         /\ UNCHANGED <<ledger, closing, sent, pending, wallet, attempts, buffered>>

Send == /\ worker # 0 /\ worker' = 0
        /\ Offer(worker)
        /\ UNCHANGED <<ledger, queued, closing, pending, wallet, attempts>>

Close == /\ ~closing /\ closing' = TRUE
         /\ UNCHANGED <<ledger, queued, worker, sent, pending, wallet, attempts, buffered>>

Loss == /\ closing' = TRUE /\ worker' = 0 /\ queued' = <<>>
        /\ buffered' = {}
        /\ UNCHANGED <<ledger, sent, pending, wallet, attempts>>

Recover(i) == /\ i \in pending /\ sent' = sent \cup {i}
              /\ UNCHANGED <<ledger, queued, worker, closing, pending, wallet, attempts, buffered>>

Deliver(i) == /\ i \in sent /\ wallet' = wallet \cup {i}
              /\ pending' = pending \ {i}
              /\ UNCHANGED <<ledger, queued, worker, closing, sent, attempts, buffered>>

ReceiveBatch(group) ==
  /\ group \subseteq sent /\ Cardinality(group) > 1
  /\ wallet' = wallet \cup group
  /\ pending' = pending \ group
  /\ UNCHANGED <<ledger, queued, worker, closing, sent, attempts, buffered>>

BatchPreservesIdentity == [][
  wallet' # wallet =>
    /\ (wallet' \ wallet) \subseteq (sent \cap pending)
    /\ pending' = pending \ (wallet' \ wallet)
    /\ UNCHANGED <<ledger, attempts>>
]_vars

Next == Start \/ Send \/ Close \/ Loss \/
        (\E batch \in SUBSET buffered : Flush(batch)) \/
        (\E group \in SUBSET sent : ReceiveBatch(group)) \/
        (\E i \in Ids : Commit(i) \/ First(i) \/ Recover(i) \/ Deliver(i))

Spec == Init /\ [][Next]_vars /\ (\A i \in Ids : WF_vars(Recover(i)) /\ WF_vars(Deliver(i)))
Bounded == Len(queued) <= Capacity /\ Cardinality(Members(queued)) = Len(queued)
BufferedSource == /\ buffered \subseteq ledger
                  /\ \A i \in buffered : attempts[i] = 1
                  /\ worker \notin buffered /\ Members(queued) \cap buffered = {}
Source == sent \subseteq ledger /\ Members(queued) \subseteq ledger /\ worker \in ledger \cup {0}
NoLostReceipt == ledger = pending \cup wallet /\ pending \cap wallet = {}
OneCreator == /\ \A i \in Ids : attempts[i] \in 0..1 /\ (attempts[i] = 1 => i \in ledger)
              /\ worker \notin Members(queued)
NoPrematureCredit == wallet \subseteq sent
ConfirmedAfterRecovery == \A i \in Ids : (i \in ledger) ~> (i \in wallet)
====
