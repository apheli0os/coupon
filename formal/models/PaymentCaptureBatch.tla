---- MODULE PaymentCaptureBatch ----
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS MaxWorkers, GuardedLimit
DefaultLimit == 16
WideEnabled(sharded, batching, guarded, percent, asynchronous) ==
    ~sharded /\ batching /\ guarded /\ percent = 100 /\ asynchronous
Configured(limit, sharded, batching, guarded, percent, asynchronous) ==
    \/ limit = DefaultLimit
    \/ limit = GuardedLimit /\ WideEnabled(sharded, batching, guarded, percent, asynchronous)
TakeCount(limit, kind, waiting) ==
    LET cap == IF kind = "deferred" THEN limit ELSE DefaultLimit
    IN IF waiting + 1 <= cap THEN waiting + 1 ELSE cap
GuardedReady(limit, requested, marked, inserted) ==
    requested \in 2..limit /\ marked = requested /\ inserted = requested
InitializedLimit(limit, sharded, batching, guarded, percent, asynchronous) ==
    IF Configured(limit, sharded, batching, guarded, percent, asynchronous) THEN limit ELSE 0
WidthSafety ==
    /\ GuardedLimit = 32
    /\ \A limit \in {0, 15, 16, 17, 31, 32, 33}, sharded, batching, guarded, asynchronous \in BOOLEAN, percent \in {0, 99, 100} :
           LET initialized == InitializedLimit(limit, sharded, batching, guarded, percent, asynchronous)
               allowed == limit = 16 \/ (limit = 32 /\ ~sharded /\ batching /\ guarded /\ percent = 100 /\ asynchronous)
           IN /\ (Configured(limit, sharded, batching, guarded, percent, asynchronous) <=> allowed)
              /\ (initialized # 0 <=> allowed)
              /\ (initialized # 0 => initialized = limit)
    /\ \A limit \in {DefaultLimit, GuardedLimit}, kind \in {"legacy", "confirmed", "deferred"}, waiting \in 0..64 :
           LET size == TakeCount(limit, kind, waiting)
               rest == waiting + 1 - size
           IN /\ size \in 1..limit /\ rest \in 0..64
              /\ (size > 16 <=> kind = "deferred" /\ limit = 32 /\ waiting >= 16)
              /\ (rest > 0 => size = (IF kind = "deferred" THEN limit ELSE 16))
    /\ \A limit \in {DefaultLimit, GuardedLimit}, n \in 2..33 :
           \A marked \in {n - 1, n}, inserted \in {0, n - 1, n} :
               GuardedReady(limit, n, marked, inserted) <=> n <= limit /\ marked = n /\ inserted = n
    /\ TakeCount(GuardedLimit, "deferred", 32) = 32
    /\ ~GuardedReady(GuardedLimit, 33, 33, 33)
ASSUME WidthSafety
MerchantCommitWidth(size, singleDatabase, bulk, asynchronous) ==
    IF size = 32 /\ singleDatabase /\ bulk /\ asynchronous THEN 32 ELSE 16
MerchantCommitCanAccount(size, rows, posted, accepted, acknowledged) ==
    /\ rows \in 1..size /\ posted = rows /\ accepted = rows /\ acknowledged = rows
MerchantCommitSafety ==
    \A size \in {16, 32}, singleDatabase, bulk, asynchronous \in BOOLEAN :
        LET cap == MerchantCommitWidth(size, singleDatabase, bulk, asynchronous)
        IN \A rows \in 1..33, posted \in {rows, rows - 1}, inserted \in {rows, rows - 1}, ack \in {rows, rows - 1} :
            MerchantCommitCanAccount(cap, rows, posted, inserted, ack)
              <=> (rows <= 16 \/ (rows <= 32 /\ size = 32 /\ singleDatabase /\ bulk /\ asynchronous))
                  /\ posted = rows /\ inserted = rows /\ ack = rows
ASSUME MerchantCommitSafety

Tickets == 1..3
Orders == 1..2
Workers == 1..MaxWorkers
Order(i) == IF i = 3 THEN 1 ELSE i
Keys(group) == {Order(i) : i \in group}
VARIABLES phase, fifo, batches, workerLimit, charged, debited, published, writes, expired, valid, uncertain, withdrawn, merchant
VARIABLES mode, stale, activeGuard, assist
protocol == <<mode, stale, activeGuard, assist>>
vars == <<phase, fifo, batches, workerLimit, charged, debited, published, writes, expired, valid, uncertain, withdrawn, merchant, protocol>>
NeedsSnapshot(i) == mode[i] \in {"confirmed", "deferred"}
Matches(i) == ~NeedsSnapshot(i) \/ i \notin stale
SameProtocol(group) == \A a, b \in group : mode[a] = mode[b]

ModeSamples == {
    <<[i \in Tickets |-> "legacy"], {}>>,
    <<[i \in Tickets |-> "confirmed"], {}>>,
    <<[i \in Tickets |-> "confirmed"], {2}>>,
    <<[i \in Tickets |-> "deferred"], {}>>,
    <<[i \in Tickets |-> "deferred"], {2}>>,
    <<[i \in Tickets |-> "deferred"], {3}>>,
    <<[i \in Tickets |-> IF i = 3 THEN "legacy" ELSE "confirmed"], {1}>>,
    <<[i \in Tickets |-> IF i = 3 THEN "confirmed" ELSE "deferred"], {}>>
}

Init ==
    /\ phase = [i \in Tickets |-> "waiting"] /\ fifo = <<1, 2, 3>>
    /\ batches = [w \in Workers |-> {}] /\ workerLimit \in Workers
    /\ charged = {} /\ debited = {} /\ published = {} /\ writes = [k \in Orders |-> 0] /\ expired = {}
    /\ valid \in {Tickets, {1, 2}, {1, 3}}
    /\ \E sample \in ModeSamples :
           mode = sample[1] /\ stale = sample[2]
    /\ activeGuard \in IF \E i \in Tickets : mode[i] = "deferred" THEN {TRUE, FALSE} ELSE {TRUE}
    /\ assist \in IF workerLimit = 2 /\ activeGuard /\ mode[1] = "deferred" THEN BOOLEAN ELSE {FALSE}
    /\ uncertain = {} /\ withdrawn = {} /\ merchant = {}

SetPhase(group, state) == [i \in Tickets |-> IF i \in group THEN state ELSE phase[i]]
Waiting == {i \in Tickets : phase[i] = "waiting"}
Busy == {w \in Workers : batches[w] # {}}
FullPrefix == Len(fifo) >= 2 /\ \A i \in 1..2 : mode[fifo[i]] = "deferred"
Reserve(w) ==
    /\ w <= workerLimit /\ batches[w] = {} /\ fifo # <<>>
    /\ ~assist \/ Busy = {} \/ FullPrefix
    /\ LET i == Head(fifo) IN
           /\ fifo' = Tail(fifo)
           /\ batches' = [batches EXCEPT ![w] = {i}]
           /\ phase' = SetPhase({i}, "leader")
    /\ UNCHANGED <<workerLimit, charged, debited, published, writes, expired, valid, uncertain, withdrawn, merchant>>

Take(w, n) ==
    /\ Cardinality(batches[w]) = 1
    /\ \A i \in batches[w] : phase[i] = "leader"
    /\ n \in 0..1 /\ n <= Len(fifo)
    /\ LET group == batches[w] \cup {fifo[i] : i \in 1..n} IN
           /\ SameProtocol(group)
           /\ batches' = [batches EXCEPT ![w] = group]
           /\ fifo' = SubSeq(fifo, n + 1, Len(fifo))
           /\ phase' = SetPhase(group, "claimed")
    /\ UNCHANGED <<workerLimit, charged, debited, published, writes, expired, valid, uncertain, withdrawn, merchant>>

Withdraw(i) ==
    /\ i \in Waiting /\ withdrawn' = withdrawn \cup {i}
    /\ phase' = SetPhase({i}, "single")
    /\ fifo' = SelectSeq(fifo, LAMBDA ticket: ticket # i)
    /\ UNCHANGED <<batches, workerLimit, charged, debited, published, writes, expired, valid, uncertain, merchant>>

Expire(k) ==
    /\ k \notin expired /\ k \notin debited /\ expired' = expired \cup {k}
    /\ UNCHANGED <<phase, fifo, batches, workerLimit, charged, debited, published, writes, valid, uncertain, withdrawn, merchant>>

Eligible(group) ==
    /\ \A i \in group : Matches(i)
    /\ group \subseteq valid /\ Cardinality(Keys(group)) = Cardinality(group)
    /\ Keys(group) \cap (expired \cup charged) = {}

Record(keys, isDeferred) ==
    /\ charged' = charged \cup keys
    /\ debited' = IF isDeferred THEN debited \cup keys ELSE debited
    /\ writes' = [k \in Orders |-> IF k \in keys THEN writes[k] + 1 ELSE writes[k]]

Finish(w, outcome) ==
    /\ LET group == batches[w] IN
           /\ group # {}
           /\ \A i \in group : phase[i] = "claimed"
           /\ LET isDeferred == \E i \in group : mode[i] = "deferred" IN
                  /\ batches' = [batches EXCEPT ![w] = {}]
                  /\ IF outcome = "fallback" THEN
                        /\ ~Eligible(group) /\ phase' = SetPhase(group, "single")
                        /\ UNCHANGED <<charged, debited, published, writes, uncertain>>
                     ELSE
                        /\ IF outcome = "rollback" \/ (isDeferred /\ ~activeGuard) THEN
                              /\ UNCHANGED <<charged, debited, published, writes>>
                              /\ phase' = SetPhase(group, "failed")
                              /\ uncertain' = uncertain \cup group
                           ELSE
                              /\ Eligible(group) /\ Record(Keys(group), isDeferred)
                              /\ IF outcome = "ack" THEN
                                    /\ phase' = SetPhase(group, "success")
                                    /\ published' = IF isDeferred THEN published \cup Keys(group) ELSE published
                                    /\ UNCHANGED uncertain
                                 ELSE
                                    /\ phase' = SetPhase(group, "failed")
                                    /\ uncertain' = uncertain \cup group
                                    /\ UNCHANGED published
    /\ UNCHANGED <<fifo, workerLimit, expired, valid, withdrawn, merchant>>

Single(i) ==
    /\ phase[i] = "single"
    /\ LET isDeferred == mode[i] = "deferred"
           k == Order(i) IN
           IF i \notin valid \/ ~Matches(i) \/ (k \in expired \ charged) \/ (isDeferred /\ k \notin charged /\ ~activeGuard) THEN
              /\ phase' = SetPhase({i}, "failed") /\ UNCHANGED <<charged, debited, published, writes>>
           ELSE
              /\ phase' = SetPhase({i}, "success")
              /\ Record({k} \ charged, isDeferred /\ k \notin charged)
              /\ published' = IF isDeferred /\ k \notin charged THEN published \cup {k} ELSE published
    /\ UNCHANGED <<fifo, batches, workerLimit, expired, valid, uncertain, withdrawn, merchant>>

GuardedRows(group) ==
    {i \in group : i \in valid /\ Matches(i) /\ Order(i) \notin expired \cup charged}

GuardedAttempt(w) ==
    /\ Cardinality(batches[w]) > 1
    /\ \A i \in batches[w] : phase[i] = "claimed" /\ mode[i] = "deferred"

GuardedBatch(w, late, outcome) ==
    /\ GuardedAttempt(w)
    /\ LET group == batches[w]
           marked == Keys(GuardedRows(group))
           inserted == IF activeGuard THEN marked \ late ELSE {}
       IN /\ late \subseteq marked
          /\ IF GuardedReady(GuardedLimit, Cardinality(group), Cardinality(marked), Cardinality(inserted))
                THEN Finish(w, outcome)
                ELSE /\ batches' = [batches EXCEPT ![w] = {}]
                     /\ phase' = SetPhase(group, "single")
                     /\ expired' = expired \cup late
                     /\ UNCHANGED <<charged, debited, published, writes, uncertain,
                                    fifo, workerLimit, valid, withdrawn, merchant>>

GuardedAllOrNone ==
    [][\A w \in Workers :
        GuardedAttempt(w) /\ batches'[w] = {} =>
            LET group == batches[w] IN
                /\ (charged' = charged \/ (Eligible(group) /\ activeGuard
                      /\ charged' = charged \cup Keys(group) /\ debited' = debited \cup Keys(group)))
                /\ ((\E i \in group : phase'[i] = "single") =>
                       (UNCHANGED <<charged, debited, writes, published, uncertain>>
                        /\ \A i \in group : phase'[i] = "single"))
                /\ ((\E i \in group : i \in uncertain') =>
                       (UNCHANGED published /\ \A i \in group : phase'[i] = "failed"))]_vars

GuardedSingle(i) ==
    /\ phase[i] = "single" /\ mode[i] = "deferred" /\ activeGuard
    /\ i \in valid /\ Matches(i) /\ Order(i) \notin charged \cup expired
    /\ phase' = SetPhase({i}, "success")
    /\ Record({Order(i)}, TRUE)
    /\ published' = published \cup {Order(i)}
    /\ UNCHANGED <<fifo, batches, workerLimit, expired, valid, uncertain, withdrawn, merchant>>

GuardedRefinesSingle ==
    [][\A i \in Tickets : GuardedSingle(i) => Single(i)]_vars

Deliver(k) ==
    /\ k \in charged \ merchant
    /\ merchant' = merchant \cup {k}
    /\ debited' = debited \ {k}
    /\ UNCHANGED <<phase, fifo, batches, workerLimit, charged, published, writes, expired, valid, uncertain, withdrawn>>

BulkDeliver ==
    /\ Cardinality(charged \ merchant) = 2
    /\ merchant' = merchant \cup charged
    /\ debited' = {}
    /\ UNCHANGED <<phase, fifo, batches, workerLimit, charged, published, writes, expired, valid, uncertain, withdrawn>>

BulkOnlyFromPending == [][Cardinality(merchant' \ merchant) > 1 =>
    (merchant' \ merchant = charged \ merchant /\ UNCHANGED <<writes, charged>>)]_vars

Advance == \/ \E w \in Workers : Reserve(w)
           \/ \E w \in Workers, late \in SUBSET Orders, outcome \in {"ack", "lostAck", "rollback"} :
                   GuardedBatch(w, late, outcome)
           \/ \E w \in Workers, n \in 0..1 : Take(w, n)
           \/ \E i \in Tickets : Withdraw(i) \/ Single(i) \/ GuardedSingle(i)
           \/ \E w \in Workers, result \in {"ack", "lostAck", "rollback", "fallback"} : Finish(w, result)
Next == (Advance \/ BulkDeliver \/ \E k \in Orders : Expire(k) \/ Deliver(k)) /\ UNCHANGED protocol
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance /\ UNCHANGED protocol)
        /\ (\A k \in Orders : WF_vars(Deliver(k) /\ UNCHANGED protocol))
Assigned == UNION {batches[w] : w \in Workers}
AssistTakesOldest ==
    [][(assist /\ Cardinality(Busy) = 1 /\ Cardinality(Busy') = 2) =>
        (FullPrefix /\ Head(fifo) \in Assigned' /\ fifo' = Tail(fifo))]_vars
SparseCanDrain ==
    (assist /\ Busy = {} /\ Len(fifo) > 0) => ENABLED (Reserve(1) /\ UNCHANGED protocol)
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
                  /\ \A i \in Tickets : (NeedsSnapshot(i) /\ phase[i] = "success") => i \notin stale
                  /\ \A k \in charged : \E i \in valid : Order(i) = k /\ Matches(i)
                                         /\ (phase[i] = "success" \/ i \in uncertain)
DeferredSafety == /\ debited \subseteq (charged \ merchant)
                  /\ (debited # {} => activeGuard)
                  /\ published \subseteq charged
                  /\ (published # {} => activeGuard)
                  /\ debited \cap expired = {}
NoDuplicate == /\ merchant \subseteq charged
               /\ \A k \in Orders : writes[k] = (IF k \in charged THEN 1 ELSE 0)
Resolves == <>(\A i \in Tickets : phase[i] \in {"success", "failed"})
Recovers == \A k \in Orders : (k \in charged) ~> (k \in merchant /\ k \notin debited)
====
