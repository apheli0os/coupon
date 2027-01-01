---- MODULE CouponIssueCommit ----
EXTENDS Naturals, FiniteSets

CONSTANTS Capacity, PerBuyer
Keys == 1..4
Buyers == 1..2
Ids == 1..4
Buyer(k) == IF k <= 3 THEN 1 ELSE 2

VARIABLES stock, hold, tx, issuer, pending, wallet, evicted, credited, received, done, inFlight
vars == <<stock, hold, tx, issuer, pending, wallet, evicted, credited, received, done, inFlight>>

Used(m) == {k \in Keys : m[k] # 0}
Issued == Used(issuer)
Receipt(k, buyer) == IF k \in Issued /\ Buyer(k) = buyer
    THEN [id |-> issuer[k], delivered |-> issuer[k] \notin pending]
    ELSE [id |-> 0, delivered |-> FALSE]
WalletReceipt(grant, committed, owned, finalRefusal) ==
    IF committed /\ owned THEN "DELIVERED"
    ELSE IF grant /\ owned THEN "PENDING"
    ELSE IF finalRefusal /\ ~grant /\ ~committed THEN "REJECTED"
    ELSE "UNKNOWN"
WalletReceiptAuthority ==
    \A grant, committed, owned, finalRefusal \in BOOLEAN :
        LET result == WalletReceipt(grant, committed, owned, finalRefusal)
        IN /\ (result = "DELIVERED" <=> committed /\ owned)
           /\ (result = "PENDING" => grant /\ owned)
           /\ (result = "REJECTED" => ~grant /\ ~committed)
           /\ (~owned => result \notin {"DELIVERED", "PENDING"})
DirectBatchValid(rows) ==
    /\ Cardinality(rows) <= Capacity
    /\ \A buyer \in Buyers : Cardinality({k \in rows : Buyer(k) = buyer}) <= PerBuyer
DirectWrite(old, selected, written) ==
    IF selected = written /\ DirectBatchValid(old \cup selected)
    THEN [rows |-> old \cup selected, debit |-> Cardinality(selected \ old)]
    ELSE [rows |-> old, debit |-> 0]
DirectWriteAtomic ==
    \A old, selected \in SUBSET Keys : \A written \in SUBSET selected :
        LET effect == DirectWrite(old, selected, written)
        IN /\ Cardinality(effect.rows) = Cardinality(old) + effect.debit
           /\ (written # selected => effect.rows = old)
           /\ (DirectBatchValid(old) => DirectBatchValid(effect.rows))
           /\ (written = selected => DirectWrite(effect.rows, selected, selected).debit = 0)
ASSUME DirectWriteAtomic
Held == Used(hold)
Occupied == Issued \cup Held
ForBuyer(k) == {j \in Occupied : Buyer(k) = Buyer(j)}
ById(m) == {m[k] : k \in Used(m)}
FreeId(i) == i \notin (ById(issuer) \cup ById(hold) \cup inFlight)
Admission(k) == [original |-> issuer[k],
                 remaining |-> Capacity - received - Cardinality(pending),
                 lastOrdinal |-> Cardinality({j \in Issued : Buyer(j) = Buyer(k)})]

Init ==
  /\ stock = Capacity
  /\ hold = [k \in Keys |-> 0] /\ tx = {}
  /\ issuer = [k \in Keys |-> 0] /\ pending = {}
  /\ wallet = {} /\ evicted = {} /\ credited = {} /\ received = 0 /\ done = {}
  /\ inFlight = {}

CanBind(k,expected) ==
  IF expected = 0 THEN k \notin Held /\ stock > 0 /\ Cardinality(ForBuyer(k)) < PerBuyer
  ELSE hold[k] = expected

CanAuthorize(k,previous) ==
  /\ k \notin tx /\ hold[k] = previous
  /\ previous \notin ById(issuer)

Reserve(k,i) ==
  /\ k \notin tx /\ Admission(k).original = 0 /\ FreeId(i)
  /\ Admission(k).remaining > Cardinality(tx)
  /\ Admission(k).lastOrdinal + Cardinality({j \in tx : Buyer(j) = Buyer(k)}) < PerBuyer
  /\ (CanBind(k,0) \/ (k \in Held /\ CanAuthorize(k,hold[k]) /\ CanBind(k,hold[k])))
  /\ stock' = IF k \in Held THEN stock ELSE stock - 1
  /\ tx' = tx \cup {k} /\ hold' = [hold EXCEPT ![k] = i]
  /\ UNCHANGED <<issuer, pending, wallet, evicted, credited, received, done, inFlight>>

BoundIssuerRows(rows) ==
  IF rows = tx THEN [k \in Keys |-> IF k \in rows THEN hold[k] ELSE issuer[k]]
  ELSE issuer

PreparedLedgerAtomic ==
  /\ \A subset \in SUBSET tx : subset # tx => BoundIssuerRows(subset) = issuer
  /\ \A k \in Keys : BoundIssuerRows(tx)[k] = (IF k \in tx THEN hold[k] ELSE issuer[k])
  /\ \A k \in Issued : BoundIssuerRows(tx)[k] = issuer[k]

IssuerCommit ==
  /\ tx # {}
  /\ issuer' = BoundIssuerRows(tx)
  /\ pending' = pending \cup {hold[k] : k \in tx} /\ tx' = {}
  /\ UNCHANGED <<stock, hold, wallet, evicted, credited, received, done, inFlight>>

IssuerRollback ==
  /\ tx # {} /\ tx' = {}
  /\ UNCHANGED <<stock, hold, issuer, pending, wallet, evicted, credited, received, done, inFlight>>

UndoOrphan(k) ==
  /\ tx = {} /\ k \in Held \ Issued
  /\ stock' = stock + 1 /\ hold' = [hold EXCEPT ![k] = 0]
  /\ UNCHANGED <<tx, issuer, pending, wallet, evicted, credited, received, done, inFlight>>

Dispatch(i) ==
  /\ i \in ById(issuer)
  /\ inFlight' = inFlight \cup {i}
  /\ UNCHANGED <<stock, hold, tx, issuer, pending, wallet, evicted, credited, received, done>>

CanUseCreated(k, id, owner, alreadySent) ==
  /\ ~alreadySent /\ owner = k /\ k \in Issued
  /\ id = issuer[k] /\ id \in pending
FirstSendRecoverable ==
  \A id \in ById(issuer) : id \in pending \/ (id \in credited /\ id \in wallet)
CommittedFirstSend ==
  /\ FirstSendRecoverable
  /\ \A k \in Keys :
       /\ CanUseCreated(k, issuer[k], k, FALSE) = (k \in Issued /\ issuer[k] \in pending)
       /\ ~CanUseCreated(k, issuer[k], k, TRUE)
       /\ \A other \in Keys \ {k} : ~CanUseCreated(k, issuer[k], other, FALSE)
  /\ \A k \in tx : ~CanUseCreated(k, hold[k], k, FALSE)

BlockFor(k) == Buyer(k) % 2
Route(k, span) == BlockFor(k) * span + ((Buyer(k) \div 2) % span)
Partition(k, span, metadata) == IF metadata = 2 * span THEN Route(k, span) ELSE "default"
ASSUME \A k \in Keys, span \in {1, 4}, metadata \in {0, 2, 8} :
  LET p == Partition(k, span, metadata)
  IN IF metadata = 2 * span
     THEN p \in 0..(metadata - 1) /\ p \div span = BlockFor(k)
     ELSE p = "default"

BucketDispatch(k) ==
  /\ k \in Issued
  /\ Dispatch(issuer[k])

RoutingPreservesCommit == [][
    (\E k \in Keys : BucketDispatch(k)) =>
        /\ UNCHANGED <<issuer, pending, credited, received, wallet>>
        /\ inFlight' \ inFlight \subseteq ById(issuer)
]_vars

ExpediteDispatch(i) ==
  /\ i \in pending
  /\ inFlight' = inFlight \cup {i}
  /\ UNCHANGED <<stock, hold, tx, issuer, pending, wallet, evicted, credited, received, done>>

CommitWallet(i) ==
  /\ i \in pending /\ i \in inFlight
  /\ wallet' = wallet \cup {i}
  /\ UNCHANGED <<stock, hold, tx, issuer, pending, evicted, credited, received, done, inFlight>>

DeliveryRead(group) == {issuer[k] : k \in {key \in Issued : issuer[key] \in group}}
DeliveryAuthorization(group, matches) ==
  IF matches /\ DeliveryRead(group) = group THEN group \cap pending ELSE {}
DeliveryRequiresProof ==
  /\ DeliveryRead(inFlight) = inFlight
  /\ DeliveryAuthorization(inFlight, TRUE) = inFlight \cap pending
  /\ DeliveryAuthorization(inFlight, FALSE) = {}
  /\ \A i \in Ids \ ById(issuer) : DeliveryAuthorization(inFlight \cup {i}, TRUE) = {}
WrittenSubset(group) == (group \cap pending) \ wallet
WalletReadback(group, rows, conflict) ==
  IF ~conflict /\ group \cap pending \subseteq (wallet \cup rows) THEN wallet \cup rows ELSE wallet

WalletShard(group, db) == {i \in group : i % 2 = db}
ShardReadback(group, db, matches) ==
  LET part == WalletShard(group, db)
  IN WalletReadback(part, WrittenSubset(part), ~matches)

CommitFetchedGroup(group) ==
  /\ group \subseteq inFlight
  /\ Cardinality(group) > 1
  /\ group \cap pending # {}
  /\ wallet' = WalletReadback(group, WrittenSubset(group), FALSE)
  /\ UNCHANGED <<stock, hold, tx, issuer, pending, evicted, credited, received, done, inFlight>>

FetchWindow(group, enoughBytes, deadline) ==
  IF enoughBytes \/ deadline THEN group ELSE {}
WalletReadbackSafety ==
  \A group \in SUBSET inFlight :
    LET rows == WrittenSubset(group)
    IN /\ FetchWindow(group, FALSE, FALSE) = {}
       /\ FetchWindow(group, TRUE, FALSE) = group
       /\ FetchWindow(group, FALSE, TRUE) = group
       /\ WalletReadback(FetchWindow(group, FALSE, TRUE), rows, FALSE) =
          WalletReadback(FetchWindow(group, TRUE, FALSE), rows, FALSE)
       /\ WalletReadback(group, rows, FALSE) = wallet \cup (group \cap pending)
       /\ WalletReadback(group, rows, TRUE) = wallet
       /\ ShardReadback(group, 0, TRUE) \cup ShardReadback(group, 1, TRUE) =
          WalletReadback(group, rows, FALSE)
       /\ \A db \in 0..1 :
            /\ ShardReadback(group, db, FALSE) = wallet
            /\ ShardReadback(group, db, TRUE) \ wallet = WalletShard(rows, db)
       /\ \A partial \in SUBSET rows :
            partial # rows => WalletReadback(group, partial, FALSE) = wallet

ForgetAttempt(i) ==
  /\ i \in inFlight /\ inFlight' = inFlight \ {i}
  /\ UNCHANGED <<stock, hold, tx, issuer, pending, wallet, evicted, credited, received, done>>

EvictWalletGroup(rows) ==
  /\ rows \subseteq wallet /\ rows \ evicted # {}
  /\ evicted' = evicted \cup rows
  /\ UNCHANGED <<stock, hold, tx, issuer, pending, wallet, credited, received, done, inFlight>>

EvictIndex(i) == EvictWalletGroup({i})

ConfirmGroup(rows) ==
  /\ rows \subseteq evicted /\ rows \cap pending # {}
  /\ pending' = pending \ rows
  /\ credited' = credited \cup rows
  /\ received' = received + Cardinality(rows \cap pending)
  /\ UNCHANGED <<stock, hold, tx, issuer, wallet, evicted, done, inFlight>>

Confirm(i) == ConfirmGroup({i})

ConfirmShard(b) ==
  LET keys == {k \in Issued : Buyer(k) = b}
      shard == {issuer[k] : k \in keys}
  IN ConfirmGroup(evicted \cap shard)

BoundConfirmation(rows, due) ==
  LET changed == rows \cap pending \cap due
  IN IF changed = rows THEN <<received + Cardinality(rows), pending \ rows>> ELSE <<received, pending>>

BoundConfirmationAtomic ==
  \A rows \in SUBSET evicted :
    LET allDue == BoundConfirmation(rows, rows)
    IN /\ (rows \subseteq pending => allDue = <<received + Cardinality(rows), pending \ rows>>)
       /\ (~(rows \subseteq pending) => allDue = <<received, pending>>)
       /\ \A i \in rows : BoundConfirmation(rows, rows \ {i}) = <<received, pending>>

CoalescedConfirmCommit ==
  LET batch == evicted \cap pending
  IN /\ Cardinality(batch) >= 2
     /\ pending' = BoundConfirmation(batch, batch)[2]
     /\ credited' = credited \cup batch
     /\ received' = BoundConfirmation(batch, batch)[1]
     /\ UNCHANGED <<stock, hold, tx, issuer, wallet, evicted, done, inFlight>>

CoalescedConfirmPartialSplit ==
  /\ Cardinality(evicted) >= 2
  /\ evicted \cap credited # {}
  /\ evicted \cap pending # {}
  /\ UNCHANGED vars

DeferredConfirmation(batch) ==
  /\ batch \subseteq evicted /\ batch \cap pending # {}
  /\ inFlight' = inFlight \ batch
  /\ UNCHANGED <<stock, hold, tx, issuer, pending, wallet, evicted, credited, received, done>>

BatchReservePrecheckFail ==
  /\ tx = {}
  /\ UNCHANGED vars

Finish(k) ==
  /\ k \in Held /\ issuer[k] \in credited
  /\ hold' = [hold EXCEPT ![k] = 0]
  /\ done' = done \cup {issuer[k]}
  /\ UNCHANGED <<stock, tx, issuer, pending, wallet, evicted, credited, received, inFlight>>

RejectionReasons == {"sentinel", "queueFull", "queueTimeout"}

RejectBeforeReservation(reason) ==
  /\ reason \in RejectionReasons
  /\ UNCHANGED vars

Next ==
  \/ \E rows \in SUBSET (wallet \ evicted) : Cardinality(rows) > 1 /\ EvictWalletGroup(rows)
  \/ \E k \in Keys, i \in Ids : Reserve(k,i)
  \/ BatchReservePrecheckFail
  \/ \E reason \in RejectionReasons : RejectBeforeReservation(reason)
  \/ IssuerCommit \/ IssuerRollback
  \/ \E k \in Keys : UndoOrphan(k) \/ Finish(k) \/ BucketDispatch(k)
  \/ \E b \in Buyers : ConfirmShard(b)
  \/ \E group \in SUBSET inFlight : CommitFetchedGroup(group)
  \/ CoalescedConfirmCommit \/ CoalescedConfirmPartialSplit
  \/ DeferredConfirmation(evicted \cap pending)
  \/ \E i \in Ids : Dispatch(i) \/ ExpediteDispatch(i) \/ CommitWallet(i) \/ EvictIndex(i) \/ ForgetAttempt(i) \/ Confirm(i)

Spec == Init /\ [][Next]_vars
        /\ \A i \in Ids : WF_vars(Dispatch(i)) /\ SF_vars(CommitWallet(i)) /\ WF_vars(EvictIndex(i)) /\ WF_vars(Confirm(i))
        /\ \A k \in Keys : WF_vars(Finish(k))

OneIdentity == Cardinality(ById(issuer)) = Cardinality(Issued)
UncommittedIsPrivate == /\ tx \subseteq (Held \ Issued)
                        /\ {hold[k] : k \in tx} \cap ById(issuer) = {}
                        /\ Cardinality(tx) + Cardinality(Issued) <= Capacity
IdentityImmutable == [][\A k \in Keys : issuer[k] # 0 => issuer'[k] = issuer[k]]_vars
CapacityConserved == stock + Cardinality(Occupied) = Capacity
PersonalLimit == \A k \in Keys : Cardinality(ForBuyer(k)) <= PerBuyer
VerifiedAfterPreflight(k) ==
    IF Admission(k).lastOrdinal = 0 THEN 0 ELSE Admission(k).original
QuotaMatchesIssuer == \A k \in Keys :
    /\ Admission(k).remaining + Cardinality(Issued) = Capacity
    /\ Admission(k).lastOrdinal <= Cardinality(ForBuyer(k))
    /\ VerifiedAfterPreflight(k) = issuer[k]
    /\ (Admission(k).original # 0) = (k \in Issued)
NoDuplicateDebit == \A k \in Held \cap Issued : issuer[k] = hold[k]
ReceiptMatchesCommit == \A k \in Keys, buyer \in Buyers :
    LET r == Receipt(k, buyer)
    IN /\ (r.id # 0) = (k \in Issued /\ Buyer(k) = buyer)
       /\ (r.delivered = (r.id \in credited))
       /\ (r.delivered => r.id \in wallet /\ r.id \in evicted)
LateReserveRejected == \A k \in Keys :
    /\ (k \in Held => ~CanBind(k,0))
    /\ \A previous \in Ids \ {hold[k]} : ~CanBind(k,previous)
    /\ (k \in Held \cap Issued => ~CanAuthorize(k,hold[k]))
Accounting == /\ done \subseteq credited /\ credited \subseteq evicted /\ evicted \subseteq wallet /\ wallet \subseteq ById(issuer)
              /\ pending = ById(issuer) \ credited
              /\ received = Cardinality(credited)
              /\ received + Cardinality(pending) = Cardinality(Issued)
CompletionHistory == [][
    /\ ById(issuer) \subseteq ById(issuer')
    /\ (ById(issuer') \ ById(issuer)) \subseteq pending'
    /\ done \subseteq done'
]_vars
EventuallyDelivered == []<>(ById(issuer) = done)
RejectionPreservesExistingWork ==
  \A reason \in RejectionReasons : ENABLED RejectBeforeReservation(reason)
PostCommitSignal == [][
    \A i \in credited' \ credited :
       /\ i \in wallet /\ i \in evicted
       /\ i \notin pending'
       /\ \E k \in Issued : issuer[k] = i /\ issuer'[k] = i
]_vars
BatchPreservesOwnership ==
  [][wallet' # wallet =>
     /\ (wallet' \ wallet) \subseteq (inFlight \cap pending)
     /\ UNCHANGED <<received, credited, issuer>>]_vars
TemplateUpperBoundHolds == stock <= Capacity - received

SnapshotClock(year, nanos) ==
  IF year \in 1..9999 /\ nanos = 0 THEN <<year % 10000, 0>> ELSE <<year, nanos>>
ASSUME \A year \in {0, 1, 9999, 10000}, nanos \in {0, 1, 456000000} :
    SnapshotClock(year, nanos) = <<year, nanos>>

SnapshotAuthorization(key, decoded, buyer) ==
  IF key \in Issued /\ decoded = issuer[key] /\ buyer = Buyer(key)
  THEN DeliveryAuthorization({decoded}, TRUE)
  ELSE {}
SnapshotIdentity ==
  \A key \in Keys, decoded \in Ids \cup {0}, buyer \in Buyers :
    LET approved == SnapshotAuthorization(key, decoded, buyer)
    IN /\ (decoded # issuer[key] \/ buyer # Buyer(key) \/ decoded = 0) => approved = {}
       /\ approved \subseteq pending
       /\ approved # {} => Receipt(key, buyer).id = decoded
====
