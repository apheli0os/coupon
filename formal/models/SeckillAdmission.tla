---- MODULE SeckillAdmission ----
EXTENDS Naturals, FiniteSets
CONSTANTS Requests, OrderIds, Total
VARIABLES mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged, lastReply, soldOut, delivery, lastBlocked
vars == <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged, lastReply, soldOut, delivery, lastBlocked>>

None == [id |-> 0, state |-> "NONE"]
NoStage == [key |-> 0, ids |-> [k \in {} |-> 0], exhausted |-> {}, op |-> "NONE"]
Reply(key, value) == [key |-> key, id |-> value.id, state |-> value.state]
Projection(sequence, stock) == [kind |-> "SQL", revision |-> sequence, remaining |-> stock]
SqlAdmission == mode \in {"SQL", "SQL_LEGACY"}
Issued == {k \in Requests : receipt[k] # None}
SqlReceipt(k) == IF receipt[k].state = "DURABLY_ACCEPTED" THEN receipt[k] ELSE None
LegacyReceipt(k) == IF receipt[k].state = "PROVISIONAL" THEN receipt[k] ELSE None
PreLockLegacyReceipts == [k \in Requests |-> LegacyReceipt(k)]
BatchReceipt(k) ==
  IF SqlReceipt(k) # None THEN SqlReceipt(k) ELSE PreLockLegacyReceipts[k]
FallbackReceipt(k) ==
  IF SqlReceipt(k) # None THEN SqlReceipt(k) ELSE LegacyReceipt(k)
Unused(id) == \A k \in Issued : receipt[k].id # id
CanReserve(k, id) == k \notin Issued /\ Unused(id) /\ remaining > 0
SafeProjection == mirror.kind \in {"SQL", "MISSING"}
LegacyWritesFenced == SqlAdmission /\ mirror.kind = "SQL"

Init ==
  /\ mode \in {"REDIS", "SQL"}
  /\ receipt = [k \in Requests |-> None]
  /\ active = {} /\ pending = {} /\ orders = {} /\ released = {}
  /\ remaining = Total /\ revision = 0
  /\ mirror = Projection(0, Total)
  /\ staged = NoStage /\ lastReply = Reply(0, None) /\ soldOut = {}
  /\ delivery = [published |-> {}, batch |-> {}, isolating |-> FALSE]
  /\ lastBlocked = 0

Reserve(k, id) ==
  /\ mode = "REDIS" /\ CanReserve(k, id)
  /\ receipt' = [receipt EXCEPT ![k] = [id |-> id, state |-> "PROVISIONAL"]]
  /\ active' = active \cup {k} /\ pending' = pending \cup {k}
  /\ remaining' = remaining - 1 /\ lastReply' = Reply(k, receipt'[k])
  /\ UNCHANGED <<mode, orders, released, revision, mirror, staged, soldOut, delivery, lastBlocked>>

ReturnStock(k) ==
  /\ active' = active \ {k} /\ released' = released \cup {k}
  /\ pending' = pending \ {k} /\ remaining' = remaining + 1 /\ soldOut' = {}
  /\ delivery' = [delivery EXCEPT !.published = @ \ {k}]

Expire(k) ==
  /\ mode = "REDIS" /\ k \in active \ orders
  /\ ReturnStock(k)
  /\ UNCHANGED <<mode, receipt, orders, revision, mirror, staged, lastReply, lastBlocked>>

Cutover ==
  /\ mode = "REDIS" /\ pending = {}
  /\ mode' = "SQL_LEGACY"
  /\ mirror' = Projection(revision, remaining)
  /\ UNCHANGED <<receipt, active, pending, orders, released, remaining, revision, staged, lastReply, soldOut, delivery, lastBlocked>>

CandidateBatch(S) == 1 <= Cardinality(S) /\ Cardinality(S) <= remaining
EligibleBatch(S, ids) ==
  /\ CandidateBatch(S)
  /\ \A k \in S : BatchReceipt(k) = None /\ Unused(ids[k])
  /\ \A a, b \in S : a # b => ids[a] # ids[b]

CanStagePurchase == LegacyWritesFenced /\ staged = NoStage
StagePurchase(S, ids, exhausted) ==
  /\ CanStagePurchase /\ EligibleBatch(S, ids)
  /\ exhausted \subseteq {k \in Requests \ S : BatchReceipt(k) = None}
  /\ exhausted # {} => Cardinality(S) = remaining
  /\ staged' = [key |-> 0, ids |-> ids, exhausted |-> exhausted, op |-> "PURCHASE"]
  /\ mirror' = Projection(revision + 1, remaining - Cardinality(S))
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, lastReply, soldOut, delivery, lastBlocked>>

RepairMissingProjection ==
  /\ SqlAdmission /\ staged = NoStage /\ mirror.kind = "MISSING"
  /\ mirror' = Projection(revision, remaining)
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, staged, lastReply, soldOut, delivery, lastBlocked>>

CommitPurchase ==
  /\ staged.op = "PURCHASE"
  /\ LET S == DOMAIN staged.ids IN
       /\ active' = active \cup S /\ pending' = pending \cup S
       /\ receipt' = [k \in Requests |-> IF k \in S
                       THEN [id |-> staged.ids[k], state |-> "DURABLY_ACCEPTED"] ELSE receipt[k]]
       /\ \E k \in S : lastReply' = Reply(k, receipt'[k])
       /\ remaining' = remaining - Cardinality(S) /\ soldOut' = soldOut \cup staged.exhausted
  /\ revision' = revision + 1 /\ staged' = NoStage
  /\ UNCHANGED <<mode, orders, released, mirror, delivery, lastBlocked>>

StageRelease(k) ==
  /\ SqlAdmission /\ staged = NoStage /\ k \in active \cap orders
  /\ staged' = [key |-> k, ids |-> NoStage.ids, exhausted |-> {}, op |-> "RELEASE"]
  /\ mirror' = IF SafeProjection THEN Projection(revision + 1, remaining + 1) ELSE mirror
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, lastReply, soldOut, delivery, lastBlocked>>

CommitRelease ==
  /\ staged.op = "RELEASE"
  /\ ReturnStock(staged.key)
  /\ revision' = revision + 1 /\ staged' = NoStage
  /\ UNCHANGED <<mode, receipt, orders, mirror, lastReply, lastBlocked>>

Abort ==
  /\ staged # NoStage /\ staged' = NoStage
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, lastReply, soldOut, delivery, lastBlocked>>

Promote ==
  /\ SqlAdmission
  /\ \E sequence \in 0..revision, stock \in 0..Total :
       mirror' \in {Projection(sequence, stock),
                     [kind |-> "MISSING", revision |-> 0, remaining |-> 0],
                     [kind |-> "BLOCKED", revision |-> 0, remaining |-> 0]}
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, staged, lastReply, soldOut, delivery, lastBlocked>>

CreateLegacy(k) ==
  /\ mode = "REDIS" /\ k \in pending \cap active
  /\ orders' = orders \cup {k}
  /\ UNCHANGED <<mode, receipt, active, pending, released, remaining, revision, mirror, staged, lastReply, soldOut, delivery, lastBlocked>>

Publish(k) ==
  /\ SqlAdmission /\ k \in pending \ delivery.published
  /\ delivery' = [delivery EXCEPT !.published = @ \cup {k}]
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged, lastReply, soldOut, lastBlocked>>

FetchBatch(S) ==
  /\ delivery.batch = {} /\ S # {} /\ S \subseteq delivery.published
  /\ delivery' = [delivery EXCEPT !.batch = S]
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged, lastReply, soldOut, lastBlocked>>

PersistBatch(S) ==
  /\ orders' = orders \cup S
  /\ delivery' = [delivery EXCEPT !.batch = {}, !.isolating = FALSE]
  /\ UNCHANGED <<mode, receipt, active, pending, released, remaining, revision, mirror, staged, lastReply, soldOut, lastBlocked>>

InsertStrictBatch ==
  /\ delivery.batch # {} /\ ~delivery.isolating /\ delivery.batch \cap orders = {}
  /\ PersistBatch(delivery.batch)

RollbackStrictBatch ==
  /\ delivery.batch # {} /\ ~delivery.isolating
  /\ delivery' = [delivery EXCEPT !.isolating = TRUE]
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged, lastReply, soldOut, lastBlocked>>

RebatchFresh ==
  /\ delivery.isolating /\ delivery.batch \cap orders # {}
  /\ PersistBatch(delivery.batch \ orders)

RetryPublication(k) ==
  /\ k \in delivery.published \cap pending
  /\ k \notin delivery.batch
  /\ delivery' = [delivery EXCEPT !.published = @ \ {k}]
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged, lastReply, soldOut, lastBlocked>>

RetryRecords ==
  /\ delivery.isolating
  /\ \/ PersistBatch(delivery.batch)
     \/ \E failed \in delivery.batch \ orders :
          PersistBatch({k \in delivery.batch : k < failed})

Confirm(k) ==
  /\ k \in orders /\ pending' = pending \ {k}
  /\ delivery' = [delivery EXCEPT !.published = @ \ {k}]
  /\ UNCHANGED <<mode, receipt, active, orders, released, remaining, revision, mirror, staged, lastReply, soldOut, lastBlocked>>

CancelLegacy(k) ==
  /\ mode = "REDIS" /\ k \in active \cap orders
  /\ ReturnStock(k)
  /\ UNCHANGED <<mode, receipt, orders, revision, mirror, staged, lastReply, lastBlocked>>

Replay(k, value) ==
  /\ value # None /\ lastReply' = Reply(k, value)
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged, soldOut, delivery, lastBlocked>>

BlockBeforeBusiness(k) ==
  /\ lastBlocked' = k
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged, lastReply, soldOut, delivery>>

Next ==
  \/ mode = "REDIS" /\ \E k \in Requests, id \in OrderIds : Reserve(k, id)
  \/ /\ CanStagePurchase
     /\ \E S \in SUBSET Requests :
          /\ CandidateBatch(S)
          /\ \E ids \in [S -> OrderIds] :
               /\ EligibleBatch(S, ids)
               /\ \E exhausted \in SUBSET {k \in Requests \ S : BatchReceipt(k) = None} :
                    StagePurchase(S, ids, exhausted)
  \/ \E k \in Requests : Expire(k) \/ StageRelease(k) \/ CreateLegacy(k) \/ Confirm(k) \/ CancelLegacy(k) \/ Publish(k) \/ BlockBeforeBusiness(k)
  \/ \E k \in Requests :
       \/ SqlAdmission /\ Replay(k, BatchReceipt(k))
       \/ SqlAdmission /\ Replay(k, FallbackReceipt(k))
       \/ mode = "REDIS" /\ Replay(k, LegacyReceipt(k))
  \/ \E S \in SUBSET delivery.published : FetchBatch(S)
  \/ InsertStrictBatch \/ RollbackStrictBatch \/ RebatchFresh \/ RetryRecords
  \/ \E k \in delivery.published : RetryPublication(k)
  \/ CommitPurchase \/ CommitRelease \/ Abort \/ Promote \/ Cutover \/ RepairMissingProjection

Spec == Init /\ [][Next]_vars
NoOversell == Cardinality(active) <= Total /\ remaining \in 0..Total
StockConserved == remaining + Cardinality(active) = Total
ReceiptUnique == \A a, b \in Issued : a # b => receipt[a].id # receipt[b].id
ReceiptState ==
  \A k \in Issued :
    /\ receipt[k].id \in OrderIds
    /\ receipt[k].state \in CASE mode = "SQL" -> {"DURABLY_ACCEPTED"}
                              [] mode = "SQL_LEGACY" -> {"DURABLY_ACCEPTED", "PROVISIONAL"}
                              [] OTHER -> {"PROVISIONAL"}
Recoverable ==
  /\ Issued = active \cup released /\ active \cap released = {}
  /\ orders \subseteq Issued /\ active \subseteq pending \cup orders
OriginalReply == lastReply.key = 0 \/ (lastReply.key \in Issued /\ lastReply = Reply(lastReply.key, receipt[lastReply.key]))
StableReceipts == [][\A k \in Issued : receipt'[k] = receipt[k]]_vars
BatchReceiptsMatchIssued ==
  SqlAdmission => \A k \in Requests : BatchReceipt(k) = FallbackReceipt(k) /\ BatchReceipt(k) = receipt[k]
ProjectionSelfHeal ==
  (SqlAdmission /\ staged = NoStage /\ SafeProjection) =>
    \A S \in SUBSET Requests : CandidateBatch(S) =>
      \A ids \in [S -> OrderIds] : EligibleBatch(S, ids) =>
        ENABLED (StagePurchase(S, ids, {}) \/ RepairMissingProjection)
NoFalseSoldOut == soldOut # {} => remaining = 0
PendingCanBeRepublished == \A k \in pending \ delivery.published : SqlAdmission => ENABLED Publish(k)
OrdersRequireReceipt == orders \subseteq Issued
StrictFailureIsAtomic == [][(~delivery.isolating /\ delivery.isolating') => orders' = orders]_vars
ReplayPreservesOrders == [][delivery.isolating => orders \subseteq orders']_vars
FailedPublishRemainsRecoverable == [][\A k \in delivery.published \cap pending :
  k \notin delivery'.published => k \in orders' \/ k \in pending']_vars
BlockedDoesNotMutateAdmission ==
  [][lastBlocked' # lastBlocked =>
       /\ remaining' = remaining
       /\ active' = active
       /\ orders' = orders
       /\ receipt' = receipt]_vars
ReleaseInvalidatesSoldOut == [][released' # released => soldOut' = {}]_vars
====
