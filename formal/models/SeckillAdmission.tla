---- MODULE SeckillAdmission ----
EXTENDS Naturals, FiniteSets
CONSTANTS Requests, OrderIds, Total
VARIABLES mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged, lastReply
vars == <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged, lastReply>>

None == [id |-> 0, state |-> "NONE"]
NoStage == [key |-> 0, id |-> 0, op |-> "NONE"]
Reply(key, value) == [key |-> key, id |-> value.id, state |-> value.state]
Projection(sequence, stock) == [kind |-> "SQL", revision |-> sequence, remaining |-> stock]
Issued == {k \in Requests : receipt[k] # None}
Unused(id) == \A k \in Issued : receipt[k].id # id
CanReserve(k, id) == k \notin Issued /\ Unused(id) /\ remaining > 0
SafeProjection == mirror.kind \in {"SQL", "MISSING"}

Init ==
  /\ mode \in {"REDIS", "SQL"}
  /\ receipt = [k \in Requests |-> None]
  /\ active = {} /\ pending = {} /\ orders = {} /\ released = {}
  /\ remaining = Total /\ revision = 0
  /\ mirror = Projection(0, Total)
  /\ staged = NoStage /\ lastReply = Reply(0, None)

Reserve(k, id) ==
  /\ mode = "REDIS" /\ CanReserve(k, id)
  /\ receipt' = [receipt EXCEPT ![k] = [id |-> id, state |-> "PROVISIONAL"]]
  /\ active' = active \cup {k} /\ pending' = pending \cup {k}
  /\ remaining' = remaining - 1 /\ lastReply' = Reply(k, receipt'[k])
  /\ UNCHANGED <<mode, orders, released, revision, mirror, staged>>

ReturnStock(k) ==
  /\ active' = active \ {k} /\ released' = released \cup {k}
  /\ pending' = pending \ {k} /\ remaining' = remaining + 1

Expire(k) ==
  /\ mode = "REDIS" /\ k \in active \ orders
  /\ ReturnStock(k)
  /\ UNCHANGED <<mode, receipt, orders, revision, mirror, staged, lastReply>>

StagePurchase(k, id) ==
  /\ mode = "SQL" /\ staged = NoStage /\ CanReserve(k, id) /\ SafeProjection
  /\ staged' = [key |-> k, id |-> id, op |-> "PURCHASE"]
  /\ mirror' = Projection(revision + 1, remaining - 1)
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, lastReply>>

CommitPurchase ==
  /\ staged.op = "PURCHASE"
  /\ LET k == staged.key IN
       /\ active' = active \cup {k} /\ pending' = pending \cup {k}
       /\ receipt' = [receipt EXCEPT ![k] = [id |-> staged.id, state |-> "DURABLY_ACCEPTED"]]
       /\ lastReply' = Reply(k, receipt'[k])
  /\ remaining' = remaining - 1 /\ revision' = revision + 1 /\ staged' = NoStage
  /\ UNCHANGED <<mode, orders, released, mirror>>

StageRelease(k) ==
  /\ mode = "SQL" /\ staged = NoStage /\ k \in active \cap orders
  /\ staged' = [key |-> k, id |-> receipt[k].id, op |-> "RELEASE"]
  /\ mirror' = IF SafeProjection THEN Projection(revision + 1, remaining + 1) ELSE mirror
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, lastReply>>

CommitRelease ==
  /\ staged.op = "RELEASE"
  /\ ReturnStock(staged.key)
  /\ revision' = revision + 1 /\ staged' = NoStage
  /\ UNCHANGED <<mode, receipt, orders, mirror, lastReply>>

Abort ==
  /\ staged # NoStage /\ staged' = NoStage
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, lastReply>>

Promote ==
  /\ mode = "SQL"
  /\ \E sequence \in 0..revision, stock \in 0..Total :
       mirror' \in {Projection(sequence, stock),
                     [kind |-> "MISSING", revision |-> 0, remaining |-> 0],
                     [kind |-> "BLOCKED", revision |-> 0, remaining |-> 0]}
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, staged, lastReply>>

Create(k) ==
  /\ k \in pending \cap active
  /\ orders' = orders \cup {k}
  /\ UNCHANGED <<mode, receipt, active, pending, released, remaining, revision, mirror, staged, lastReply>>

Confirm(k) ==
  /\ k \in orders /\ pending' = pending \ {k}
  /\ UNCHANGED <<mode, receipt, active, orders, released, remaining, revision, mirror, staged, lastReply>>

CancelLegacy(k) ==
  /\ mode = "REDIS" /\ k \in active \cap orders
  /\ ReturnStock(k)
  /\ UNCHANGED <<mode, receipt, orders, revision, mirror, staged, lastReply>>

Replay(k) ==
  /\ k \in Issued /\ lastReply' = Reply(k, receipt[k])
  /\ UNCHANGED <<mode, receipt, active, pending, orders, released, remaining, revision, mirror, staged>>

Next ==
  \/ \E k \in Requests, id \in OrderIds : Reserve(k, id) \/ StagePurchase(k, id)
  \/ \E k \in Requests : Expire(k) \/ StageRelease(k) \/ Create(k) \/ Confirm(k) \/ CancelLegacy(k) \/ Replay(k)
  \/ CommitPurchase \/ CommitRelease \/ Abort \/ Promote

Spec == Init /\ [][Next]_vars
NoOversell == Cardinality(active) <= Total /\ remaining \in 0..Total
StockConserved == remaining + Cardinality(active) = Total
ReceiptUnique == \A a, b \in Issued : a # b => receipt[a].id # receipt[b].id
ReceiptState ==
  \A k \in Issued :
    /\ receipt[k].id \in OrderIds
    /\ receipt[k].state = IF mode = "SQL" THEN "DURABLY_ACCEPTED" ELSE "PROVISIONAL"
Recoverable ==
  /\ Issued = active \cup released /\ active \cap released = {}
  /\ orders \subseteq Issued /\ active \subseteq pending \cup orders
OriginalReply == lastReply.key = 0 \/ (lastReply.key \in Issued /\ lastReply = Reply(lastReply.key, receipt[lastReply.key]))
StableReceipts == [][\A k \in Issued : receipt'[k] = receipt[k]]_vars
ProjectionSelfHeal ==
  \A k \in Requests, id \in OrderIds :
    (mode = "SQL" /\ staged = NoStage /\ SafeProjection /\ CanReserve(k, id))
      => ENABLED StagePurchase(k, id)
====
