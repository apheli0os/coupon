---- MODULE AsyncMerchantPayment ----
EXTENDS Naturals

CONSTANT Deadline
VARIABLES asyncV2, orderIdentity, now, order, channel, amount, ledger,
          nextAttempt, mq, acked, coupon, stock,
          captured, refunded, paidEvent, capturedAt, settledAt,
          db1a, db1b, db1Fallback, db2c, batchEv, staged

coreVars == <<asyncV2, orderIdentity, now, order, channel, amount, ledger,
              nextAttempt, mq, acked, coupon, stock,
              captured, refunded, paidEvent, capturedAt, settledAt>>
batchVars == <<db1a, db1b, db1Fallback, db2c, batchEv, staged>>
vars == <<coreVars, batchVars>>

BatchIds == {"a", "b", "c"}
Buyers == {"owner", "other"}
MerchantLimit(size, singleDatabase, asynchronous, bulk) ==
    IF size \in 1..16 THEN size
    ELSE IF size = 32 /\ singleDatabase /\ asynchronous /\ bulk THEN 32 ELSE 0
PostingSliceSize(width, remaining) == IF remaining > width THEN width ELSE remaining
MerchantWidthSafety ==
    /\ \A n \in 0..33, singleDatabase, asynchronous, bulk \in BOOLEAN :
        LET width == MerchantLimit(n, singleDatabase, asynchronous, bulk)
        IN /\ (n \in 1..16 => width = n)
           /\ (width > 16 <=> n = 32 /\ singleDatabase /\ asynchronous /\ bulk)
           /\ (width # 0 => width = n)
    /\ \A size \in 1..64, width \in {16, 32} :
        LET full == (size - 1) \div width
            tail == PostingSliceSize(width, size - full * width)
        IN /\ tail \in 1..width /\ full * width + tail = size
           /\ full + 1 <= (size + 15) \div 16
ASSUME MerchantWidthSafety

Init ==
    /\ asyncV2 \in {FALSE, TRUE}
    /\ orderIdentity \in {"owned", "mismatched"}
    /\ now = 0
    /\ order = "open"
    /\ channel = "empty"
    /\ amount = 0
    /\ ledger = "empty"
    /\ nextAttempt = "none"
    /\ mq = "empty"
    /\ acked = FALSE
    /\ coupon = "none"
    /\ stock = "held"
    /\ captured = 0
    /\ refunded = 0
    /\ paidEvent = 0
    /\ capturedAt = Deadline + 2
    /\ settledAt = Deadline + 2
    /\ db1a = "pending"
    /\ db1b = "pending"
    /\ db1Fallback = FALSE
    /\ staged = 0
    /\ db2c = "pending"
    /\ batchEv = [id \in BatchIds |-> 0]

Tick ==
    /\ now <= Deadline
    /\ now' = now + 1
    /\ UNCHANGED <<asyncV2, orderIdentity, order, channel, amount, ledger,
                   nextAttempt, mq, acked, coupon, stock,
                   captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

ApplyCoupon ==
    /\ order = "open" /\ channel = "empty" /\ coupon = "none" /\ now < Deadline
    /\ coupon' = "bound"
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, channel, amount, ledger,
                   nextAttempt, mq, acked, stock,
                   captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

DebitAsyncV2 ==
    /\ asyncV2 /\ order = "open" /\ now < Deadline
    /\ channel = "empty" /\ orderIdentity = "owned"
    /\ channel' = "charged"
    /\ amount' \in {1, 2}
    /\ captured' = captured + 1
    /\ capturedAt' = now
    /\ order' = "debited"
    /\ nextAttempt' = "due"
    /\ mq' = "empty"
    /\ acked' = FALSE
    /\ UNCHANGED <<asyncV2, orderIdentity, now, ledger, coupon, stock,
                   refunded, paidEvent, settledAt, batchVars>>

DebitSync ==
    /\ ~asyncV2 /\ order = "open" /\ now < Deadline
    /\ channel = "empty" /\ orderIdentity = "owned"
    /\ channel' = "charged"
    /\ amount' \in {1, 2}
    /\ captured' = captured + 1
    /\ capturedAt' = now
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, ledger, nextAttempt, mq, acked,
                   coupon, stock, refunded, paidEvent, settledAt, batchVars>>

SenderFull ==
    /\ asyncV2 /\ nextAttempt = "due" /\ mq = "empty"
    /\ UNCHANGED vars

PublishMsg ==
    /\ asyncV2 /\ nextAttempt = "due" /\ mq = "empty"
    /\ mq' \in {"msg", "fetching"}
    /\ nextAttempt' = "waiting"
    /\ acked' = FALSE
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, channel, amount, ledger,
                   coupon, stock, captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

FetchReady ==
    /\ asyncV2 /\ mq = "fetching"
    /\ mq' = "msg"
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, channel, amount, ledger,
                   nextAttempt, acked, coupon, stock, captured, refunded,
                   paidEvent, capturedAt, settledAt, batchVars>>

LoseMsg ==
    /\ asyncV2 /\ mq \in {"msg", "dup"}
    /\ mq' = "empty"
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, channel, amount, ledger,
                   nextAttempt, acked, coupon, stock,
                   captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

DupMsg ==
    /\ asyncV2 /\ mq = "msg"
    /\ mq' = "dup"
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, channel, amount, ledger,
                   nextAttempt, acked, coupon, stock,
                   captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

AckMsg ==
    /\ asyncV2 /\ mq \in {"fetching", "msg", "dup"} /\ ~acked
    /\ acked' = TRUE
    /\ UNCHANGED mq
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, channel, amount, ledger,
                   nextAttempt, coupon, stock,
                   captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

DbRetryDue ==
    /\ asyncV2 /\ nextAttempt = "waiting" /\ mq = "empty"
    /\ nextAttempt' = "due"
    /\ acked' = FALSE
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, channel, amount, ledger,
                   mq, coupon, stock,
                   captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

ChannelReverse ==
    /\ channel = "charged" /\ order \in {"open", "debited"}
    /\ channel' = "reversed"
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, amount, ledger,
                   nextAttempt, mq, acked, coupon, stock,
                   captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

SettleFromDb(b) ==
    /\ b = "owner" /\ orderIdentity = "owned"
    /\ asyncV2 /\ order = "debited" /\ ledger = "empty"
    /\ mq \in {"msg", "dup"}
    /\ IF channel = "charged" /\ amount = 1
          THEN /\ ledger' = "paid"
               /\ order' = "paid"
               /\ paidEvent' = paidEvent + 1
               /\ settledAt' = now
          ELSE /\ order' = "cancelled"
               /\ ledger' = IF channel \in {"reversed", "refunded"} THEN "refunded" ELSE "refundDue"
               /\ UNCHANGED <<paidEvent, settledAt>>
    /\ nextAttempt' = "cleared"
    /\ mq' = "empty"
    /\ acked' = FALSE
    /\ UNCHANGED <<asyncV2, orderIdentity, now, channel, amount, coupon, stock,
                   captured, refunded, capturedAt, batchVars>>

SettleSync(b) ==
    /\ b = "owner" /\ orderIdentity = "owned"
    /\ ~asyncV2 /\ channel # "empty" /\ ledger = "empty"
    /\ IF channel \in {"reversed", "refunded"}
          THEN /\ ledger' = "refunded"
               /\ order' = IF order = "open" THEN "cancelled" ELSE order
               /\ UNCHANGED <<paidEvent, settledAt>>
          ELSE IF order = "open" /\ amount = 1 /\ now < Deadline
                  THEN /\ ledger' = "paid"
                       /\ order' = "paid"
                       /\ paidEvent' = paidEvent + 1
                       /\ settledAt' = now
                  ELSE /\ ledger' = "refundDue"
                       /\ order' = "cancelled"
                       /\ UNCHANGED <<paidEvent, settledAt>>
    /\ UNCHANGED <<asyncV2, orderIdentity, now, channel, amount, nextAttempt, mq, acked,
                   coupon, stock, captured, refunded, capturedAt, batchVars>>

CompensateRefund ==
    /\ ledger = "refundDue" /\ channel = "charged"
    /\ channel' = "refunded"
    /\ refunded' = refunded + 1
    /\ ledger' = "refunded"
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, amount, nextAttempt, mq, acked,
                   coupon, stock, captured, paidEvent, capturedAt, settledAt, batchVars>>

ExpireOrder ==
    /\ order = "open" /\ now >= Deadline
    /\ order' = "cancelled"
    /\ UNCHANGED <<asyncV2, orderIdentity, now, channel, amount, ledger,
                   nextAttempt, mq, acked, coupon, stock,
                   captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

CancelOrder ==
    /\ order = "open"
    /\ order' = "cancelled"
    /\ UNCHANGED <<asyncV2, orderIdentity, now, channel, amount, ledger,
                   nextAttempt, mq, acked, coupon, stock,
                   captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

ReleaseStock ==
    /\ order = "cancelled" /\ stock = "held"
    /\ stock' = "released"
    /\ UNCHANGED <<asyncV2, orderIdentity, now, order, channel, amount, ledger,
                   nextAttempt, mq, acked, coupon,
                   captured, refunded, paidEvent, capturedAt, settledAt, batchVars>>

PendingReceipt(buyer) ==
    /\ buyer = "owner" /\ orderIdentity = "owned"
    /\ order \in {"open", "debited"} /\ channel = "charged" /\ amount = 1 /\ ledger = "empty"

ReadPendingReceipt ==
    /\ PendingReceipt("owner")
    /\ UNCHANGED vars

ReplaySettled ==
    /\ asyncV2 /\ order \in {"paid", "cancelled"} /\ nextAttempt = "cleared"
    /\ UNCHANGED vars

StageDb1 ==
    /\ db1a = "pending" /\ db1b = "pending" /\ ~db1Fallback
    /\ staged < 5
    /\ staged' = staged + 1
    /\ UNCHANGED <<coreVars, db1a, db1b, db1Fallback, db2c, batchEv>>

BatchCommitDb1 ==
    /\ db1a = "pending" /\ db1b = "pending" /\ ~db1Fallback
    /\ staged = 5 /\ staged' = 0
    /\ db1a' = "settled" /\ db1b' = "settled"
    /\ batchEv' = [batchEv EXCEPT !["a"] = 1, !["b"] = 1]
    /\ UNCHANGED <<coreVars, db1Fallback, db2c>>

BatchRollbackDb1 ==
    /\ db1a = "pending" /\ db1b = "pending" /\ ~db1Fallback
    /\ staged' = 0
    /\ db1Fallback' = TRUE
    /\ UNCHANGED <<coreVars, db1a, db1b, db2c, batchEv>>

RetrySingleDb1(id) ==
    /\ db1Fallback
    /\ IF id = "a"
          THEN /\ db1a = "pending" /\ db1a' = "settled"
               /\ batchEv' = [batchEv EXCEPT !["a"] = 1]
               /\ UNCHANGED db1b
          ELSE /\ db1b = "pending" /\ db1b' = "settled"
               /\ batchEv' = [batchEv EXCEPT !["b"] = 1]
               /\ UNCHANGED db1a
    /\ UNCHANGED <<coreVars, db1Fallback, db2c, staged>>

CommitDb2 ==
    /\ db2c = "pending" /\ db2c' = "settled"
    /\ batchEv' = [batchEv EXCEPT !["c"] = 1]
    /\ UNCHANGED <<coreVars, db1a, db1b, db1Fallback, staged>>

ReplayBatch(id) ==
    /\ (IF id = "a" THEN db1a ELSE IF id = "b" THEN db1b ELSE db2c) = "settled"
    /\ UNCHANGED vars

CoreNext ==
    \/ ReadPendingReceipt
    \/ Tick \/ ApplyCoupon \/ DebitAsyncV2 \/ DebitSync
    \/ SenderFull \/ PublishMsg \/ FetchReady \/ LoseMsg \/ DupMsg \/ AckMsg \/ DbRetryDue
    \/ ChannelReverse \/ SettleFromDb("owner") \/ SettleFromDb("other")
    \/ SettleSync("owner") \/ SettleSync("other")
    \/ CompensateRefund \/ ExpireOrder \/ CancelOrder \/ ReleaseStock \/ ReplaySettled

BatchNext ==
    \/ StageDb1 \/ BatchCommitDb1 \/ BatchRollbackDb1
    \/ RetrySingleDb1("a") \/ RetrySingleDb1("b")
    \/ CommitDb2
    \/ ReplayBatch("a") \/ ReplayBatch("b") \/ ReplayBatch("c")

Next == CoreNext \/ BatchNext

Spec ==
    Init /\ [][Next]_vars
    /\ WF_vars(PublishMsg)
    /\ WF_vars(FetchReady)
    /\ WF_vars(DbRetryDue)
    /\ SF_vars(SettleFromDb("owner"))
    /\ WF_vars(SettleSync("owner"))
    /\ WF_vars(CompensateRefund)
    /\ WF_vars(StageDb1)
    /\ WF_vars(BatchCommitDb1)
    /\ WF_vars(RetrySingleDb1("a"))
    /\ WF_vars(RetrySingleDb1("b"))
    /\ WF_vars(CommitDb2)

AtMostOnce ==
    /\ refunded <= captured /\ captured <= 1 /\ paidEvent <= 1

DebitOnlyOpenBeforeDeadline ==
    captured > 0 => capturedAt \in 0..(Deadline - 1)

DebitedAtomicCommit ==
    order = "debited" =>
        (asyncV2 /\ channel # "empty" /\ orderIdentity = "owned"
         /\ nextAttempt \in {"due", "waiting"})

FetchRetainsObligation ==
    mq = "fetching" => (order = "debited" /\ ledger = "empty" /\ nextAttempt = "waiting" /\ paidEvent = 0)

DebitedBlocksStockRelease ==
    order = "debited" => stock = "held"

StockReleasedOnlyWhenCancelled ==
    stock = "released" => order = "cancelled"

MatchedPayment ==
    order = "paid" =>
        (amount = 1 /\ paidEvent = 1 /\ ledger = "paid"
         /\ orderIdentity = "owned" /\ channel = "charged")

ReadOwnLedger == IF orderIdentity = "owned" THEN ledger ELSE "missing"
ReceiptAcrossCommitBoundaries ==
    /\ ~PendingReceipt("other")
    /\ (PendingReceipt("owner") =>
          /\ captured = 1 /\ paidEvent = 0 /\ refunded = 0 /\ ReadOwnLedger = "empty"
          /\ IF asyncV2 THEN order = "debited" /\ nextAttempt \in {"due", "waiting"} ELSE order = "open")
    /\ (captured = 1 /\ channel = "charged" /\ amount = 1 /\ order \in {"open", "debited"} =>
          PendingReceipt("owner"))
    /\ (ledger # "empty" \/ channel = "reversed" => ~PendingReceipt("owner"))

EmbeddedPosting == IF order = "paid" /\ ReadOwnLedger = "paid" THEN "settled" ELSE "absent"
RefundAction(buyer, identityMatches, amountMatches) ==
    /\ buyer = "owner" /\ identityMatches /\ amountMatches
    /\ EmbeddedPosting = "settled" /\ refunded = 0
RefundRequiresVerifiedPosting ==
    \A buyer \in Buyers, identityMatches \in BOOLEAN, amountMatches \in BOOLEAN :
        RefundAction(buyer, identityMatches, amountMatches) =>
          /\ buyer = "owner" /\ orderIdentity = "owned"
          /\ identityMatches /\ amountMatches /\ channel = "charged"
          /\ amount = 1 /\ captured = 1 /\ paidEvent = 1 /\ refunded = 0
EmbeddedPostingConfirmed ==
    EmbeddedPosting = "settled" => (orderIdentity = "owned" /\ channel = "charged" /\ paidEvent = 1)
LookupRequiresPosting ==
    /\ (ReadOwnLedger = "paid" => (order = "paid" /\ channel = "charged" /\ paidEvent = 1))
    /\ (order = "debited" => ReadOwnLedger # "paid")

AckDoesNotClearPending ==
    (asyncV2 /\ order = "debited" /\ acked) => nextAttempt \in {"due", "waiting"}

SettlementClearsPending ==
    (asyncV2 /\ order \in {"paid", "cancelled"} /\ ledger # "empty") => nextAttempt = "cleared"

SyncNeverDebited ==
    ~asyncV2 => (order # "debited" /\ nextAttempt = "none")

SyncPaymentWithinWindow ==
    (~asyncV2 /\ order = "paid") => (capturedAt \in 0..(Deadline - 1) /\ settledAt < Deadline)

RefundWitness ==
    ledger = "refunded" => channel \in {"reversed", "refunded"}

SameDbBatchAtomicWithoutFallback ==
    ~db1Fallback => (db1a = db1b)

NoPartialBatchVisible ==
    staged > 0 => (db1a = "pending" /\ db1b = "pending" /\ ~db1Fallback
                   /\ batchEv["a"] = 0 /\ batchEv["b"] = 0)

RollbackKeepsBothPending ==
    [][BatchRollbackDb1 => (staged' = 0 /\ UNCHANGED <<batchEv, db1a, db1b>>)]_vars

BatchReplayIdempotent ==
    \A id \in BatchIds : batchEv[id] <= 1

BatchLedgerMatchesState ==
    /\ (db1a = "settled") = (batchEv["a"] = 1)
    /\ (db1b = "settled") = (batchEv["b"] = 1)
    /\ (db2c = "settled") = (batchEv["c"] = 1)

TerminalRemainsFinal ==
    [][(order \in {"paid", "cancelled"}) => order' = order]_vars

DebitedNeverBackToOpen ==
    [][order = "debited" => order' \in {"debited", "paid", "cancelled"}]_vars

RefundConverges ==
    ledger = "refundDue" ~> ledger = "refunded"

AsyncDebitedConverges ==
    (asyncV2 /\ order = "debited") ~>
        (order \in {"paid", "cancelled"} /\ nextAttempt = "cleared" /\ ledger # "empty")

SyncDeliveryConverges ==
    (~asyncV2 /\ channel # "empty") ~> ledger # "empty"

BatchConverges ==
    <>(db1a = "settled" /\ db1b = "settled" /\ db2c = "settled")
====
