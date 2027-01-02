---- MODULE LocalChannelPayment ----
EXTENDS Naturals

VARIABLES channel, amount, order, ledger, captured, refunded, paidEvent, refundSent
VARIABLES orderIdentity, couponIdentity, lookup, lockSnapshot, captureSource
VARIABLES orderCoupon, channelCoupon, confirmedCoupon, refundSaved
VARIABLES asyncV2, nextAttempt
delivery == <<orderIdentity, couponIdentity, lookup, refundSent, refundSaved>>
captureState == <<lockSnapshot, captureSource>>
couponState == <<orderCoupon, channelCoupon, confirmedCoupon>>
asyncState == <<asyncV2, nextAttempt>>
vars == <<channel, amount, order, ledger, captured, refunded, paidEvent, delivery, captureState, couponState, asyncState>>

Init == /\ channel = "empty" /\ amount = 0 /\ order = "open" /\ ledger = "empty"
        /\ captured = 0 /\ refunded = 0 /\ paidEvent = 0 /\ refundSent = FALSE
        /\ lockSnapshot = "idle" /\ captureSource = "none"
        /\ orderCoupon = "none" /\ channelCoupon = "none" /\ confirmedCoupon = "unchecked"
        /\ orderIdentity \in {"owned", "missing", "mismatched"}
        /\ couponIdentity \in {"unbound", "positive", "nonpositive"}
        /\ lookup = "pending"
        /\ refundSaved = FALSE
        /\ asyncV2 \in {FALSE, TRUE}
        /\ nextAttempt = "none"

Buyers == {"owner", "other"}
ChannelRows == IF channel = "empty" THEN {} ELSE {"owner"}
LedgerRows == [buyer \in Buyers |-> IF buyer = "owner" THEN ledger ELSE "paid"]
NoEvidence == [charge |-> "empty", ledger |-> "empty"]

SplitCaptureDecision(buyer, snap, ord, chg) ==
    LET payable == buyer = "owner" /\ orderIdentity = "owned" /\ ord = "open"
    IN snap = "open" /\ chg = "empty" /\ payable

CombinedCaptureDecision(buyer, snap, ord, chg) ==
    LET matched == {owner \in {"owner"} :
                    owner = buyer /\ orderIdentity = "owned" /\ ord = "open"}
    IN snap = "open" /\ chg = "empty" /\ matched # {}

InsertIgnoreCaptureDecision(buyer, snap, ord, chg) ==
    buyer = "owner" /\ orderIdentity = "owned" /\ snap = "open" /\ ord = "open" /\ chg = "empty"

AcquireUserLock == /\ lockSnapshot = "idle" /\ order = "open" /\ orderIdentity = "owned"
                   /\ lockSnapshot' = "open"
                   /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent, captureSource, couponState, asyncState>>

UserCapture == /\ lockSnapshot = "open"
               /\ (SplitCaptureDecision("owner", lockSnapshot, order, channel)
                   \/ CombinedCaptureDecision("owner", lockSnapshot, order, channel))
               /\ channel' = "charged" /\ amount' = 1
               /\ captured' = captured + 1 /\ captureSource' = "user"
               /\ lockSnapshot' = "idle"
               /\ channelCoupon' = orderCoupon /\ confirmedCoupon' = "unchecked"
               /\ UNCHANGED <<order, ledger, refunded, paidEvent, orderCoupon, asyncState>>

UserCaptureConfirmed(expCoupon, expMatches) ==
               /\ lockSnapshot = "open"
               /\ (SplitCaptureDecision("owner", lockSnapshot, order, channel)
                   \/ (asyncV2 /\ InsertIgnoreCaptureDecision("owner", lockSnapshot, order, channel)))
               /\ expCoupon = orderCoupon
               /\ expMatches = TRUE
               /\ channel' = "charged" /\ amount' = 1
               /\ captured' = captured + 1 /\ captureSource' = "user"
               /\ lockSnapshot' = "idle"
               /\ channelCoupon' = orderCoupon /\ confirmedCoupon' = expCoupon
               /\ IF asyncV2
                     THEN order' = "debited" /\ nextAttempt' = "due"
                     ELSE UNCHANGED <<order, nextAttempt>>
               /\ UNCHANGED <<ledger, refunded, paidEvent, orderCoupon, asyncV2>>

RejectConfirmedMismatch ==
               /\ lockSnapshot = "open"
               /\ (channel # "empty" \/ ~SplitCaptureDecision("owner", lockSnapshot, order, channel)
                   \/ \E c \in {"none", "bound"} : c # orderCoupon)
               /\ lockSnapshot' = "idle"
               /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent, captureSource, couponState, asyncState>>

RejectStaleUserCapture == /\ lockSnapshot = "open"
                          /\ ~CombinedCaptureDecision("owner", lockSnapshot, order, channel)
                          /\ lockSnapshot' = "idle"
                          /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent, captureSource, couponState, asyncState>>

ProviderCapture == /\ channel = "empty" /\ order # "debited"
                   /\ channel' = "charged" /\ amount' \in {1, 2}
                   /\ captured' = captured + 1 /\ captureSource' = "provider"
                   /\ channelCoupon' = orderCoupon /\ confirmedCoupon' = "unchecked"
                   /\ UNCHANGED <<order, ledger, refunded, paidEvent, lockSnapshot, orderCoupon, asyncState>>

ApplyCoupon == /\ lockSnapshot = "idle" /\ orderIdentity = "owned"
               /\ order = "open" /\ orderCoupon = "none" /\ channel = "empty"
               /\ orderCoupon' = "bound"
               /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                              captureState, channelCoupon, confirmedCoupon, asyncState>>

Expire == /\ order = "open" /\ order' = "closed"
          /\ UNCHANGED <<channel, amount, ledger, captured, refunded, paidEvent, captureState, couponState, asyncState>>

SplitRead(buyer) ==
    LET charge == IF buyer \in ChannelRows THEN channel ELSE "empty"
    IN IF charge = "empty" THEN NoEvidence
       ELSE [charge |-> charge, ledger |-> LedgerRows[buyer]]

CombinedRead(buyer) ==
    LET rows == {[charge |-> channel, ledger |-> LedgerRows[owner]] :
                 owner \in {candidate \in ChannelRows : candidate = buyer}}
    IN IF rows = {} THEN NoEvidence ELSE CHOOSE row \in rows : TRUE

SplitDetailRead(buyer) ==
    IF buyer = "owner" /\ orderIdentity = "owned" THEN ledger ELSE "missing"

DetailSnapshot == [owned |-> orderIdentity = "owned", rows |-> LedgerRows]
JoinedStatement(buyer, snapshot) ==
    LET rows == {snapshot.rows[owner] :
                 owner \in {candidate \in {"owner"} : candidate = buyer /\ snapshot.owned}}
    IN IF rows = {} THEN "missing" ELSE CHOOSE row \in rows : TRUE

CombinedDetailRead(buyer) == JoinedStatement(buyer, DetailSnapshot)
SingleReadCannotExposeUnpostedMoney ==
    order = "debited" /\ ledger = "empty" /\ orderIdentity = "owned"
        => CombinedDetailRead("owner") = "empty"

PaymentReceipt(buyer, exactKey, consistent) ==
    IF buyer # "owner" \/ ~exactKey \/ orderIdentity # "owned" THEN "missing"
    ELSE IF ~consistent \/ couponIdentity = "nonpositive" THEN "review"
    ELSE CASE channel = "empty" /\ ledger = "empty" /\ order = "open" -> "unconfirmed"
           [] channel = "empty" /\ ledger = "empty" /\ order = "closed" -> "closed"
           [] channel = "charged" /\ amount = 1 /\ ledger = "empty" /\ order \in {"open", "debited"} -> "captured"
           [] channel = "charged" /\ amount = 1 /\ ledger = "paid" /\ order = "paid" -> "paid"
           [] channel # "empty" /\ amount = 1 /\ ledger = "refundDue" /\ order \in {"paid", "closed"} -> "refundPending"
           [] channel = "refunded" /\ amount = 1 /\ ledger = "refunded" /\ order \in {"paid", "closed"} -> "refunded"
           [] OTHER -> "review"

ReceiptScope ==
    /\ PaymentReceipt("other", TRUE, TRUE) = "missing"
    /\ PaymentReceipt("owner", FALSE, TRUE) = "missing"
    /\ PaymentReceipt("owner", TRUE, FALSE) \in {"missing", "review"}
    /\ (orderIdentity # "owned" => PaymentReceipt("owner", TRUE, TRUE) = "missing")

ReceiptEvidence ==
    LET result == PaymentReceipt("owner", TRUE, TRUE)
    IN /\ (result \in {"unconfirmed", "closed"} => captured = 0 /\ ledger = "empty")
       /\ (result \in {"paid", "captured"} => captured = 1 /\ refunded = 0 /\ amount = 1 /\ channelCoupon = orderCoupon)
       /\ (result = "captured" => paidEvent = 0 /\ ledger = "empty")
       /\ (result = "paid" => paidEvent = 1 /\ order = "paid" /\ ledger = "paid")
       /\ (result = "refunded" => refunded = 1 /\ ledger = "refunded")
       /\ (result = "refundPending" => captured = 1 /\ ledger = "refundDue")
       /\ (channel = "refunded" /\ ledger # "refunded" => result \notin {"paid", "captured", "refunded"})

NotifyFrom(evidence) ==
          /\ evidence.charge # "empty"
          /\ IF evidence.charge = "refunded"
                THEN /\ ledger' = "refunded" /\ order' = IF order \in {"open", "debited"} THEN "closed" ELSE order
                     /\ nextAttempt' = IF nextAttempt = "due" THEN "cleared" ELSE nextAttempt
                     /\ UNCHANGED paidEvent
                ELSE IF evidence.ledger = "empty"
                     THEN /\ IF order \in {"open", "debited"} /\ amount = 1
                                THEN /\ ledger' = "paid" /\ order' = "paid" /\ paidEvent' = paidEvent + 1
                                ELSE /\ ledger' = "refundDue" /\ order' = "closed" /\ UNCHANGED paidEvent
                          /\ nextAttempt' = IF nextAttempt = "due" THEN "cleared" ELSE nextAttempt
                     ELSE UNCHANGED <<ledger, order, paidEvent, nextAttempt>>
          /\ UNCHANGED <<channel, amount, captured, refunded, captureState, couponState, asyncV2>>

Notify == NotifyFrom(SplitRead("owner")) \/ NotifyFrom(CombinedRead("owner"))

RequestRefund == /\ ledger = "paid" /\ ledger' = "refundDue"
                 /\ UNCHANGED <<channel, amount, order, captured, refunded, paidEvent, captureState, couponState, asyncState>>

ChannelRefund == /\ channel = "charged" /\ channel' = "refunded" /\ refunded' = refunded + 1
                 /\ UNCHANGED <<amount, order, ledger, captured, paidEvent, captureState, couponState, asyncState>>

RefundReportable == ledger = "refunded" /\ order = "paid"
OriginalBindingValid == orderIdentity = "owned" /\ couponIdentity \in {"unbound", "positive"}
ResolveRefund == /\ RefundReportable /\ lookup = "pending"
                 /\ lookup' = IF OriginalBindingValid THEN "resolved" ELSE "backoff"
                 /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                                captureState, couponState, asyncState, orderIdentity, couponIdentity, refundSent, refundSaved>>
DispatchRefund == /\ lookup = "resolved" /\ ~refundSaved /\ refundSent' = TRUE
                  /\ UNCHANGED refundSaved
                  /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                                 captureState, couponState, asyncState, orderIdentity, couponIdentity, lookup>>
PersistRefundAck == /\ refundSent /\ ~refundSaved /\ refundSaved' = TRUE
                    /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                                   captureState, couponState, asyncState, orderIdentity, couponIdentity, lookup, refundSent>>
Financial == (AcquireUserLock \/ UserCapture
              \/ UserCaptureConfirmed("none", TRUE)
              \/ UserCaptureConfirmed("bound", TRUE)
              \/ RejectConfirmedMismatch \/ RejectStaleUserCapture \/ ProviderCapture
              \/ ApplyCoupon \/ Expire \/ Notify \/ RequestRefund \/ ChannelRefund) /\ UNCHANGED delivery
Next == Financial \/ ResolveRefund \/ DispatchRefund \/ PersistRefundAck
Spec == Init /\ [][Next]_vars /\ WF_vars(Notify /\ UNCHANGED delivery)
        /\ WF_vars(ledger = "refundDue" /\ ChannelRefund /\ UNCHANGED delivery)
        /\ WF_vars(ResolveRefund) /\ WF_vars(DispatchRefund) /\ WF_vars(PersistRefundAck)

AtMostOnce == /\ refunded <= captured /\ captured <= 1 /\ paidEvent <= 1
MatchedPayment == order = "paid" => amount = 1 /\ paidEvent = 1
RefundWitness == ledger = "refunded" => channel = "refunded"
ConfirmationReadsAgree == \A buyer \in Buyers : CombinedRead(buyer) = SplitRead(buyer)
DetailReadsAgree == \A buyer \in Buyers : CombinedDetailRead(buyer) = SplitDetailRead(buyer)
CombinedDetailRequiresOwnedOrder ==
    /\ CombinedDetailRead("other") = "missing"
    /\ (orderIdentity # "owned" => CombinedDetailRead("owner") = "missing")
ConfirmationRequiresOwnedCharge ==
    /\ CombinedRead("other") = NoEvidence
    /\ (channel = "empty" => CombinedRead("owner") = NoEvidence)
CapturePathsAgree ==
    \A buyer \in Buyers, snap \in {"idle", "open"}, ord \in {"open", "debited", "paid", "closed"},
       chg \in {"empty", "charged", "refunded"} :
        /\ CombinedCaptureDecision(buyer, snap, ord, chg) = SplitCaptureDecision(buyer, snap, ord, chg)
        /\ InsertIgnoreCaptureDecision(buyer, snap, ord, chg) = SplitCaptureDecision(buyer, snap, ord, chg)
CombinedCaptureRejectsStaleOrForeign ==
    \A buyer \in Buyers, snap \in {"idle", "open"}, ord \in {"open", "debited", "paid", "closed"},
       chg \in {"empty", "charged", "refunded"} :
        CombinedCaptureDecision(buyer, snap, ord, chg)
            => (buyer = "owner" /\ orderIdentity = "owned" /\ snap = "open" /\ ord = "open" /\ chg = "empty")
RetryAfterSubmitLockExpiry ==
    captured > 0 =>
        /\ ~SplitCaptureDecision("owner", "open", order, channel)
        /\ ~CombinedCaptureDecision("owner", "open", order, channel)
        /\ ~InsertIgnoreCaptureDecision("owner", "open", order, channel)

PeerCannotRecapture ==
    \A buyer \in Buyers, snapshot \in {"open", "idle"} :
        (asyncV2 /\ (buyer # "owner" \/ captured > 0 \/ order # "open")) =>
            /\ ~SplitCaptureDecision(buyer, snapshot, order, channel)
            /\ ~InsertIgnoreCaptureDecision(buyer, snapshot, order, channel)
UserCaptureMatchesOrderAndAmount ==
    captureSource = "user" => (channel # "empty" /\ amount = 1 /\ orderIdentity = "owned")
CouponUnchangedAfterCharge ==
    channel # "empty" => orderCoupon = channelCoupon
PaidCouponMatchesChannel ==
    order = "paid" => orderCoupon = channelCoupon
ConfirmedCaptureMatchesCoupon ==
    confirmedCoupon # "unchecked" =>
        (channel # "empty" /\ confirmedCoupon = channelCoupon /\ confirmedCoupon = orderCoupon)
RefundEventHasPayment == refundSent => RefundReportable
RefundEventHasBinding == refundSent => lookup = "resolved" /\ OriginalBindingValid
RefundEventArrives == (RefundReportable /\ OriginalBindingValid) ~> refundSent
NoFalseAck == refundSaved => refundSent /\ RefundReportable
RetryHasOriginalCharge ==
    nextAttempt = "due" =>
        /\ asyncV2 /\ captureSource = "user" /\ amount = 1
        /\ captured = 1 /\ channel # "empty" /\ orderCoupon = channelCoupon
DebitedHasChargeAndTask ==
    order = "debited" => (asyncV2 /\ channel # "empty" /\ nextAttempt = "due")
SyncNeverDebited ==
    ~asyncV2 => (order # "debited" /\ nextAttempt = "none")
PreserveStock ==
    (order \in {"paid", "debited"} /\ channel = "charged" /\ amount = 1) => order' # "closed"
ProtectedStockCannotExpire == [][PreserveStock]_vars
DebitedBlocksLock ==
    order = "debited" => lockSnapshot = "idle"
DebitedPendingClearsOnTerminal ==
    order \in {"paid", "closed"} => nextAttempt # "due"
RefundAckConverges == refundSent ~> refundSaved
InvalidRefundBacksOff == (RefundReportable /\ ~OriginalBindingValid) ~> (lookup = "backoff")
RefundConverges == ledger = "refundDue" ~> ledger = "refunded"
DeliveryConverges == channel # "empty" ~> ledger # "empty"
CachedActiveFlagPreservesDebitedConstraint ==
    order = "debited" => (asyncV2 /\ channel = "charged" /\ captured = 1 /\ lockSnapshot = "idle")
====
