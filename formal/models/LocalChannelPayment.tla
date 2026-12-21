---- MODULE LocalChannelPayment ----
EXTENDS Naturals

VARIABLES channel, amount, order, ledger, captured, refunded, paidEvent, refundSent
VARIABLES orderIdentity, couponIdentity, lookup, lockSnapshot, captureSource
VARIABLES orderCoupon, channelCoupon, confirmedCoupon, refundSaved
delivery == <<orderIdentity, couponIdentity, lookup, refundSent, refundSaved>>
captureState == <<lockSnapshot, captureSource>>
couponState == <<orderCoupon, channelCoupon, confirmedCoupon>>
vars == <<channel, amount, order, ledger, captured, refunded, paidEvent, delivery, captureState, couponState>>

Init == /\ channel = "empty" /\ amount = 0 /\ order = "open" /\ ledger = "empty"
        /\ captured = 0 /\ refunded = 0 /\ paidEvent = 0 /\ refundSent = FALSE
        /\ lockSnapshot = "idle" /\ captureSource = "none"
        /\ orderCoupon = "none" /\ channelCoupon = "none" /\ confirmedCoupon = "unchecked"
        /\ orderIdentity \in {"owned", "missing", "mismatched"}
        /\ couponIdentity \in {"unbound", "positive", "nonpositive"}
        /\ lookup = "pending"
        /\ refundSaved = FALSE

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

AcquireUserLock == /\ lockSnapshot = "idle" /\ order = "open" /\ orderIdentity = "owned"
                   /\ lockSnapshot' = "open"
                   /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent, captureSource, couponState>>

UserCapture == /\ lockSnapshot = "open"
               /\ (SplitCaptureDecision("owner", lockSnapshot, order, channel)
                   \/ CombinedCaptureDecision("owner", lockSnapshot, order, channel))
               /\ channel' = "charged" /\ amount' = 1
               /\ captured' = captured + 1 /\ captureSource' = "user"
               /\ lockSnapshot' = "idle"
               /\ channelCoupon' = orderCoupon /\ confirmedCoupon' = "unchecked"
               /\ UNCHANGED <<order, ledger, refunded, paidEvent, orderCoupon>>

UserCaptureConfirmed(expCoupon, expMatches) ==
               /\ lockSnapshot = "open"
               /\ SplitCaptureDecision("owner", lockSnapshot, order, channel)
               /\ expCoupon = orderCoupon
               /\ expMatches = TRUE
               /\ channel' = "charged" /\ amount' = 1
               /\ captured' = captured + 1 /\ captureSource' = "user"
               /\ lockSnapshot' = "idle"
               /\ channelCoupon' = orderCoupon /\ confirmedCoupon' = expCoupon
               /\ UNCHANGED <<order, ledger, refunded, paidEvent, orderCoupon>>

RejectConfirmedMismatch ==
               /\ lockSnapshot = "open"
               /\ (channel # "empty" \/ ~SplitCaptureDecision("owner", lockSnapshot, order, channel)
                   \/ \E c \in {"none", "bound"} : c # orderCoupon)
               /\ lockSnapshot' = "idle"
               /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent, captureSource, couponState>>

RejectStaleUserCapture == /\ lockSnapshot = "open"
                          /\ ~CombinedCaptureDecision("owner", lockSnapshot, order, channel)
                          /\ lockSnapshot' = "idle"
                          /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent, captureSource, couponState>>

ProviderCapture == /\ channel = "empty" /\ channel' = "charged" /\ amount' \in {1, 2}
                   /\ captured' = captured + 1 /\ captureSource' = "provider"
                   /\ channelCoupon' = orderCoupon /\ confirmedCoupon' = "unchecked"
                   /\ UNCHANGED <<order, ledger, refunded, paidEvent, lockSnapshot, orderCoupon>>

ApplyCoupon == /\ lockSnapshot = "idle" /\ orderIdentity = "owned"
               /\ order = "open" /\ orderCoupon = "none" /\ channel = "empty"
               /\ orderCoupon' = "bound"
               /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                              captureState, channelCoupon, confirmedCoupon>>

Expire == /\ order = "open" /\ order' = "closed"
          /\ UNCHANGED <<channel, amount, ledger, captured, refunded, paidEvent, captureState, couponState>>

SplitRead(buyer) ==
    LET charge == IF buyer \in ChannelRows THEN channel ELSE "empty"
    IN IF charge = "empty" THEN NoEvidence
       ELSE [charge |-> charge, ledger |-> LedgerRows[buyer]]

CombinedRead(buyer) ==
    LET rows == {[charge |-> channel, ledger |-> LedgerRows[owner]] :
                 owner \in {candidate \in ChannelRows : candidate = buyer}}
    IN IF rows = {} THEN NoEvidence ELSE CHOOSE row \in rows : TRUE

NotifyFrom(evidence) ==
          /\ evidence.charge # "empty"
          /\ IF evidence.charge = "refunded"
                THEN /\ ledger' = "refunded" /\ order' = IF order = "open" THEN "closed" ELSE order
                     /\ UNCHANGED paidEvent
                ELSE IF evidence.ledger = "empty"
                     THEN IF order = "open" /\ amount = 1
                          THEN /\ ledger' = "paid" /\ order' = "paid" /\ paidEvent' = paidEvent + 1
                          ELSE /\ ledger' = "refundDue" /\ order' = "closed" /\ UNCHANGED paidEvent
                     ELSE UNCHANGED <<ledger, order, paidEvent>>
          /\ UNCHANGED <<channel, amount, captured, refunded, captureState, couponState>>

Notify == NotifyFrom(SplitRead("owner")) \/ NotifyFrom(CombinedRead("owner"))

RequestRefund == /\ ledger = "paid" /\ ledger' = "refundDue"
                 /\ UNCHANGED <<channel, amount, order, captured, refunded, paidEvent, captureState, couponState>>

ChannelRefund == /\ channel = "charged" /\ channel' = "refunded" /\ refunded' = refunded + 1
                 /\ UNCHANGED <<amount, order, ledger, captured, paidEvent, captureState, couponState>>

RefundReportable == ledger = "refunded" /\ order = "paid"
OriginalBindingValid == orderIdentity = "owned" /\ couponIdentity \in {"unbound", "positive"}
ResolveRefund == /\ RefundReportable /\ lookup = "pending"
                 /\ lookup' = IF OriginalBindingValid THEN "resolved" ELSE "backoff"
                 /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                                captureState, couponState, orderIdentity, couponIdentity, refundSent, refundSaved>>
DispatchRefund == /\ lookup = "resolved" /\ ~refundSaved /\ refundSent' = TRUE
                  /\ UNCHANGED refundSaved
                  /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                                 captureState, couponState, orderIdentity, couponIdentity, lookup>>
PersistRefundAck == /\ refundSent /\ ~refundSaved /\ refundSaved' = TRUE
                    /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                                   captureState, couponState, orderIdentity, couponIdentity, lookup, refundSent>>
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
ConfirmationRequiresOwnedCharge ==
    /\ CombinedRead("other") = NoEvidence
    /\ (channel = "empty" => CombinedRead("owner") = NoEvidence)
CapturePathsAgree ==
    \A buyer \in Buyers, snap \in {"idle", "open"}, ord \in {"open", "paid", "closed"},
       chg \in {"empty", "charged", "refunded"} :
        CombinedCaptureDecision(buyer, snap, ord, chg) = SplitCaptureDecision(buyer, snap, ord, chg)
CombinedCaptureRejectsStaleOrForeign ==
    \A buyer \in Buyers, snap \in {"idle", "open"}, ord \in {"open", "paid", "closed"},
       chg \in {"empty", "charged", "refunded"} :
        CombinedCaptureDecision(buyer, snap, ord, chg)
            => (buyer = "owner" /\ orderIdentity = "owned" /\ snap = "open" /\ ord = "open" /\ chg = "empty")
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
RefundAckConverges == refundSent ~> refundSaved
InvalidRefundBacksOff == (RefundReportable /\ ~OriginalBindingValid) ~> (lookup = "backoff")
RefundConverges == ledger = "refundDue" ~> ledger = "refunded"
DeliveryConverges == channel # "empty" ~> ledger # "empty"
====
