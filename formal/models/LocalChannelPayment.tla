---- MODULE LocalChannelPayment ----
EXTENDS Naturals

VARIABLES channel, amount, order, ledger, captured, refunded, paidEvent, refundSent
VARIABLES orderIdentity, couponIdentity, lookup, lockSnapshot, captureSource
delivery == <<orderIdentity, couponIdentity, lookup, refundSent>>
captureState == <<lockSnapshot, captureSource>>
vars == <<channel, amount, order, ledger, captured, refunded, paidEvent, delivery, captureState>>

Init == /\ channel = "empty" /\ amount = 0 /\ order = "open" /\ ledger = "empty"
        /\ captured = 0 /\ refunded = 0 /\ paidEvent = 0 /\ refundSent = FALSE
        /\ lockSnapshot = "idle" /\ captureSource = "none"
        /\ orderIdentity \in {"owned", "missing", "mismatched"}
        /\ couponIdentity \in {"unbound", "positive", "nonpositive"}
        /\ lookup = "pending"

Buyers == {"owner", "other"}
SplitCaptureDecision(buyer, snap, ord, chg) ==
    LET payable == buyer = "owner" /\ orderIdentity = "owned" /\ ord = "open"
    IN snap = "open" /\ chg = "empty" /\ payable

CombinedCaptureDecision(buyer, snap, ord, chg) ==
    LET matched == {owner \in {"owner"} :
                    owner = buyer /\ orderIdentity = "owned" /\ ord = "open"}
    IN snap = "open" /\ chg = "empty" /\ matched # {}

AcquireUserLock == /\ lockSnapshot = "idle" /\ order = "open" /\ orderIdentity = "owned"
                   /\ lockSnapshot' = "open"
                   /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent, captureSource>>

UserCapture == /\ lockSnapshot = "open"
               /\ (SplitCaptureDecision("owner", lockSnapshot, order, channel)
                   \/ CombinedCaptureDecision("owner", lockSnapshot, order, channel))
               /\ channel' = "charged" /\ amount' = 1
               /\ captured' = captured + 1 /\ captureSource' = "user"
               /\ lockSnapshot' = "idle"
               /\ UNCHANGED <<order, ledger, refunded, paidEvent>>

RejectStaleUserCapture == /\ lockSnapshot = "open"
                          /\ ~CombinedCaptureDecision("owner", lockSnapshot, order, channel)
                          /\ lockSnapshot' = "idle"
                          /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent, captureSource>>

ProviderCapture == /\ channel = "empty" /\ channel' = "charged" /\ amount' \in {1, 2}
                   /\ captured' = captured + 1 /\ captureSource' = "provider"
                   /\ UNCHANGED <<order, ledger, refunded, paidEvent, lockSnapshot>>

Expire == /\ order = "open" /\ order' = "closed"
          /\ UNCHANGED <<channel, amount, ledger, captured, refunded, paidEvent, captureState>>

Notify == /\ channel # "empty"
          /\ IF channel = "refunded"
                THEN /\ ledger' = "refunded" /\ order' = IF order = "open" THEN "closed" ELSE order
                     /\ UNCHANGED paidEvent
                ELSE IF ledger = "empty"
                     THEN IF order = "open" /\ amount = 1
                          THEN /\ ledger' = "paid" /\ order' = "paid" /\ paidEvent' = paidEvent + 1
                          ELSE /\ ledger' = "refundDue" /\ order' = "closed" /\ UNCHANGED paidEvent
                     ELSE UNCHANGED <<ledger, order, paidEvent>>
          /\ UNCHANGED <<channel, amount, captured, refunded, captureState>>

RequestRefund == /\ ledger = "paid" /\ ledger' = "refundDue"
                 /\ UNCHANGED <<channel, amount, order, captured, refunded, paidEvent, captureState>>

ChannelRefund == /\ channel = "charged" /\ channel' = "refunded" /\ refunded' = refunded + 1
                 /\ UNCHANGED <<amount, order, ledger, captured, paidEvent, captureState>>

RefundReportable == ledger = "refunded" /\ order = "paid"
OriginalBindingValid == orderIdentity = "owned" /\ couponIdentity \in {"unbound", "positive"}
ResolveRefund == /\ RefundReportable /\ lookup = "pending"
                 /\ lookup' = IF OriginalBindingValid THEN "resolved" ELSE "backoff"
                 /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                                captureState, orderIdentity, couponIdentity, refundSent>>
DispatchRefund == /\ lookup = "resolved" /\ refundSent' = TRUE
                  /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                                 captureState, orderIdentity, couponIdentity, lookup>>
Financial == (AcquireUserLock \/ UserCapture \/ RejectStaleUserCapture \/ ProviderCapture
              \/ Expire \/ Notify \/ RequestRefund \/ ChannelRefund) /\ UNCHANGED delivery
Next == Financial \/ ResolveRefund \/ DispatchRefund
Spec == Init /\ [][Next]_vars /\ WF_vars(Notify /\ UNCHANGED delivery)
        /\ WF_vars(ledger = "refundDue" /\ ChannelRefund /\ UNCHANGED delivery)
        /\ WF_vars(ResolveRefund) /\ WF_vars(DispatchRefund)

AtMostOnce == /\ refunded <= captured /\ captured <= 1 /\ paidEvent <= 1
MatchedPayment == order = "paid" => amount = 1 /\ paidEvent = 1
RefundWitness == ledger = "refunded" => channel = "refunded"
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
RefundEventHasPayment == refundSent => RefundReportable
RefundEventHasBinding == refundSent => lookup = "resolved" /\ OriginalBindingValid
RefundEventArrives == (RefundReportable /\ OriginalBindingValid) ~> refundSent
InvalidRefundBacksOff == (RefundReportable /\ ~OriginalBindingValid) ~> (lookup = "backoff")
RefundConverges == ledger = "refundDue" ~> ledger = "refunded"
DeliveryConverges == channel # "empty" ~> ledger # "empty"
====
