---- MODULE LocalChannelPayment ----
EXTENDS Naturals

VARIABLES channel, amount, order, ledger, captured, refunded, paidEvent, refundSent
VARIABLES orderIdentity, couponIdentity, lookup
delivery == <<orderIdentity, couponIdentity, lookup, refundSent>>
vars == <<channel, amount, order, ledger, captured, refunded, paidEvent, delivery>>

Init == /\ channel = "empty" /\ amount = 0 /\ order = "open" /\ ledger = "empty"
        /\ captured = 0 /\ refunded = 0 /\ paidEvent = 0 /\ refundSent = FALSE
        /\ orderIdentity \in {"owned", "missing", "mismatched"}
        /\ couponIdentity \in {"unbound", "positive", "nonpositive"}
        /\ lookup = "pending"

Capture == /\ channel = "empty" /\ channel' = "charged" /\ amount' \in {1, 2}
           /\ captured' = captured + 1 /\ UNCHANGED <<order, ledger, refunded, paidEvent>>

Expire == /\ order = "open" /\ order' = "closed"
          /\ UNCHANGED <<channel, amount, ledger, captured, refunded, paidEvent>>

Notify == /\ channel # "empty"
          /\ IF channel = "refunded"
                THEN /\ ledger' = "refunded" /\ order' = IF order = "open" THEN "closed" ELSE order
                     /\ UNCHANGED paidEvent
                ELSE IF ledger = "empty"
                     THEN IF order = "open" /\ amount = 1
                          THEN /\ ledger' = "paid" /\ order' = "paid" /\ paidEvent' = paidEvent + 1
                          ELSE /\ ledger' = "refundDue" /\ order' = "closed" /\ UNCHANGED paidEvent
                     ELSE UNCHANGED <<ledger, order, paidEvent>>
          /\ UNCHANGED <<channel, amount, captured, refunded>>

RequestRefund == /\ ledger = "paid" /\ ledger' = "refundDue"
                 /\ UNCHANGED <<channel, amount, order, captured, refunded, paidEvent>>

ChannelRefund == /\ channel = "charged" /\ channel' = "refunded" /\ refunded' = refunded + 1
                 /\ UNCHANGED <<amount, order, ledger, captured, paidEvent>>

RefundReportable == ledger = "refunded" /\ order = "paid"
OriginalBindingValid == orderIdentity = "owned" /\ couponIdentity \in {"unbound", "positive"}
ResolveRefund == /\ RefundReportable /\ lookup = "pending"
                 /\ lookup' = IF OriginalBindingValid THEN "resolved" ELSE "backoff"
                 /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                                orderIdentity, couponIdentity, refundSent>>
DispatchRefund == /\ lookup = "resolved" /\ refundSent' = TRUE
                  /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent,
                                 orderIdentity, couponIdentity, lookup>>
Financial == (Capture \/ Expire \/ Notify \/ RequestRefund \/ ChannelRefund) /\ UNCHANGED delivery
Next == Financial \/ ResolveRefund \/ DispatchRefund
Spec == Init /\ [][Next]_vars /\ WF_vars(Notify /\ UNCHANGED delivery)
        /\ WF_vars(ledger = "refundDue" /\ ChannelRefund /\ UNCHANGED delivery)
        /\ WF_vars(ResolveRefund) /\ WF_vars(DispatchRefund)

AtMostOnce == /\ refunded <= captured /\ captured <= 1 /\ paidEvent <= 1
MatchedPayment == order = "paid" => amount = 1 /\ paidEvent = 1
RefundWitness == ledger = "refunded" => channel = "refunded"
RefundEventHasPayment == refundSent => RefundReportable
RefundEventHasBinding == refundSent => lookup = "resolved" /\ OriginalBindingValid
RefundEventArrives == (RefundReportable /\ OriginalBindingValid) ~> refundSent
InvalidRefundBacksOff == (RefundReportable /\ ~OriginalBindingValid) ~> (lookup = "backoff")
RefundConverges == ledger = "refundDue" ~> ledger = "refunded"
DeliveryConverges == channel # "empty" ~> ledger # "empty"
====
