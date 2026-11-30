---- MODULE LocalChannelPayment ----
EXTENDS Naturals

VARIABLES channel, amount, order, ledger, captured, refunded, paidEvent, refundSent
vars == <<channel, amount, order, ledger, captured, refunded, paidEvent, refundSent>>

Init == /\ channel = "empty" /\ amount = 0 /\ order = "open" /\ ledger = "empty"
        /\ captured = 0 /\ refunded = 0 /\ paidEvent = 0 /\ refundSent = FALSE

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
Relay == /\ RefundReportable /\ refundSent' = TRUE
         /\ UNCHANGED <<channel, amount, order, ledger, captured, refunded, paidEvent>>
Financial == (Capture \/ Expire \/ Notify \/ RequestRefund \/ ChannelRefund) /\ UNCHANGED refundSent
Next == Financial \/ Relay
Spec == Init /\ [][Next]_vars /\ WF_vars(Notify /\ UNCHANGED refundSent)
        /\ WF_vars(ledger = "refundDue" /\ ChannelRefund /\ UNCHANGED refundSent) /\ WF_vars(Relay)

AtMostOnce == /\ refunded <= captured /\ captured <= 1 /\ paidEvent <= 1
MatchedPayment == order = "paid" => amount = 1 /\ paidEvent = 1
RefundWitness == ledger = "refunded" => channel = "refunded"
RefundEventHasPayment == refundSent => RefundReportable
RefundEventArrives == RefundReportable ~> refundSent
RefundConverges == ledger = "refundDue" ~> ledger = "refunded"
DeliveryConverges == channel # "empty" ~> ledger # "empty"
====
