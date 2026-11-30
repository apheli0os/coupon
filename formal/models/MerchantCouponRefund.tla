---- MODULE MerchantCouponRefund ----
EXTENDS Naturals
Orders == {1, 2}
VARIABLES issuer, ledger, wallet, bound
vars == <<issuer, ledger, wallet, bound>>

Init ==
    /\ issuer \in {0, 1, 2}
    /\ ledger = [o \in Orders |-> "new"]
    /\ wallet = "available" /\ bound = 0

Lock(o) ==
    /\ wallet = "available" /\ ledger[o] = "new"
    /\ issuer \in {0, o}
    /\ ledger' = [ledger EXCEPT ![o] = "locked"]
    /\ wallet' = "locked" /\ bound' = o /\ UNCHANGED issuer

DeliverPaid(o) ==
    /\ ledger[o] = "locked" /\ bound = o
    /\ ledger' = [ledger EXCEPT ![o] = "settled"]
    /\ wallet' = "used" /\ UNCHANGED <<issuer, bound>>

DeliverRefund(o) ==
    /\ ledger[o] \in {"locked", "settled"} /\ bound = o
    /\ ledger' = [ledger EXCEPT ![o] = "refunded"]
    /\ wallet' = "available" /\ bound' = 0 /\ UNCHANGED issuer

Next == \E o \in Orders : Lock(o) \/ DeliverPaid(o) \/ DeliverRefund(o)
Spec == Init /\ [][Next]_vars
RightIssuer == \A o \in Orders : ledger[o] # "new" => issuer \in {0, o}
WalletMatches == /\ (bound = 0) <=> (wallet = "available")
                  /\ \A o \in Orders :
                         /\ (ledger[o] = "locked") <=> (bound = o /\ wallet = "locked")
                         /\ (ledger[o] = "settled") <=> (bound = o /\ wallet = "used")
RefundFinal == \A o \in Orders : [](ledger[o] = "refunded" => [](ledger[o] = "refunded"))
====
