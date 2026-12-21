---- MODULE ReceiptReadRouting ----
EXTENDS Naturals
VARIABLES http, joined, coverage, durable, reply
vars == <<http, joined, coverage, durable, reply>>
Stages == {"orders", "sales"}
QueryReady == http
PurchaseReady == http /\ joined /\ coverage = Stages
Init ==
    /\ http = FALSE /\ joined = FALSE /\ coverage = {}
    /\ durable = FALSE /\ reply = "none"
Reconfigure ==
    /\ http' \in BOOLEAN /\ joined' \in BOOLEAN
    /\ coverage' \in SUBSET Stages
    /\ UNCHANGED <<durable, reply>>
Buy ==
    /\ PurchaseReady
    /\ durable' = TRUE
    /\ UNCHANGED <<http, joined, coverage, reply>>
Lookup(authorized) ==
    /\ reply' = IF ~authorized THEN "denied"
                ELSE IF ~QueryReady THEN "offline"
                ELSE IF durable THEN "original" ELSE "absent"
    /\ UNCHANGED <<http, joined, coverage, durable>>
Next == Reconfigure \/ Buy \/ (\E authorized \in BOOLEAN : Lookup(authorized))
Spec == Init /\ [][Next]_vars
NoBuyDuringOutage == [][~PurchaseReady => UNCHANGED durable]_vars
ReadOnly == [][(\E authorized \in BOOLEAN : Lookup(authorized)) => UNCHANGED durable]_vars
QuerySurvivesLostSales == [][http /\ durable /\ "sales" \notin coverage /\ Lookup(TRUE) => reply' = "original"]_vars
NoAccountLeak == [][Lookup(FALSE) => reply' = "denied"]_vars
====
