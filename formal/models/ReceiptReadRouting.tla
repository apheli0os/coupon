---- MODULE ReceiptReadRouting ----
EXTENDS Naturals
VARIABLES http, joined, coverage, durable, reply, isolate, failures
vars == <<http, joined, coverage, durable, reply, isolate, failures>>
Open == failures = 2
Stages == {"orders", "sales"}
QueryReady == http
PurchaseReady == http /\ joined /\ coverage = Stages
Init ==
    /\ http = FALSE /\ joined = FALSE /\ coverage = {}
    /\ durable = FALSE /\ reply = "none"
    /\ isolate \in BOOLEAN /\ failures = 0
Reconfigure ==
    /\ http' \in BOOLEAN /\ joined' \in BOOLEAN
    /\ coverage' \in SUBSET Stages
    /\ UNCHANGED <<durable, reply, failures>>
Buy ==
    /\ PurchaseReady
    /\ durable' = TRUE
    /\ UNCHANGED <<http, joined, coverage, reply, failures>>
Lookup(authorized) ==
    /\ (~authorized \/ ~Open)
    /\ failures' = IF authorized /\ ~QueryReady /\ ~isolate THEN failures + 1 ELSE failures
    /\ reply' = IF ~authorized THEN "denied"
                ELSE IF ~QueryReady THEN "offline"
                ELSE IF durable THEN "original" ELSE "absent"
    /\ UNCHANGED <<http, joined, coverage, durable>>
CallFails ==
    /\ ~Open /\ QueryReady
    /\ reply' = "upstreamError" /\ failures' = failures + 1
    /\ UNCHANGED <<http, joined, coverage, durable>>
Refuse ==
    /\ Open /\ reply' = "open"
    /\ UNCHANGED <<http, joined, coverage, durable, failures>>
ReopenProbe ==
    /\ Open /\ failures' = 0
    /\ UNCHANGED <<http, joined, coverage, durable, reply>>
Next == (Reconfigure \/ Buy \/ CallFails \/ Refuse \/ ReopenProbe \/ (\E authorized \in BOOLEAN : Lookup(authorized)))
        /\ UNCHANGED isolate
Spec == Init /\ [][Next]_vars
NoBuyDuringOutage == [][~PurchaseReady => UNCHANGED durable]_vars
ReadOnly == [][(\E authorized \in BOOLEAN : Lookup(authorized)) => UNCHANGED durable]_vars
QuerySurvivesLostSales == [][http /\ durable /\ "sales" \notin coverage /\ Lookup(TRUE) => reply' = "original"]_vars
OnlyMissIsolated == [][isolate /\ ~http /\ Lookup(TRUE) => UNCHANGED failures]_vars
RealFailureCounts == [][CallFails => failures' = failures + 1 /\ UNCHANGED durable]_vars
OpenStopsLookup == [][Open => ~Lookup(TRUE)]_vars
Bounded == failures \in 0..2
NoAccountLeak == [][Lookup(FALSE) => reply' = "denied"]_vars
====
