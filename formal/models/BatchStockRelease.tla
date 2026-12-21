---- MODULE BatchStockRelease ----
EXTENDS Naturals, FiniteSets
Workers == {"http","event"}
VARIABLES ordinaryLock, eventDone
Orders == 1..3
VARIABLES step, active, credited, restored, paid, failed
vars == <<step, active, credited, restored, paid, failed, ordinaryLock, eventDone>>
Inventory == {w \in Workers : step[w] \in {"inventory","receipts"}}
Receipts == {w \in Workers : step[w] = "receipts"}
Init ==
    /\ step = [w \in Workers |-> "queued"]
    /\ paid \in SUBSET Orders /\ active = Orders
    /\ credited = 0 /\ restored = {} /\ failed = {}
    /\ ordinaryLock = FALSE /\ eventDone = FALSE
BeginOrdinary ==
    /\ ~ordinaryLock /\ ~eventDone /\ ordinaryLock' = TRUE
    /\ UNCHANGED <<step,active,credited,restored,paid,failed,eventDone>>
CommitOrdinary ==
    /\ ordinaryLock /\ ordinaryLock' = FALSE /\ eventDone' = TRUE
    /\ UNCHANGED <<step,active,credited,restored,paid,failed>>
LockInventory(w) ==
    /\ step[w] = "queued" /\ Inventory = {}
    /\ w = "event" => eventDone
    /\ step' = [step EXCEPT ![w] = "inventory"]
    /\ UNCHANGED <<active,credited,restored,paid,failed>>
LockReceipts(w) ==
    /\ step[w] = "inventory" /\ Receipts = {}
    /\ step' = [step EXCEPT ![w] = "receipts"]
    /\ UNCHANGED <<active,credited,restored,paid,failed>>
Release(w) ==
    /\ step[w] = "receipts"
    /\ LET matched == active \ paid IN
       /\ active' = active \ matched /\ credited' = credited + Cardinality(matched)
       /\ step' = [step EXCEPT ![w] = "done"]
    /\ UNCHANGED <<paid,restored,failed>>
Rollback(w) ==
    /\ step[w] \in {"inventory","receipts"} /\ w \notin failed
    /\ step' = [step EXCEPT ![w] = "queued"] /\ failed' = failed \cup {w}
    /\ UNCHANGED <<active,credited,restored,paid>>
Confirm(id) ==
    /\ id \notin active \cup restored /\ step["http"] = "done"
    /\ restored' = restored \cup {id} /\ UNCHANGED <<step,active,credited,paid,failed>>
Advance == \/ \E w \in Workers : LockInventory(w) \/ LockReceipts(w) \/ Release(w) \/ Rollback(w)
           \/ \E id \in Orders : Confirm(id)
Next == BeginOrdinary \/ CommitOrdinary \/ (Advance /\ UNCHANGED <<ordinaryLock,eventDone>>)
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
OrderedLocks == Receipts \subseteq Inventory /\ Cardinality(Inventory) <= 1
NoMixedScopeLocks == ordinaryLock => "event" \notin Inventory
ReturnAtMostOnce == Cardinality(active) + credited = Cardinality(Orders)
PaidNeverReleased == paid \subseteq active
ConfirmedOnlyAfterCredit == restored \cap active = {}
BothComplete == <>((\A w \in Workers : step[w] = "done") /\ restored = Orders \ paid)
====
