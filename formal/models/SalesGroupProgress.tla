---- MODULE SalesGroupProgress ----
EXTENDS Integers, FiniteSets
Scopes == 1..3
VARIABLES invalid, cursor, failed, completed, sold, committed, attempted
vars == <<invalid, cursor, failed, completed, sold, committed, attempted>>
Init ==
    /\ invalid \in SUBSET Scopes /\ cursor = 1 /\ failed = {}
    /\ completed = {} /\ sold = [i \in Scopes |-> 0]
    /\ committed = FALSE /\ attempted = {}
Keys == 1..2
FastAttempt(current, incoming) == [k \in Keys |-> IF k \in incoming THEN 1 ELSE current[k]]
Unseen(current, incoming) == {k \in incoming : current[k] = -1}
Credited(current) == Cardinality({k \in Keys : current[k] = 1})
Reconcile(current, incoming) == FastAttempt(current, Unseen(current, incoming))
FullWrite(current, incoming, inserted) ==
    IF inserted = incoming /\ inserted = Unseen(current, incoming)
    THEN FastAttempt(current, incoming) ELSE current
NoPartialCredit ==
    \A current \in [Keys -> {-1,0,1}], incoming \in SUBSET Keys :
      \A inserted \in SUBSET incoming :
        LET result == FullWrite(current, incoming, inserted)
            repaired == Reconcile(result, incoming)
        IN /\ (inserted # incoming => result = current)
           /\ (Unseen(current, incoming) # incoming => result = current)
           /\ repaired = Reconcile(current, incoming)
           /\ Credited(repaired) = Credited(current) + Cardinality(Unseen(current, incoming))
           /\ \A k \in Keys : current[k] = 0 => repaired[k] = 0
ProcessGroup ==
    /\ cursor \in Scopes /\ ~committed
    /\ attempted' = attempted \cup {cursor} /\ cursor' = cursor + 1
    /\ IF cursor \in invalid
       THEN /\ failed' = failed \cup {cursor}
            /\ UNCHANGED <<completed, sold>>
       ELSE /\ completed' = completed \cup {cursor}
            /\ sold' = IF cursor \in completed THEN sold ELSE [sold EXCEPT ![cursor] = @ + 1]
            /\ UNCHANGED failed
    /\ UNCHANGED <<invalid, committed>>
FinishBatch ==
    /\ cursor = 4 /\ ~committed
    /\ committed' = (failed = {}) /\ cursor' = 1 /\ failed' = {}
    /\ attempted' = {}
    /\ UNCHANGED <<invalid, sold, completed>>
Repair ==
    /\ invalid # {} /\ invalid' = {}
    /\ UNCHANGED <<cursor, failed, completed, sold, committed, attempted>>
Next == ProcessGroup \/ FinishBatch \/ Repair \/ (committed /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(ProcessGroup) /\ WF_vars(FinishBatch)
HealthyGroupsAttempted == cursor = 4 => attempted = Scopes
NoFalseAck == committed => completed = Scopes
OncePerOrder == \A i \in Scopes : sold[i] = IF i \in completed THEN 1 ELSE 0
NotifyAfterSuccess == [][(FinishBatch /\ committed') => (failed = {} /\ completed = Scopes)]_vars
HealthyConfirmed == \A i \in Scopes : (i \notin invalid) ~> (i \in completed)
AfterRepair == (invalid = {}) ~> committed
====
