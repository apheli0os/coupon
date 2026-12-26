---- MODULE SalesGroupProgress ----
EXTENDS Naturals
Scopes == 1..3
VARIABLES invalid, cursor, failed, completed, sold, committed, attempted
vars == <<invalid, cursor, failed, completed, sold, committed, attempted>>
Init ==
    /\ invalid \in SUBSET Scopes /\ cursor = 1 /\ failed = {}
    /\ completed = {} /\ sold = [i \in Scopes |-> 0]
    /\ committed = FALSE /\ attempted = {}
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
