---- MODULE MysqlPrimaryRecovery ----
EXTENDS Naturals, FiniteSets
Nodes == {1, 2, 3}
VARIABLES online, primary, epoch, applied, committed
vars == <<online, primary, epoch, applied, committed>>

Init == /\ online = Nodes /\ primary = 1 /\ epoch = 1
        /\ applied = [n \in Nodes |-> {}] /\ committed = {}
Quorum == Cardinality(online) >= 2
Writable == Quorum /\ primary \in online /\ applied[primary] = committed
Write == /\ Writable /\ \E id \in (1..2 \ committed):
             /\ committed' = committed \cup {id}
             /\ applied' = [applied EXCEPT ![primary] = @ \cup {id}]
         /\ UNCHANGED <<online, primary, epoch>>
Toggle == /\ \E n \in Nodes: online' = IF n \in online THEN online \ {n} ELSE online \cup {n}
          /\ UNCHANGED <<applied, primary, epoch, committed>>
Elect == /\ Quorum /\ primary \notin online /\ epoch < 3
         /\ primary' \in online /\ epoch' = epoch + 1 /\ UNCHANGED <<online, applied, committed>>
Apply == /\ \E n \in online: applied' = [applied EXCEPT ![n] = committed]
         /\ UNCHANGED <<online, committed, primary, epoch>>
Next == Write \/ Toggle \/ Elect \/ Apply
Spec == Init /\ [][Next]_vars
ValidViews == /\ primary \in Nodes /\ epoch \in 1..3
              /\ \A n \in Nodes: applied[n] \subseteq committed
ConfirmationFence == [][(committed' # committed) => Writable]_vars
PriorAcksRemain == [][committed \subseteq committed']_vars
ReplicaRetainsApplied == [][\A n \in Nodes: applied[n] \subseteq applied'[n]]_vars
====
