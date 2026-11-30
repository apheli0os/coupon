---- MODULE OrderRelayFairScan ----
EXTENDS Naturals, FiniteSets

VARIABLES after, through, pending, delivered, acknowledged, available, inserted
vars == <<after, through, pending, delivered, acknowledged, available, inserted>>
Ids == 1..4
First == 1..3
MaxOf(s) == CHOOSE i \in s: \A j \in s: j <= i
Init == /\ after = 0 /\ through = 0
        /\ pending = First /\ delivered = {} /\ acknowledged = {}
        /\ available = {3, 4} /\ inserted = FALSE
Candidates == {i \in pending: i > after /\ (through = 0 \/ i <= through)}
Page == {i \in Candidates: Cardinality({j \in Candidates: j < i}) < 2}
Ackable == Page \cap available
Advance == IF Cardinality(Page) < 2
           THEN /\ after' = 0 /\ through' = 0
           ELSE LET ceiling == IF through = 0 THEN MaxOf(pending) ELSE through
                IN IF MaxOf(Page) = ceiling
                   THEN /\ after' = 0 /\ through' = 0
                   ELSE /\ after' = MaxOf(Page) /\ through' = ceiling
Scan == /\ Advance /\ \E confirmed \in SUBSET Ackable:
            /\ delivered' = delivered \cup Ackable
            /\ acknowledged' = acknowledged \cup confirmed
            /\ pending' = pending \ confirmed
        /\ UNCHANGED <<available, inserted>>
Insert == /\ ~inserted /\ inserted' = TRUE /\ pending' = pending \cup {4}
          /\ UNCHANGED <<after, through, delivered, acknowledged, available>>
Repair == /\ available # Ids /\ available' = Ids
          /\ UNCHANGED <<after, through, pending, delivered, acknowledged, inserted>>
Spec == Init /\ [][Scan \/ Insert \/ Repair]_vars /\ WF_vars(Scan)
ConfirmedOnlyAfterDelivery == acknowledged \subseteq delivered
PendingRecorded == pending \cup acknowledged = IF inserted THEN Ids ELSE First
HealthyThirdProgress == <> (3 \in delivered)
NewHealthyProgress == inserted ~> (4 \in delivered)
RepairedProgress == (available = Ids) ~> (First \subseteq delivered)
====
