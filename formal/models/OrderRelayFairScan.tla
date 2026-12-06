---- MODULE OrderRelayFairScan ----
EXTENDS Naturals, FiniteSets

VARIABLES after, through, pending, delivered, acknowledged, available, inserted,
          rounds, scanning, blocked
vars == <<after, through, pending, delivered, acknowledged, available, inserted,
          rounds, scanning, blocked>>
Ids == 1..4
First == 1..3
PageSize == 2
MaxRounds == 2
MaxOf(s) == CHOOSE i \in s: \A j \in s: j <= i
Init == /\ after = 0 /\ through = 0
        /\ pending = First /\ delivered = {} /\ acknowledged = {}
        /\ available = {3, 4} /\ inserted = FALSE
        /\ rounds = 0 /\ scanning = TRUE /\ blocked = FALSE
Candidates == {i \in pending: i > after /\ (through = 0 \/ i <= through)}
Page == {i \in Candidates: Cardinality({j \in Candidates: j < i}) < PageSize}
Ackable == Page \cap available
FullPage == Cardinality(Page) = PageSize
Advance == IF ~FullPage
           THEN /\ after' = 0 /\ through' = 0
           ELSE LET ceiling == IF through = 0 THEN MaxOf(pending) ELSE through
                IN IF MaxOf(Page) = ceiling
                   THEN /\ after' = 0 /\ through' = 0
                   ELSE /\ after' = MaxOf(Page) /\ through' = ceiling
Scan == /\ scanning /\ rounds < MaxRounds /\ rounds' = rounds + 1
        /\ Advance /\ \E confirmed \in SUBSET Ackable:
            /\ delivered' = delivered \cup Ackable
            /\ acknowledged' = acknowledged \cup confirmed
            /\ pending' = pending \ confirmed
            /\ LET blockedPage == blocked \/ confirmed # Page
               IN /\ blocked' = (after' # 0 /\ blockedPage)
                  /\ scanning' = (FullPage /\ (after' # 0 \/ ~blockedPage))
        /\ UNCHANGED <<available, inserted>>
NextTick == /\ (~scanning \/ rounds = MaxRounds)
            /\ rounds' = 0 /\ scanning' = TRUE
            /\ UNCHANGED <<after, through, pending, delivered, acknowledged, available, inserted, blocked>>
Insert == /\ ~inserted /\ inserted' = TRUE /\ pending' = pending \cup {4}
          /\ UNCHANGED <<after, through, delivered, acknowledged, available, rounds, scanning, blocked>>
Repair == /\ available # Ids /\ available' = Ids
          /\ UNCHANGED <<after, through, pending, delivered, acknowledged, inserted, rounds, scanning, blocked>>
Spec == Init /\ [][Scan \/ NextTick \/ Insert \/ Repair]_vars /\ WF_vars(Scan) /\ WF_vars(NextTick)
BoundedRounds == rounds \in 0..MaxRounds
BlockedCursor == blocked => after # 0 /\ through # 0
ConfirmedOnlyAfterDelivery == acknowledged \subseteq delivered
PendingRecorded == pending \cup acknowledged = IF inserted THEN Ids ELSE First
HealthyThirdProgress == <> (3 \in delivered)
NewHealthyProgress == inserted ~> (4 \in delivered)
RepairedProgress == (available = Ids) ~> (First \subseteq delivered)
====
