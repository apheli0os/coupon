---- MODULE OrderRelayFairScan ----
EXTENDS Naturals, FiniteSets

VARIABLES after, through, pending, delivered, acknowledged, available, inserted,
          rounds, scanning, blocked, locked, contended, scope, wakePending, ackBatches, ackRows,
          reuseEnabled, reusable
relay == <<after, through, pending, delivered, acknowledged, available, inserted,
           rounds, scanning, blocked, locked, contended, wakePending, ackBatches, ackRows,
           reuseEnabled, reusable>>
vars == <<relay, scope>>
Ids == 1..4
First == 1..3
PageSize == 2
MaxRounds == 2
MaxOf(s) == CHOOSE i \in s: \A j \in s: j <= i
Init == /\ after = 0 /\ through = 0
        /\ pending = First /\ delivered = {} /\ acknowledged = {}
        /\ available = {3, 4} /\ inserted = FALSE
        /\ rounds = 0 /\ scanning = TRUE /\ blocked = FALSE
        /\ locked = {} /\ contended = {}
        /\ scope \in {"disabled", "outbox"}
        /\ wakePending = FALSE
        /\ ackBatches = 0 /\ ackRows = 0
        /\ reuseEnabled \in BOOLEAN /\ reusable = {}
Candidates == {i \in pending: i > after /\ (through = 0 \/ i <= through)}
CompleteWindow == after = 0 /\ ~blocked /\ Cardinality(pending) < PageSize
FairPage == {i \in Candidates: Cardinality({j \in Candidates: j < i}) < PageSize}
Page == IF CompleteWindow THEN pending ELSE FairPage
BuyerOrder == <<<<1, 1>>, <<5, 2>>, <<5, 1>>, <<1, 2>>>>
Reused == IF reuseEnabled THEN Page \cap reusable ELSE {}
FreshSent == (Page \ Reused) \cap available
Sent == FreshSent \cup Reused
PlanSlots(size) == 1..size
Position(rows, i) == Cardinality({j \in rows : j <= i})
BindOwners(rows) ==
    [slot \in PlanSlots(Cardinality(rows)) |->
        BuyerOrder[CHOOSE i \in rows : Position(rows, i) = slot]]
SentKeys == {BindOwners(Sent)[slot] : slot \in DOMAIN BindOwners(Sent)}
PlanBindsOnlySentRows ==
    /\ SentKeys = {BuyerOrder[i] : i \in Sent}
    /\ Cardinality(SentKeys) = Cardinality(Sent)
Ackable == {i \in pending : BuyerOrder[i] \in SentKeys} \ locked
FullPage == Cardinality(Page) = PageSize
Advance == IF ~FullPage
           THEN /\ after' = 0 /\ through' = 0
           ELSE LET ceiling == IF through = 0 THEN MaxOf(pending) ELSE through
                IN IF MaxOf(Page) = ceiling
                   THEN /\ after' = 0 /\ through' = 0
                   ELSE /\ after' = MaxOf(Page) /\ through' = ceiling
Scan == /\ scope # "idle" /\ scanning /\ rounds < MaxRounds /\ rounds' = rounds + 1
        /\ Advance /\ \E attempted \in SUBSET Ackable, ackCommitted \in BOOLEAN :
            LET confirmed == IF ackCommitted THEN attempted ELSE {}
            IN /\ delivered' = delivered \cup FreshSent
               /\ acknowledged' = acknowledged \cup confirmed
               /\ pending' = pending \ confirmed
               /\ ackBatches' = IF confirmed # {} THEN ackBatches + 1 ELSE ackBatches
               /\ ackRows' = ackRows + Cardinality(confirmed)
               /\ reusable' = IF reuseEnabled
                              THEN (reusable \ (Reused \cup confirmed))
                                   \cup (IF ackCommitted THEN FreshSent \cap locked ELSE {})
                              ELSE {}
               /\ LET blockedPage == blocked \/ confirmed # Page
                  IN /\ blocked' = (after' # 0 /\ blockedPage)
                     /\ scanning' = (FullPage /\ (after' # 0 \/ ~blockedPage))
        /\ UNCHANGED <<available, inserted, locked, contended, wakePending, reuseEnabled>>
ReturnFromSweep ==
            /\ scope # "idle" /\ (~scanning \/ rounds = MaxRounds)
            /\ scope' = "idle"
            /\ UNCHANGED relay
WakeTick == /\ scope = "idle" /\ wakePending
            /\ scope' \in {"disabled", "outbox"}
            /\ rounds' = 0 /\ scanning' = TRUE /\ wakePending' = FALSE
            /\ UNCHANGED <<after, through, pending, delivered, acknowledged, available, inserted, blocked, locked, contended, ackBatches, ackRows, reuseEnabled, reusable>>
WakeRejected ==
            /\ wakePending
            /\ wakePending' = FALSE
            /\ UNCHANGED <<after, through, pending, delivered, acknowledged, available, inserted, rounds, scanning, blocked, locked, contended, scope, ackBatches, ackRows, reuseEnabled, reusable>>
PollTick == /\ scope = "idle" /\ ~wakePending /\ pending # {}
            /\ scope' \in {"disabled", "outbox"}
            /\ rounds' = 0 /\ scanning' = TRUE
            /\ UNCHANGED <<after, through, pending, delivered, acknowledged, available, inserted, blocked, locked, contended, wakePending, ackBatches, ackRows, reuseEnabled, reusable>>
Insert == /\ ~inserted /\ inserted' = TRUE /\ pending' = pending \cup {4}
          /\ wakePending' = TRUE
          /\ UNCHANGED <<after, through, delivered, acknowledged, available, rounds, scanning, blocked, locked, contended, ackBatches, ackRows, reuseEnabled, reusable>>
Repair == /\ available # Ids /\ available' = Ids
          /\ UNCHANGED <<after, through, pending, delivered, acknowledged, inserted, rounds, scanning, blocked, locked, contended, wakePending, ackBatches, ackRows, reuseEnabled, reusable>>
AcquireLock(i) ==
          /\ i \in pending /\ i \notin contended /\ locked = {}
          /\ locked' = {i} /\ contended' = contended \cup {i}
          /\ UNCHANGED <<after, through, pending, delivered, acknowledged, available, inserted, rounds, scanning, blocked, wakePending, ackBatches, ackRows, reuseEnabled, reusable>>
ReleaseAllLocks ==
          /\ locked # {}
          /\ locked' = {}
          /\ UNCHANGED <<after, through, pending, delivered, acknowledged, available, inserted, rounds, scanning, blocked, contended, wakePending, ackBatches, ackRows, reuseEnabled, reusable>>
ExpireReusable ==
          /\ reusable # {}
          /\ \E gone \in (SUBSET reusable) \ {{}} : reusable' = reusable \ gone
          /\ UNCHANGED <<after, through, pending, delivered, acknowledged, available, inserted, rounds, scanning, blocked, locked, contended, wakePending, ackBatches, ackRows, reuseEnabled>>
RelayStep == Scan \/ Insert \/ Repair \/ (\E i \in Ids : AcquireLock(i)) \/ ReleaseAllLocks \/ ExpireReusable
EmptyProbe == /\ scope = "idle" /\ pending = {} /\ ~wakePending /\ UNCHANGED vars
Next == (RelayStep /\ UNCHANGED scope) \/ ReturnFromSweep \/ WakeTick \/ WakeRejected \/ PollTick \/ EmptyProbe
Spec == Init /\ [][Next]_vars
        /\ WF_relay(Scan) /\ WF_vars(ReturnFromSweep) /\ WF_vars(WakeTick) /\ WF_vars(PollTick) /\ WF_relay(ReleaseAllLocks)
ScopeReleased == (scope = "outbox") ~> (scope = "idle")
SweepOwnsScope == scanning /\ rounds < MaxRounds => scope # "idle"
BoundedRounds == rounds \in 0..MaxRounds
BlockedCursor == blocked => after # 0 /\ through # 0
WindowPreservesProgress == Page = FairPage
MixedOwnerScope ==
    [][acknowledged' # acknowledged =>
        /\ acknowledged' \ acknowledged \subseteq Sent
        /\ \A row \in acknowledged' \ acknowledged : BuyerOrder[row] \in SentKeys /\ row \notin locked]_vars
ExactOwnerAcknowledgment == Ackable \subseteq Sent
ConfirmedOnlyAfterDelivery == acknowledged \subseteq delivered
SkipLockedNeverAcksLocked == (acknowledged \cap locked) = {}
PendingRecorded == pending \cup acknowledged = IF inserted THEN Ids ELSE First
DirectInsertPreservesExactPending == inserted => (4 \in pending \/ 4 \in acknowledged)
AckMetricsExact ==
    /\ ackRows = Cardinality(acknowledged)
    /\ ackBatches <= ackRows
    /\ (ackRows = 0 => ackBatches = 0)
FailedBatchNeverCounted ==
    [][ /\ (acknowledged' = acknowledged => (ackBatches' = ackBatches /\ ackRows' = ackRows))
        /\ (acknowledged' # acknowledged =>
            (ackBatches' = ackBatches + 1 /\ ackRows' = ackRows + Cardinality(acknowledged' \ acknowledged))) ]_vars
ReuseOnlyConfirmedDelivery ==
    /\ reusable \subseteq (delivered \cap pending)
    /\ (~reuseEnabled => reusable = {})
ReuseAtMostOnceAndNoFailureCache ==
    [][ /\ (reusable' \ reusable \subseteq (FreshSent \cap locked))
        /\ (rounds' = rounds + 1 => (\A i \in Reused : i \notin reusable')) ]_vars
HealthyThirdProgress == <> (3 \in delivered)
NewHealthyProgress == inserted ~> (4 \in delivered)
RepairedProgress == (available = Ids /\ locked = {}) ~> (First \subseteq delivered)
====
