---- MODULE BatchQuotaRead ----
EXTENDS Naturals, FiniteSets

VARIABLES issued, pending, wallet, locked, registered, published
vars == <<issued, pending, wallet, locked, registered, published>>
FusedCounters == <<"fresh", "history", "fallback">>
Claims == 1..4
Buyers == {1, 2}
Owner(id) == CASE id = 4 -> 3 [] id = 3 -> 2 [] OTHER -> 1
Ordinal(id) == IF id = 2 THEN 2 ELSE 1
Request(id) == IF id = 2 THEN "other" ELSE "same"
Init == /\ issued \in SUBSET Claims
        /\ pending \in SUBSET issued
        /\ wallet \in [Buyers -> 0..2]
        /\ locked = FALSE
        /\ registered = {} /\ published = FALSE

Commit(id) == /\ ~locked /\ id \notin issued
              /\ issued' = issued \cup {id} /\ pending' = pending \cup {id}
              /\ UNCHANGED <<wallet, locked>>
Confirm(id) == /\ ~locked /\ id \in pending
               /\ pending' = pending \ {id}
               /\ UNCHANGED <<issued, wallet, locked>>
Lock == /\ ~locked /\ locked' = TRUE /\ UNCHANGED <<issued, pending, wallet, registered, published>>
Register ==
    /\ ~published /\ Cardinality(registered) < 3
    /\ registered' = registered \cup {FusedCounters[Cardinality(registered) + 1]}
    /\ UNCHANGED <<issued, pending, wallet, locked, published>>
Publish ==
    /\ ~published /\ Cardinality(registered) = 3
    /\ published' = TRUE
    /\ UNCHANGED <<issued, pending, wallet, locked, registered>>
Next == \/ Lock \/ Register \/ Publish
        \/ /\ \E id \in Claims : Commit(id) \/ Confirm(id)
           /\ UNCHANGED <<registered, published>>
FusedPublication == published => registered = {"fresh", "history", "fallback"}
Spec == Init /\ [][Next]_vars /\ WF_vars(Lock)

Bigger(a, b) == IF a > b THEN a ELSE b
Owned(buyer) == {id \in issued : Owner(id) = buyer}
Matching(buyer) == {id \in Owned(buyer) : Request(id) = "same"}
MaxOrdinal(ids) == IF ids = {} THEN 0 ELSE
                   CHOOSE n \in {Ordinal(id) : id \in ids} : \A id \in ids : Ordinal(id) <= n
History == {buyer \in Buyers : Owned(buyer) # {}}
Summary == {[user |-> buyer, last |-> MaxOrdinal(Owned(buyer))] : buyer \in History}
CombinedLast(buyer) == IF buyer \in History THEN (CHOOSE row \in Summary : row.user = buyer).last ELSE 0
PendingCount == Cardinality({id \in issued : id \in pending})
Selected(buyer) == \E row \in Summary : row.user = buyer
CombinedReplay(buyer) == IF Selected(buyer) THEN Matching(buyer) ELSE {}
NoSkippedHistory == \A b \in Buyers :
    /\ Selected(b) = (Owned(b) # {})
    /\ (~Selected(b) => Matching(b) = {})
    /\ CombinedReplay(b) = Matching(b)
Available(total) == total - Cardinality(issued \ pending) - PendingCount
Decision(buyer, existing, last, remaining) ==
    IF existing # {} THEN "reuse" ELSE
    IF remaining = 0 THEN "sold" ELSE
    IF Bigger(wallet[buyer], last) >= 2 THEN "limited" ELSE "create"
EquivalentReads ==
    locked => /\ PendingCount = Cardinality(pending)
              /\ \A b \in Buyers :
                  /\ CombinedLast(b) = MaxOrdinal(Owned(b))
                  /\ CombinedReplay(b) = Matching(b)
                  /\ \A total \in Cardinality(issued)..5 :
                      Decision(b, Matching(b), MaxOrdinal(Owned(b)), total - Cardinality(issued)) =
                      Decision(b, CombinedReplay(b), CombinedLast(b), Available(total))
SeenBefore(previous) == {id \in previous : Owner(id) \in Buyers}
EarlyMatch(previous, b) ==
    IF SeenBefore(previous) = {} THEN {}
    ELSE {id \in previous : Owner(id) = b /\ Request(id) = "same"}
SinglePreflightSafety(previous, b) ==
    LET history == previous \cap Owned(b)
        early == IF history = {} THEN {} ELSE previous \cap Matching(b)
        lockedReplay == IF early = {} THEN Matching(b) ELSE early
        position == Bigger(wallet[b], MaxOrdinal(Owned(b)))
    IN /\ early = previous \cap Matching(b)
       /\ lockedReplay = Matching(b)
       /\ (history = {} /\ Matching(b) # {} => lockedReplay # {})
       /\ (wallet[b] >= 2 => position >= 2)
       /\ \A remaining \in 0..1 :
           LET result == IF lockedReplay # {} THEN "reuse" ELSE IF remaining = 0 THEN "sold" ELSE
                         IF position >= 2 THEN "limited" ELSE "create"
           IN result = Decision(b, Matching(b), CombinedLast(b), remaining)
PreflightSafety ==
    locked => \A previous \in SUBSET issued :
        \A b \in Buyers :
            LET early == EarlyMatch(previous, b)
                after == IF early # {} THEN early ELSE CombinedReplay(b)
            IN /\ SinglePreflightSafety(previous, b)
               /\ early = previous \cap Matching(b)
               /\ after = Matching(b)
               /\ \A total \in Cardinality(issued)..5 :
                    Decision(b, after, CombinedLast(b), Available(total)) =
                    Decision(b, Matching(b), MaxOrdinal(Owned(b)), total - Cardinality(issued))
ReadAheadRemainsAdvisory ==
    locked => \A before \in SUBSET issued : SeenBefore(before) = {} =>
        \A b \in Buyers :
           /\ (Matching(b) # {} => Selected(b))
           /\ Bigger(wallet[b], CombinedLast(b)) >= MaxOrdinal(Owned(b))
BucketRows(users) == {row \in Summary : row.user \in users}
BucketReadSafety ==
    locked => \A users \in SUBSET Buyers : \A b \in users :
        LET rows == BucketRows(users)
            mine == {row \in rows : row.user = b}
            ordinal == IF mine = {} THEN 0 ELSE (CHOOSE row \in mine : TRUE).last
            existing == IF mine = {} THEN {} ELSE Matching(b)
        IN /\ Cardinality(mine) <= 1
           /\ ordinal = MaxOrdinal(Owned(b))
           /\ existing = Matching(b)
           /\ \A left \in 0..3 :
                Decision(b, existing, ordinal, left) = Decision(b, Matching(b), MaxOrdinal(Owned(b)), left)
DeliveryRequest(id) == [claim |-> id, buyer |-> Owner(id), key |-> Request(id)]
BoundProof(ids) == {DeliveryRequest(id) : id \in ids \cap issued}
BoundProofMatchesOriginal ==
    \A ids \in SUBSET Claims :
        LET primary == {DeliveryRequest(id) : id \in issued}
            filtered == {row \in primary : row.claim \in ids}
        IN /\ BoundProof(ids) = filtered
           /\ (Cardinality(BoundProof(ids)) = Cardinality(ids)) = (ids \subseteq issued)
           /\ \A row \in BoundProof(ids) : row.buyer = Owner(row.claim) /\ row.key = Request(row.claim)
BucketViewSafety ==
    locked => \A users \in SUBSET Buyers :
        LET hit == \E id \in issued : Owner(id) \in users
            read == IF hit THEN BucketRows(users) ELSE {}
        IN /\ read = BucketRows(users)
           /\ (~hit => \A b \in users : Matching(b) = {} /\ MaxOrdinal(Owned(b)) = 0)
           /\ (hit => \A b \in users : Owned(b) # {} => Selected(b))
FusedView(users) ==
    [history |-> \E id \in issued : Owner(id) \in users,
     priorWallet |-> \E b \in users : wallet[b] > 0]
FusedBucketSafety ==
    locked => \A users \in SUBSET Buyers :
        LET view == FusedView(users)
            fresh == published /\ ~view.history /\ ~view.priorWallet
        IN /\ (fresh <=> (published /\ \A b \in users : wallet[b] = 0 /\ Owned(b) = {}))
           /\ \A b \in users :
               LET replay == IF fresh THEN {} ELSE CombinedReplay(b)
                   position == IF fresh THEN 0 ELSE Bigger(wallet[b], CombinedLast(b))
               IN /\ replay = Matching(b)
                  /\ position = Bigger(wallet[b], MaxOrdinal(Owned(b)))
                  /\ \A remaining \in 0..3 :
                       LET answer == IF replay # {} THEN "reuse" ELSE IF remaining = 0 THEN "sold" ELSE
                                     IF position >= 2 THEN "limited" ELSE "create"
                       IN answer = Decision(b, Matching(b), MaxOrdinal(Owned(b)), remaining)
NoSkippedReplay == Summary = {} => \A b \in Buyers : Matching(b) = {}
NoLostPending == pending \subseteq issued
EventuallyLocked == <>locked
====
