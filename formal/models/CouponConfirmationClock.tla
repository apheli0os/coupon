---- MODULE CouponConfirmationClock ----
EXTENDS Naturals, FiniteSets

Ids == {1, 2}
Total == Cardinality(Ids)
Accepted(i) == i + 1
VARIABLES clock, delivered, received, stepped, retryAt, attempts, splitQueue
vars == <<clock, delivered, received, stepped, retryAt, attempts, splitQueue>>
Pending == {i \in Ids : delivered[i] = 0}
Init ==
    /\ clock = 3 /\ stepped = FALSE
    /\ delivered = [i \in Ids |-> 0] /\ received = 0
    /\ retryAt = [i \in Ids |-> Accepted(i) + 1]
    /\ attempts = [i \in Ids |-> 0]
    /\ splitQueue = {}

Regress ==
    /\ ~stepped /\ clock' \in 1..2 /\ stepped' = TRUE
    /\ UNCHANGED <<delivered, received, retryAt, attempts, splitQueue>>

Advance ==
    /\ clock < 6 /\ clock' = clock + 1
    /\ UNCHANGED <<stepped, delivered, received, retryAt, attempts, splitQueue>>

Lease(i) ==
    /\ i \in Pending /\ attempts[i] < 2 /\ clock < 6
    /\ retryAt[i] <= clock /\ Accepted(i) <= clock
    /\ attempts' = [attempts EXCEPT ![i] = @ + 1]
    /\ retryAt' = [retryAt EXCEPT ![i] = clock + 1]
    /\ UNCHANGED <<clock, stepped, delivered, received, splitQueue>>

Requeue(i, owner) ==
    /\ owner \in 1..attempts[i]
    /\ IF i \in Pending /\ owner = attempts[i] /\ retryAt[i] > Accepted(i)
       THEN retryAt' = [retryAt EXCEPT ![i] = Accepted(i)]
       ELSE UNCHANGED retryAt
    /\ UNCHANGED <<clock, stepped, delivered, received, attempts, splitQueue>>

Ready(rows) == \A i \in rows \cap Pending : Accepted(i) <= clock
OptimisticReady(rows) ==
    /\ received + Cardinality(rows) <= Total
    /\ rows \subseteq Pending
    /\ Ready(rows)

ApplyConfirm(rows) ==
    IF Ready(rows)
    THEN /\ delivered' = [i \in Ids |-> IF i \in rows \cap Pending THEN clock ELSE delivered[i]]
         /\ received' = received + Cardinality(rows \cap Pending)
         /\ retryAt' = [i \in Ids |-> IF i \in rows THEN 0 ELSE retryAt[i]]
    ELSE /\ UNCHANGED <<delivered, received>>
         /\ retryAt' = [i \in Ids |-> IF i \in rows \cap Pending /\ attempts[i] = 0
                                      THEN Accepted(i) ELSE retryAt[i]]

Confirm(rows) ==
    /\ rows \subseteq Ids /\ rows # {}
    /\ ApplyConfirm(rows)
    /\ UNCHANGED <<clock, stepped, attempts, splitQueue>>

ConfirmOptimistic(rows) ==
    /\ splitQueue = {} /\ rows \subseteq Ids /\ rows # {}
    /\ IF OptimisticReady(rows)
       THEN /\ ApplyConfirm(rows)
            /\ UNCHANGED splitQueue
       ELSE /\ UNCHANGED <<delivered, received, retryAt>>
            /\ splitQueue' = rows
    /\ UNCHANGED <<clock, stepped, attempts>>

FallbackVerify(i) ==
    /\ i \in splitQueue
    /\ ApplyConfirm({i})
    /\ splitQueue' = splitQueue \ {i}
    /\ UNCHANGED <<clock, stepped, attempts>>

Next == Regress \/ Advance
        \/ (\E rows \in SUBSET Ids : Confirm(rows) \/ ConfirmOptimistic(rows))
        \/ (\E i \in Ids : Lease(i) \/ (\E owner \in 1..2 : Requeue(i, owner)) \/ FallbackVerify(i))
Recover == /\ \A i \in Pending : retryAt[i] <= clock
           /\ Confirm(Ids)
FallbackStep == \E i \in splitQueue : FallbackVerify(i)
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance) /\ WF_vars(FallbackStep) /\ WF_vars(Recover)
RetryKept == \A i \in Ids :
    IF i \in Pending THEN retryAt[i] >= Accepted(i) ELSE retryAt[i] = 0
DeliveryOrder == \A i \in Ids \ Pending : delivered[i] >= Accepted(i)
SingleCredit == received = Cardinality(Ids \ Pending)
WithinCapacity == received <= Total
JoinedFallbackIsIndividual ==
    [][(splitQueue # {} /\ splitQueue' # splitQueue) =>
        /\ splitQueue' \subseteq splitQueue
        /\ Cardinality(splitQueue \ splitQueue') = 1
        /\ Pending \ Pending' \subseteq splitQueue \ splitQueue'
        /\ received' = received + Cardinality(Pending \ Pending')
        /\ \A i \in splitQueue' : delivered'[i] = delivered[i] /\ retryAt'[i] = retryAt[i]]_vars
RollbackPreservesState ==
    [][(splitQueue = {} /\ splitQueue' # {}) => UNCHANGED <<delivered, received, retryAt, attempts>>]_vars
OptimisticCommitAtomicity ==
    [][\A rows \in SUBSET Ids :
        (rows # {} /\ splitQueue = {} /\ OptimisticReady(rows) /\ ConfirmOptimistic(rows))
        => (rows \cap Pending' = {} /\ received' = received + Cardinality(rows))]_vars
StaleOwnerCannotShortenLease ==
    [][\A i \in Ids, owner \in 1..2 :
        (owner # attempts[i] /\ Requeue(i, owner)) => UNCHANGED retryAt]_vars
LeaseCannotCredit ==
    [][attempts' # attempts => UNCHANGED <<delivered, received>>]_vars
StableStamp == [][\A i \in Ids \ Pending : delivered'[i] = delivered[i]]_vars
Recovery == <> (Pending = {})
====
