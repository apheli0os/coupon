---- MODULE CouponTemplateBuckets ----
EXTENDS Naturals, FiniteSets

Buckets == {0, 1}
Buyers == 1..4
BucketOf(u) == u % 2
InitialTotal == 3
MaxTotal == 4
PerUserLimit == 2

VARIABLES total, quota, issued, confirmed, pending, userIssued, increased

vars == <<total, quota, issued, confirmed, pending, userIssued, increased>>

Init ==
    /\ total = InitialTotal
    /\ quota = [b \in Buckets |-> IF b = 0 THEN 2 ELSE 1]
    /\ issued = [b \in Buckets |-> 0]
    /\ confirmed = [b \in Buckets |-> 0]
    /\ pending = [b \in Buckets |-> 0]
    /\ userIssued = [u \in Buyers |-> 0]
    /\ increased = FALSE

BucketBuyers(b) == {u \in Buyers : BucketOf(u) = b}

AdmitBatch(b, group) ==
    /\ group \subseteq BucketBuyers(b)
    /\ group # {}
    /\ LET k == Cardinality(group) IN
           /\ issued[b] + k <= quota[b]
           /\ \A u \in group : userIssued[u] + 1 <= PerUserLimit
           /\ issued' = [issued EXCEPT ![b] = @ + k]
           /\ pending' = [pending EXCEPT ![b] = @ + k]
           /\ userIssued' = [u \in Buyers |-> IF u \in group THEN userIssued[u] + 1 ELSE userIssued[u]]
    /\ UNCHANGED <<total, quota, confirmed, increased>>

ConfirmBatch(b, k) ==
    /\ k \in 1..MaxTotal
    /\ k <= pending[b]
    /\ pending' = [pending EXCEPT ![b] = @ - k]
    /\ confirmed' = [confirmed EXCEPT ![b] = @ + k]
    /\ UNCHANGED <<total, quota, issued, userIssued, increased>>

TransferQuota(fromB, toB, amt) ==
    /\ fromB # toB
    /\ amt \in 1..MaxTotal
    /\ quota[fromB] - issued[fromB] >= amt
    /\ quota' = [quota EXCEPT ![fromB] = @ - amt, ![toB] = @ + amt]
    /\ UNCHANGED <<total, issued, confirmed, pending, userIssued, increased>>

IncreaseTotal(targetB) ==
    /\ ~increased
    /\ total < MaxTotal
    /\ increased' = TRUE
    /\ total' = total + 1
    /\ quota' = [quota EXCEPT ![targetB] = @ + 1]
    /\ UNCHANGED <<issued, confirmed, pending, userIssued>>

Next ==
    \/ \E b \in Buckets : \E group \in SUBSET BucketBuyers(b) : AdmitBatch(b, group)
    \/ \E b \in Buckets, k \in 1..MaxTotal : ConfirmBatch(b, k)
    \/ \E fromB \in Buckets, toB \in Buckets, amt \in 1..MaxTotal : TransferQuota(fromB, toB, amt)
    \/ \E b \in Buckets : IncreaseTotal(b)

Spec == Init /\ [][Next]_vars

QuotaConservation ==
    quota[0] + quota[1] = total

ZeroOversell ==
    /\ \A b \in Buckets : issued[b] <= quota[b]
    /\ issued[0] + issued[1] <= total
    /\ confirmed[0] + confirmed[1] <= issued[0] + issued[1]

PerUserLimitHolds ==
    /\ \A u \in Buyers : userIssued[u] <= PerUserLimit
    /\ userIssued[1] + userIssued[2] + userIssued[3] + userIssued[4] = issued[0] + issued[1]

AccountingConsistent ==
    \A b \in Buckets : issued[b] = confirmed[b] + pending[b]
====
