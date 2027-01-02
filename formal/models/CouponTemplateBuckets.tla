---- MODULE CouponTemplateBuckets ----
EXTENDS Naturals, FiniteSets

Buckets == {0, 1}
Buyers == 1..4
BucketOf(u) == u % 2
AdmissionRoute(u, redis, hot, n) ==
    [stock |-> IF redis THEN 0 ELSE BucketOf(u), lane |-> IF redis /\ hot THEN u % n ELSE 0]
DeliveryLaneIsolation ==
    \A u \in Buyers, hot \in BOOLEAN, n \in {1, 2} :
        /\ AdmissionRoute(u, TRUE, hot, n).stock = 0
        /\ AdmissionRoute(u, FALSE, hot, n) = [stock |-> BucketOf(u), lane |-> 0]
        /\ AdmissionRoute(u, TRUE, hot, n).lane \in 0..(n - 1)
ASSUME DeliveryLaneIsolation
DeliveryPartition(u, offset) == (BucketOf(u) + offset) % Cardinality(Buckets)
BucketAffinity ==
    \A offset \in Buckets, u,v \in Buyers :
        /\ DeliveryPartition(u, offset) \in Buckets
        /\ (DeliveryPartition(u, offset) = DeliveryPartition(v, offset)) = (BucketOf(u) = BucketOf(v))
PartitionInBlock(u, offset, span) ==
    DeliveryPartition(u, offset) * span + ((u \div Cardinality(Buckets)) % span)
PartitionBlocks ==
    \A span \in {1, 4}, offset \in Buckets :
        LET sample == 1..(Cardinality(Buckets) * span)
            image == {PartitionInBlock(u, offset, span) : u \in sample}
        IN /\ image = 0..(Cardinality(Buckets) * span - 1)
           /\ \A u \in sample :
               /\ PartitionInBlock(u, offset, 1) = DeliveryPartition(u, offset)
               /\ PartitionInBlock(u, offset, span) \div span = DeliveryPartition(u, offset)
               /\ \A v \in sample : (BucketOf(u) = BucketOf(v)) =
                    (PartitionInBlock(u, offset, span) \div span = PartitionInBlock(v, offset, span) \div span)
ASSUME PartitionBlocks

InitialTotal == 3
MaxTotal == 4
PerUserLimit == 2

VARIABLES total, quota, issued, confirmed, pending, userIssued, increased, redisAuthority

vars == <<total, quota, issued, confirmed, pending, userIssued, increased, redisAuthority>>

Init ==
    /\ total = InitialTotal
    /\ redisAuthority \in BOOLEAN
    /\ quota = [b \in Buckets |-> IF b = 0 THEN 2 ELSE 1]
    /\ issued = [b \in Buckets |-> 0]
    /\ confirmed = [b \in Buckets |-> 0]
    /\ pending = [b \in Buckets |-> 0]
    /\ userIssued = [u \in Buyers |-> 0]
    /\ increased = FALSE

BucketBuyers(b) == {u \in Buyers : BucketOf(u) = b}
Remaining(b) == quota[b] - issued[b]

CollectPeers(leader, waiting) == {leader} \cup (waiting \cap BucketBuyers(BucketOf(leader)))
FirstRequestIsolation ==
    \A leader \in Buyers, waiting \in SUBSET Buyers :
        LET batch == CollectPeers(leader, waiting)
        IN /\ leader \in batch
           /\ batch \subseteq BucketBuyers(BucketOf(leader))
           /\ (batch = {leader} <=> (waiting \ {leader}) \cap BucketBuyers(BucketOf(leader)) = {})
ASSUME FirstRequestIsolation

FusedAttempt(free, demand, history, wallets, active) ==
    LET users == {u \in {1, 2} : demand[u] > 0}
        requested == demand[1] + demand[2]
        reserved == IF requested <= free THEN requested ELSE 0
        read == reserved > 0
        prior == (users \cap history) # {} \/ (users \cap wallets) # {}
        allowed == \A u \in users : demand[u] <= PerUserLimit
        proceed == read /\ active /\ ~prior /\ allowed
    IN [read |-> read, rollback |-> reserved > 0 /\ ~proceed,
        write |-> proceed, after |-> IF proceed THEN free - reserved ELSE free]

FusedRollback ==
    \A free \in 0..MaxTotal, demand \in [{1, 2} -> 0..(PerUserLimit + 1)],
       history \in SUBSET {1, 2}, wallets \in SUBSET {1, 2}, active \in BOOLEAN :
        LET result == FusedAttempt(free, demand, history, wallets, active)
            count == demand[1] + demand[2]
            clean == \A u \in {1, 2} : demand[u] > 0 =>
                       u \notin history \cup wallets /\ demand[u] <= PerUserLimit
        IN /\ (result.read <=> count > 0 /\ count <= free)
           /\ (result.write <=> result.read /\ active /\ clean)
           /\ (result.write => ~result.rollback /\ result.after + count = free)
           /\ (~result.write => result.after = free /\ (result.read => result.rollback))
ASSUME FusedRollback

AdmitBatch(b, group) ==
    /\ group \subseteq BucketBuyers(b)
    /\ \E leader \in group : group = CollectPeers(leader, group \ {leader})
    /\ LET k == Cardinality(group)
           rem == Remaining(b)
           n == IF rem >= k THEN k ELSE rem IN
           /\ n > 0
           /\ \E admitted \in SUBSET group :
                /\ Cardinality(admitted) = n
                /\ \A u \in admitted : userIssued[u] + 1 <= PerUserLimit
                /\ issued' = [issued EXCEPT ![b] = @ + n]
                /\ pending' = [pending EXCEPT ![b] = @ + n]
                /\ userIssued' = [u \in Buyers |-> IF u \in admitted THEN userIssued[u] + 1 ELSE userIssued[u]]
    /\ UNCHANGED <<total, quota, confirmed, increased>>

BorrowOnEmpty(targetB, donorB) ==
    /\ targetB # donorB
    /\ Remaining(targetB) = 0
    /\ Remaining(donorB) > 0
    /\ \E needed \in 1..MaxTotal :
        LET locked == Remaining(donorB)
            half == (locked + 1) \div 2
            want == IF needed > half THEN needed ELSE half
            take == IF locked < want THEN locked ELSE want IN
            quota' = [quota EXCEPT ![donorB] = @ - take, ![targetB] = @ + take]
    /\ UNCHANGED <<total, issued, confirmed, pending, userIssued, increased>>

Attempt(requested, due, creditedCount, capacity) ==
    LET matched == requested \cap due
        count == Cardinality(requested)
        bucketWrite == matched = requested
        commit == bucketWrite /\ creditedCount + count <= capacity
    IN [templateDelta |-> IF commit THEN count ELSE 0,
        bucketWrite |-> bucketWrite,
        bucketDelta |-> IF commit THEN count ELSE 0,
        remaining |-> IF commit THEN due \ matched ELSE due]

OptimisticConfirmOrder ==
    \A due \in SUBSET Buyers, requested \in SUBSET Buyers, free \in 0..MaxTotal :
        LET step == Attempt(requested, due, 0, free)
        IN /\ (~(requested \subseteq due) => ~step.bucketWrite)
           /\ ((~step.bucketWrite \/ free < Cardinality(requested))
                => step.remaining = due /\ step.bucketDelta = 0 /\ step.templateDelta = 0)
           /\ step.templateDelta = Cardinality(due \ step.remaining)
           /\ step.bucketDelta = step.templateDelta
           /\ (requested \subseteq due /\ free >= Cardinality(requested) => step.remaining = due \ requested)
ASSUME OptimisticConfirmOrder

BucketCountSum ==
    \A group \in SUBSET Buyers :
        Cardinality({u \in group : BucketOf(u) = 0}) + Cardinality({u \in group : BucketOf(u) = 1})
            = Cardinality(group)
ASSUME BucketCountSum

ConfirmBatch(counts) ==
    /\ counts \in [Buckets -> 0..MaxTotal]
    /\ \E b \in Buckets : counts[b] > 0
    /\ \A b \in Buckets : counts[b] <= pending[b] /\ confirmed[b] + counts[b] <= issued[b]
    /\ pending' = [b \in Buckets |-> pending[b] - counts[b]]
    /\ confirmed' = [b \in Buckets |-> confirmed[b] + counts[b]]
    /\ UNCHANGED <<total, quota, issued, userIssued, increased>>

TransferQuota(fromB, toB, amt) ==
    /\ fromB # toB
    /\ amt \in 1..MaxTotal
    /\ Remaining(fromB) >= amt
    /\ quota' = [quota EXCEPT ![fromB] = @ - amt, ![toB] = @ + amt]
    /\ UNCHANGED <<total, issued, confirmed, pending, userIssued, increased>>

IncreaseTotal(targetB) ==
    /\ ~increased
    /\ total < MaxTotal
    /\ increased' = TRUE
    /\ total' = total + 1
    /\ quota' = [quota EXCEPT ![targetB] = @ + 1]
    /\ UNCHANGED <<issued, confirmed, pending, userIssued>>

BucketActions ==
    \/ \E b \in Buckets : \E group \in SUBSET BucketBuyers(b) : AdmitBatch(b, group)
    \/ \E targetB \in Buckets, donorB \in Buckets : BorrowOnEmpty(targetB, donorB)
    \/ \E counts \in [Buckets -> 0..MaxTotal] : ConfirmBatch(counts)
    \/ \E fromB \in Buckets, toB \in Buckets, amt \in 1..MaxTotal : TransferQuota(fromB, toB, amt)
    \/ \E b \in Buckets : IncreaseTotal(b)

Next == /\ ~redisAuthority /\ BucketActions /\ UNCHANGED redisAuthority

Spec == Init /\ [][Next]_vars

RedisActivityCannotSpendBuckets ==
    redisAuthority => /\ total = InitialTotal /\ ~increased
                      /\ \A b \in Buckets : issued[b] = 0 /\ confirmed[b] = 0 /\ pending[b] = 0

OneLanePerAdmission ==
    [][issued' # issued =>
        \E b \in Buckets :
            /\ issued'[b] > issued[b]
            /\ \A other \in Buckets \ {b} : issued'[other] = issued[other]
            /\ \A u \in Buyers \ BucketBuyers(b) : userIssued'[u] = userIssued[u]]_vars

CheckedOrdinal(u, before) == IF before >= userIssued[u] THEN before ELSE userIssued[u]
LockedBucketRecheck ==
    \A b \in Buckets : \A u \in BucketBuyers(b) :
        \A before \in 0..PerUserLimit :
            LET ordinal == CheckedOrdinal(u, before)
            IN /\ ordinal >= before /\ ordinal >= userIssued[u]
               /\ (ordinal < PerUserLimit => userIssued[u] + 1 <= PerUserLimit)
               /\ (before < userIssued[u] => ordinal = userIssued[u])

OnlyCommittedCreators ==
    [][\A u \in Buyers : userIssued'[u] # userIssued[u] =>
        /\ userIssued'[u] = userIssued[u] + 1
        /\ issued'[BucketOf(u)] > issued[BucketOf(u)]
        /\ issued'[BucketOf(u)] <= quota[BucketOf(u)]
        /\ userIssued[u] < PerUserLimit]_vars

BucketIdentity ==
    \A b \in Buckets : issued[b] = userIssued[b + 2] + userIssued[IF b = 0 THEN 4 ELSE 1]

QuotaConservation ==
    quota[0] + quota[1] = total

ZeroOversell ==
    /\ \A b \in Buckets : issued[b] <= quota[b]
    /\ issued[0] + issued[1] <= total
    /\ confirmed[0] + confirmed[1] <= issued[0] + issued[1]
    /\ \A b \in Buckets : confirmed[b] <= issued[b]

PerUserLimitHolds ==
    /\ \A u \in Buyers : userIssued[u] <= PerUserLimit
    /\ userIssued[1] + userIssued[2] + userIssued[3] + userIssued[4] = issued[0] + issued[1]

AccountingConsistent ==
    \A b \in Buckets : issued[b] = confirmed[b] + pending[b]

BorrowAvailableWhenSkewed ==
    \A b \in Buckets :
        (Remaining(b) = 0 /\ (\E d \in Buckets \ {b} : Remaining(d) > 0)) =>
            (\E d \in Buckets \ {b} : ENABLED BorrowOnEmpty(b, d))
====
