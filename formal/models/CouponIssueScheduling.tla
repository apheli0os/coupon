---- MODULE CouponIssueScheduling ----
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS MaxInflight, BatchSize, Parallelism
Requests == 1..4
Key(i) == IF i = 4 THEN 1 ELSE i
Members(s) == {s[i] : i \in DOMAIN s}
Keys(S) == {Key(i) : i \in S}

VARIABLES queue, batch, resolved, withdrawn, creators, running, failed, delivered, result, gateOwner, confirmWaiters, prefetchState, prefetched, shardReads
VARIABLE window, limit, peak, verified, threshold, collectFirst
work == <<queue, batch, resolved, withdrawn, creators, running, failed, delivered, result, gateOwner, confirmWaiters, prefetchState, prefetched, shardReads>>
vars == <<work, window, limit, peak, verified, threshold, collectFirst>>
FirstOccurrence(group, pos) ==
  \A earlier \in 1..(pos - 1) : Key(group[earlier]) # Key(group[pos])
DirectBatchIdentity ==
  \A group \in [1..BatchSize -> Requests] :
    LET first == {p \in DOMAIN group : FirstOccurrence(group, p)}
        allKeys == Keys(Members(group))
    IN /\ {Key(group[p]) : p \in first} = allKeys
       /\ Cardinality(first) = Cardinality(allKeys)
ASSUME DirectBatchIdentity
RedisQueues(ids, hot, n) ==
    [q \in 0..(n - 1) |-> {i \in ids : (IF i \in hot THEN Key(i) % n ELSE 0) = q}]
SharedAdmissionBudget ==
    \A ids, hot \in SUBSET Requests, n \in {1, 2} :
        LET lanes == RedisQueues(ids, hot, n)
            occupied == Cardinality(lanes[0]) + (IF n = 1 THEN 0 ELSE Cardinality(lanes[1]))
        IN /\ occupied = Cardinality(ids)
           /\ (occupied < MaxInflight <=> Cardinality(ids) < MaxInflight)
           /\ \A i,j \in ids \cap hot : Key(i) = Key(j) => (i \in lanes[0] <=> j \in lanes[0])
ASSUME SharedAdmissionBudget
CollectionMin(enabled, striped, direct, synchronous) ==
    IF enabled /\ synchronous /\ (striped \/ direct) THEN 1 ELSE 2
FirstArrivalIsolation ==
  \A enabled, striped, direct, synchronous \in BOOLEAN :
    LET min == CollectionMin(enabled, striped, direct, synchronous)
    IN /\ ((~enabled \/ ~synchronous \/ (~striped /\ ~direct)) => min = 2)
       /\ (enabled /\ synchronous /\ direct => min = 1)
       /\ (enabled /\ synchronous /\ striped => min = 1)
ASSUME FirstArrivalIsolation
MinimumToCollect == IF collectFirst THEN 1 ELSE 2
WakeAt == IF limit <= threshold THEN limit ELSE threshold
Candidate(queueAtRead, taken, finished, sameTemplate) ==
    IF finished /\ sameTemplate /\ queueAtRead = taken /\ Len(taken) = BatchSize
    THEN Members(queueAtRead) ELSE {}
SnapshotSafety ==
    \A prior \in [1..BatchSize -> Requests], taken \in [1..BatchSize -> Requests] :
      \A done, same \in BOOLEAN :
        LET applied == Candidate(prior, taken, done, same)
        IN /\ (applied # {} => (done /\ same /\ taken = prior /\ applied = Members(taken)))
           /\ ((\E i \in DOMAIN prior : prior[i] # taken[i] /\ Key(prior[i]) = Key(taken[i])) => applied = {})
ASSUME SnapshotSafety
Inflight == Members(queue) \cup Members(batch)
Issued == Keys(creators)
Ready == Issued \ (running \cup failed \cup delivered)

Init ==
  /\ verified = [s \in Keys(Requests) |-> 0]
  /\ peak = 0
  /\ limit \in BatchSize..MaxInflight
  /\ collectFirst \in BOOLEAN
  /\ threshold \in 2..MaxInflight
  /\ window = "idle"
  /\ queue = <<>> /\ batch = <<>> /\ resolved = {} /\ withdrawn = {} /\ creators = {}
  /\ running = {} /\ failed = {} /\ delivered = {} /\ result = "open"
  /\ gateOwner = "idle" /\ confirmWaiters = <<>>
  /\ prefetchState \in {"bypass", "idle"} /\ prefetched = {} /\ shardReads = {}

Arrive(i) ==
  /\ i \notin (Inflight \cup resolved)
  /\ Cardinality(Inflight) < MaxInflight
  /\ queue' = Append(queue, i)
  /\ UNCHANGED <<batch, resolved, withdrawn, creators, running, failed, delivered, result, gateOwner, confirmWaiters, prefetchState, prefetched, shardReads>>

Withdraw(j) ==
  /\ j \in DOMAIN queue /\ (Len(batch) > 0 \/ j > 1)
  /\ queue' = SubSeq(queue, 1, j - 1) \o SubSeq(queue, j + 1, Len(queue))
  /\ resolved' = resolved \cup {queue[j]}
  /\ withdrawn' = withdrawn \cup {queue[j]}
  /\ UNCHANGED <<batch, creators, running, failed, delivered, result, gateOwner, confirmWaiters, prefetchState, prefetched, shardReads>>

ExpireScheduledHead ==
  /\ window = "idle" /\ Len(batch) = 0 /\ Len(queue) > 0
  /\ queue' = Tail(queue)
  /\ resolved' = resolved \cup {Head(queue)}
  /\ withdrawn' = withdrawn \cup {Head(queue)}
  /\ UNCHANGED <<batch, creators, running, failed, delivered, result, gateOwner, confirmWaiters, prefetchState, prefetched, shardReads>>

DispatchRejected ==
  /\ window = "idle" /\ Len(batch) = 0 /\ Len(queue) > 0
  /\ queue' = <<>>
  /\ resolved' = resolved \cup Members(queue)
  /\ withdrawn' = withdrawn \cup Members(queue)
  /\ UNCHANGED <<batch, creators, running, failed, delivered, result, gateOwner, confirmWaiters, prefetchState, prefetched, shardReads>>

Lead ==
  /\ window # "collect"
  /\ Len(batch) = 0 /\ Len(queue) > 0
  /\ LET n == IF Len(queue) <= limit THEN Len(queue) ELSE limit
     IN /\ batch' = SubSeq(queue, 1, n)
        /\ queue' = SubSeq(queue, n + 1, Len(queue))
  /\ UNCHANGED <<gateOwner, resolved, withdrawn, creators, running, failed, delivered, result, confirmWaiters, prefetchState, prefetched, shardReads>>

AcquireAdmissionGate ==
  /\ Len(batch) > 0 /\ gateOwner = "idle"
  /\ gateOwner' = "admit"
  /\ UNCHANGED <<queue, batch, resolved, withdrawn, creators, running, failed, delivered, result, confirmWaiters, prefetchState, prefetched, shardReads>>

Finish ==
  /\ gateOwner = "admit"
  /\ Len(batch) > 0
  /\ \E accepted \in SUBSET (Keys(Members(batch)) \ Issued) :
       LET owners == {i \in DOMAIN batch :
                       /\ Key(batch[i]) \in accepted
                       /\ \A j \in 1..(i - 1) : Key(batch[j]) # Key(batch[i])}
       IN creators' = creators \cup {batch[i] : i \in owners}
  /\ resolved' = resolved \cup Members(batch)
  /\ batch' = <<>>
  /\ gateOwner' = "idle"
  /\ UNCHANGED <<queue, withdrawn, running, failed, delivered, result, confirmWaiters, prefetchState, prefetched, shardReads>>

PrefetchCommit ==
  /\ resolved = Requests /\ result = "open"
  /\ prefetchState = "idle" /\ running = {}
  /\ Cardinality(Issued) > 1
  /\ prefetchState' = "done"
  /\ prefetched' = Issued
  /\ UNCHANGED <<queue, batch, resolved, withdrawn, creators, running, failed, delivered, result, gateOwner, confirmWaiters, shardReads>>

PrefetchFallback ==
  /\ resolved = Requests /\ result = "open"
  /\ prefetchState = "idle" /\ running = {}
  /\ Cardinality(Issued) > 1
  /\ \E p \in SUBSET Issued :
       /\ Cardinality(p) < Cardinality(Issued)
       /\ Cardinality(p) <= 1
       /\ prefetched' = p
  /\ prefetchState' = "fallback"
  /\ UNCHANGED <<queue, batch, resolved, withdrawn, creators, running, failed, delivered, result, gateOwner, confirmWaiters, shardReads>>

PrefetchOutage ==
  /\ resolved = Requests /\ result = "open"
  /\ prefetchState = "idle" /\ running = {}
  /\ Cardinality(Issued) > 1
  /\ prefetchState' = "outage"
  /\ failed' = Issued
  /\ result' = "retry"
  /\ UNCHANGED <<queue, batch, resolved, withdrawn, creators, running, delivered, gateOwner, confirmWaiters, prefetched, shardReads>>

Start(s) ==
  /\ result = "open"
  /\ (prefetchState = "bypass" \/ (resolved = Requests /\ (Cardinality(Issued) <= 1 \/ prefetchState \in {"done", "fallback"})))
  /\ s \in Ready /\ Cardinality(running) < Parallelism
  /\ running' = running \cup {s}
  /\ shardReads' = IF s \in prefetched THEN shardReads ELSE shardReads \cup {s}
  /\ UNCHANGED <<queue, batch, resolved, withdrawn, creators, failed, delivered, result, gateOwner, confirmWaiters, prefetchState, prefetched>>

QueueConfirm(s) ==
  /\ s \in running /\ s \notin Members(confirmWaiters)
  /\ confirmWaiters' = Append(confirmWaiters, s)
  /\ UNCHANGED <<queue, batch, resolved, withdrawn, creators, running, failed, delivered, result, gateOwner, prefetchState, prefetched, shardReads>>

AcquireConfirmGate ==
  /\ gateOwner = "idle" /\ Len(confirmWaiters) > 0
  /\ gateOwner' = "confirm"
  /\ UNCHANGED <<queue, batch, resolved, withdrawn, creators, running, failed, delivered, result, confirmWaiters, prefetchState, prefetched, shardReads>>

Settle(s) ==
  /\ s \in running
  /\ IF s \in Members(confirmWaiters)
     THEN /\ gateOwner = "confirm"
          /\ Head(confirmWaiters) = s
          /\ confirmWaiters' = Tail(confirmWaiters)
          /\ gateOwner' = "idle"
     ELSE /\ UNCHANGED <<confirmWaiters, gateOwner>>
  /\ running' = running \ {s}
  /\ \/ /\ delivered' = delivered \cup {s} /\ UNCHANGED failed
     \/ /\ failed' = failed \cup {s} /\ UNCHANGED delivered
  /\ UNCHANGED <<queue, batch, resolved, withdrawn, creators, result, prefetchState, prefetched, shardReads>>

SplitDeferredTickets ==
  /\ gateOwner = "confirm" /\ Len(confirmWaiters) >= 2
  /\ LET deferred == Head(confirmWaiters)
     IN /\ failed' = failed \cup {deferred}
        /\ running' = running \ {deferred}
  /\ confirmWaiters' = Tail(confirmWaiters)
  /\ gateOwner' = "idle"
  /\ UNCHANGED <<queue, batch, resolved, withdrawn, creators, delivered, result, prefetchState, prefetched, shardReads>>

Drain ==
  /\ resolved = Requests /\ result = "open" /\ Ready = {} /\ running = {} /\ confirmWaiters = <<>> /\ gateOwner = "idle"
  /\ result' = IF failed = {} THEN "ack" ELSE "retry"
  /\ UNCHANGED <<queue, batch, resolved, withdrawn, creators, running, failed, delivered, gateOwner, confirmWaiters, prefetchState, prefetched, shardReads>>

OpenWindow ==
  /\ window = "idle" /\ Len(batch) = 0
  /\ Len(queue) >= MinimumToCollect /\ Len(queue) < WakeAt /\ Cardinality(Inflight) < MaxInflight
  /\ window' = "collect"
  /\ UNCHANGED work

ExpireOrInterrupt ==
  /\ window = "collect"
  /\ window' \in {"deadline", "interrupted"}
  /\ UNCHANGED work

WorkStep ==
  \/ \E i \in Requests : Arrive(i)
  \/ \E j \in DOMAIN queue : Withdraw(j)
  \/ ExpireScheduledHead \/ DispatchRejected
  \/ Lead \/ AcquireAdmissionGate \/ Finish
  \/ PrefetchCommit \/ PrefetchFallback \/ PrefetchOutage
  \/ \E s \in Issued : Start(s) \/ QueueConfirm(s) \/ Settle(s)
  \/ AcquireConfirmGate \/ SplitDeferredTickets
  \/ Drain

WindowStep ==
  \/ OpenWindow
  \/ ExpireOrInterrupt
  \/ /\ WorkStep
     /\ window' = IF Len(batch) = 0 /\ Len(batch') > 0 THEN "idle"
                  ELSE IF window = "collect" /\ Len(queue') >= WakeAt THEN "full"
                  ELSE window

Next ==
  /\ WindowStep
  /\ verified' = [s \in Keys(Requests) |->
       IF s \notin running' THEN 0
       ELSE IF s \in running THEN verified[s]
       ELSE IF s \in prefetched' \cup shardReads' THEN CHOOSE c \in creators' : Key(c) = s
       ELSE 0]
  /\ UNCHANGED <<limit, threshold, collectFirst>>
  /\ peak' = IF Cardinality(Inflight') > peak THEN Cardinality(Inflight') ELSE peak

ScopedSnapshots ==
  \A s \in Keys(Requests) :
    IF s \in running THEN
      /\ verified[s] \in creators
      /\ Key(verified[s]) = s
      /\ s \in (shardReads \cup prefetched)
    ELSE verified[s] = 0

OnlyVerifiedDelivery ==
  [][\A s \in delivered' \ delivered :
       /\ s \in running /\ verified[s] \in creators
       /\ Key(verified[s]) = s /\ verified'[s] = 0]_vars

AdmissionHighWater == Cardinality(Inflight) <= peak /\ peak <= MaxInflight
PeakTracksArrivals == [][peak' >= peak /\ (peak' > peak => Inflight' \ Inflight # {})]_vars

RequiresSameLaneDemand ==
  [][window = "idle" /\ window' = "collect" =>
       /\ Len(queue) > 0 /\ Len(queue) < WakeAt
       /\ (Len(queue) = 1 => collectFirst)
       /\ Cardinality(Inflight) < MaxInflight]_vars

AdmissionLimits == [configured |-> limit, wake |-> WakeAt, maxInflight |-> MaxInflight]
WindowBound ==
  /\ Len(batch) <= AdmissionLimits.configured
  /\ AdmissionLimits.wake <= AdmissionLimits.configured
  /\ AdmissionLimits.wake <= AdmissionLimits.maxInflight
  /\ AdmissionLimits.wake \in {threshold, AdmissionLimits.configured}
  /\ AdmissionLimits.wake >= 2
  /\ (window = "full" => Len(queue) + Cardinality(withdrawn) >= AdmissionLimits.wake)
  /\ (window # "idle" => Len(batch) = 0 /\ Len(queue) > 0 /\ gateOwner # "admit")
  /\ (window = "collect" => Len(queue) < WakeAt)

WakeReason ==
  [][window = "collect" /\ window' # "collect" =>
       IF Len(queue') >= WakeAt THEN window' = "full"
       ELSE window' \in {"interrupted", "deadline"}]_vars

WindowPreservesLeader ==
  [][window = "collect" => Head(queue) = Head(queue') /\ creators' = creators]_vars

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
QueueBound == /\ Len(batch) <= limit
              /\ Len(queue) + Len(batch) = Cardinality(Inflight)
              /\ Cardinality(Inflight) <= MaxInflight
              /\ resolved \cap Inflight = {}
OnePublisher == /\ creators \subseteq (resolved \ withdrawn)
                /\ withdrawn \subseteq resolved
                /\ Cardinality(creators) = Cardinality(Issued)
NoLateAdmission == [][withdrawn \cap (Members(batch') \cup creators') = {}]_vars
ClaimedBatchCannotExpire == [][Members(batch) \cap withdrawn' = {}]_vars
ShardBound == /\ Cardinality(running) <= Parallelism
              /\ (running \cup failed \cup delivered) \subseteq Issued
              /\ (failed \cap delivered) = {}
              /\ (running \cap (failed \cup delivered)) = {}
TemplateGateMutualExclusion ==
  /\ gateOwner \in {"idle", "admit", "confirm"}
  /\ (gateOwner = "admit") => (Len(batch) > 0)
  /\ (gateOwner = "confirm") => (Len(confirmWaiters) > 0)
  /\ Members(confirmWaiters) \subseteq running
AdmissionWritesRequireGate == [][creators' # creators => gateOwner = "admit"]_vars
ConfirmationWritesRequireGate ==
  [][(delivered' \ delivered) \cap Members(confirmWaiters) # {} =>
       (gateOwner = "confirm" /\ Head(confirmWaiters) \in (delivered' \ delivered))]_vars
ConfirmQueueDepth ==
  /\ Len(confirmWaiters) = Cardinality(Members(confirmWaiters))
  /\ Len(confirmWaiters) <= Cardinality(running)
  /\ (gateOwner = "confirm" => Head(confirmWaiters) \in running)
PrefetchSafety ==
  /\ (prefetchState = "bypass") =>
       (prefetched = {})
  /\ (prefetchState = "idle") =>
       (prefetched = {} /\ (Cardinality(Issued) > 1 => (running = {} /\ delivered = {} /\ failed = {} /\ shardReads = {})))
  /\ (prefetchState = "done") =>
       (Cardinality(Issued) > 1 /\ prefetched = Issued /\ shardReads = {})
  /\ (prefetchState = "fallback") =>
       (Cardinality(Issued) > 1 /\ prefetched \subseteq Issued /\ prefetched # Issued)
  /\ (prefetchState = "outage") =>
       (Cardinality(Issued) > 1 /\ result = "retry" /\ delivered = {} /\ running = {} /\ failed = Issued /\ shardReads = {})
  /\ prefetched \subseteq Issued
  /\ shardReads \subseteq (Issued \ prefetched)
Joined == result # "open" =>
          /\ running = {} /\ resolved = Requests /\ Issued = (delivered \cup failed)
          /\ (result = "ack") = (failed = {})
          /\ gateOwner = "idle" /\ confirmWaiters = <<>>
EventuallyDrained == <>(result \in {"ack", "retry"})
BucketLaneIsolated == (gateOwner = "admit") => (Len(batch) > 0 /\ Cardinality(Members(batch)) <= limit)
====
