---- MODULE RedisKafkaDurableBatch ----
EXTENDS RedisKafkaDurable

VARIABLES fetchedThrough, creationSamples
batchVars == <<vars, fetchedThrough, creationSamples>>

FetchPrefix ==
    /\ fetchedThrough + 1 = consumeCursor
    /\ fetchedThrough' \in consumeCursor..Len(kafkaLog)
    /\ UNCHANGED <<vars, creationSamples>>

ListenerBounds == consumeCursor <= fetchedThrough + 1 /\ fetchedThrough <= Len(kafkaLog)
OnlyFetchedRecords ==
    [][consumeCursor' > consumeCursor =>
        /\ consumeCursor' <= fetchedThrough + 1
        /\ (retryAt = 0 \/ retryAt = consumeCursor)]_batchVars
FetchDoesNotCommit ==
    [][fetchedThrough' > fetchedThrough => UNCHANGED vars]_batchVars

HistoryAllowsInsert(r) ==
    /\ r.oid \notin releasedOids
    /\ r.oid \notin quarantinedOids
    /\ ~(\E q \in dbQuarantineLog : q.oid = r.oid)
    /\ \A u \in USERS : dbOid[u] # r.oid

UniqueInsert(r) ==
    /\ dbState[r.user] # "CREATED"
    /\ dbActiveSlot[r.slot] = 0
    /\ <<r.slot, r.ver>> \notin dbUsedSlotVer

Fresh(r) ==
    /\ HistoryAllowsInsert(r) /\ UniqueInsert(r)
    /\ redisOid[r.user] = r.oid
    /\ redisSlot[r.user] = r.slot
    /\ redisVer[r.user] = r.ver
    /\ redisState[r.user] \in {"PENDING", "ACKED"}

GuardedBatchRejectsHistory ==
    \A r \in {kafkaLog[i] : i \in 1..Len(kafkaLog)} :
        (HistoryAllowsInsert(r) /\ UniqueInsert(r)) => ~HasPriorEvidence(r)

CommitPair ==
    /\ consumeCursor < Len(kafkaLog)
    /\ LET a == kafkaLog[consumeCursor]
           b == kafkaLog[consumeCursor + 1]
       IN /\ a.user # b.user /\ a.slot # b.slot /\ a.oid # b.oid
          /\ Fresh(a) /\ Fresh(b)
          /\ consumeCursor' = consumeCursor + 2
          /\ retryAt' = 0
          /\ dbState' = [dbState EXCEPT ![a.user] = "CREATED", ![b.user] = "CREATED"]
          /\ dbOid' = [dbOid EXCEPT ![a.user] = a.oid, ![b.user] = b.oid]
          /\ dbSlot' = [dbSlot EXCEPT ![a.user] = a.slot, ![b.user] = b.slot]
          /\ dbVer' = [dbVer EXCEPT ![a.user] = a.ver, ![b.user] = b.ver]
          /\ dbActiveSlot' = [dbActiveSlot EXCEPT ![a.slot] = a.oid, ![b.slot] = b.oid]
          /\ dbUsedSlotVer' = dbUsedSlotVer \cup {<<a.slot,a.ver>>, <<b.slot,b.ver>>}
          /\ UNCHANGED redisState
    /\ UNCHANGED <<activityPhase, redisRunId, metaRunId, stock, slotCursor, reclaimed,
                   slotVersion, slotOwner, seq, redisOid, redisSlot, redisVer, nextOid,
                   inFlight, protection, kafkaLog, promisedAccepted, quarantinedOids,
                   dbQuarantineLog, releasedOids, rollbacksLeft>>

PairIsAtomic ==
    [][consumeCursor' > consumeCursor + 1 =>
        /\ consumeCursor' = consumeCursor + 2
        /\ \A i \in consumeCursor..(consumeCursor + 1):
            LET r == kafkaLog[i]
            IN /\ ~HasPriorEvidence(r)
               /\ dbOid'[r.user] = r.oid /\ dbState'[r.user] = "CREATED"
               /\ dbActiveSlot'[r.slot] = r.oid /\ <<r.slot,r.ver>> \in dbUsedSlotVer']_vars

RollbackKeepsHead ==
    [][UncommittedFailure => UNCHANGED <<consumeCursor, dbState, dbOid, dbActiveSlot, dbUsedSlotVer>>]_vars

DeadlockCannotAdvanceOrConfirm ==
    [][UncommittedFailure => UNCHANGED <<consumeCursor, creationSamples, dbOid, dbSlot, dbVer,
                                       redisState, dbActiveSlot, dbUsedSlotVer>>]_batchVars

CommittedRowsUseCurrentBindings ==
    [][consumeCursor' > consumeCursor =>
        \A i \in consumeCursor..(consumeCursor' - 1):
            LET r == kafkaLog[i] IN
            (dbState'[r.user] = "CREATED" /\ dbOid'[r.user] = r.oid /\ dbOid[r.user] # r.oid)
            => /\ dbSlot'[r.user] = r.slot /\ dbVer'[r.user] = r.ver
               /\ dbActiveSlot'[r.slot] = r.oid /\ <<r.slot, r.ver>> \in dbUsedSlotVer']_vars

CommitBeforeConfirmation ==
    [][consumeCursor' = consumeCursor + 2 =>
        /\ UNCHANGED redisState
        /\ \A i \in consumeCursor..(consumeCursor + 1):
            LET r == kafkaLog[i]
            IN dbState'[r.user] = "CREATED" /\ dbOid'[r.user] = r.oid]_vars

StrictBatchWrite ==
    [][consumeCursor' = consumeCursor + 2 =>
         LET rows == {kafkaLog[i] : i \in consumeCursor..(consumeCursor + 1)}
             versions == {<<r.slot, r.ver>> : r \in rows}
         IN /\ Cardinality(versions) = 2
            /\ versions \cap dbUsedSlotVer = {}
            /\ dbUsedSlotVer' = dbUsedSlotVer \cup versions
            /\ \A r \in rows: Fresh(r) /\ dbSlot'[r.user] = r.slot /\ dbVer'[r.user] = r.ver]_vars

CommittedPrefixIsDistinct ==
    [][consumeCursor' > consumeCursor + 1 =>
        LET segment == consumeCursor..(consumeCursor' - 1)
        IN /\ Cardinality(segment) <= 256
           /\ (Cardinality(segment) > 32 => Cardinality(segment) % 32 = 0)
           /\ Cardinality({kafkaLog[i].user : i \in segment}) = Cardinality(segment)
           /\ Cardinality({kafkaLog[i].slot : i \in segment}) = Cardinality(segment)
           /\ Cardinality({kafkaLog[i].oid : i \in segment}) = Cardinality(segment)]_vars

CanConfirm(u) ==
    /\ dbState[u] = "CREATED"
    /\ dbOid[u] = redisOid[u] /\ dbSlot[u] = redisSlot[u] /\ dbVer[u] = redisVer[u]
    /\ redisState[u] \in {"PENDING", "ACKED", "CREATED"}

Confirm(rows) ==
    /\ rows # {} /\ rows \subseteq USERS
    /\ \A u \in rows: CanConfirm(u)
    /\ redisState' = [u \in USERS |-> IF u \in rows THEN "CREATED" ELSE redisState[u]]
    /\ UNCHANGED <<activityPhase, redisRunId, metaRunId, stock, slotCursor, reclaimed,
                   slotVersion, slotOwner, seq, redisOid, redisSlot, redisVer, nextOid,
                   inFlight, protection, kafkaLog, consumeCursor, promisedAccepted, quarantinedOids,
                   dbState, dbOid, dbSlot, dbVer, dbActiveSlot, dbUsedSlotVer, dbQuarantineLog,
                   releasedOids, rollbacksLeft, retryAt>>

ConfirmOnlyCommitted ==
    [][(\A u \in USERS: (redisState'[u] = "CREATED" /\ redisState[u] # "CREATED"
           /\ consumeCursor' = consumeCursor) => CanConfirm(u))]_vars

NewOrders == {u \in USERS : dbState'[u] = "CREATED" /\ (dbState[u] # "CREATED" \/ dbOid'[u] # dbOid[u])}
SamplesMatchCommittedAllocations == creationSamples = Cardinality(dbUsedSlotVer)
SamplingNeedsSuccessfulConsumption ==
    [][creationSamples' > creationSamples =>
        /\ consumeCursor' > consumeCursor
        /\ creationSamples' - creationSamples = consumeCursor' - consumeCursor
        /\ retryAt' = 0]_batchVars

FailedAttemptPreservesSamples ==
    [][retryAt = 0 /\ retryAt' # 0 =>
        /\ UNCHANGED <<consumeCursor, creationSamples, promisedAccepted>>
        /\ fetchedThrough' = consumeCursor - 1]_batchVars

HandleFetched ==
    /\ (Next \/ CommitPair \/ (\E rows \in SUBSET USERS: Confirm(rows)))
    /\ consumeCursor' <= fetchedThrough + 1
    /\ creationSamples' = creationSamples + Cardinality(NewOrders)
    /\ IF retryAt' = consumeCursor /\ retryAt = 0 THEN
           /\ consumeCursor <= fetchedThrough
           /\ fetchedThrough' = consumeCursor - 1
       ELSE UNCHANGED fetchedThrough

BatchSpec == Init /\ fetchedThrough = 0 /\ creationSamples = 0 /\ [][FetchPrefix \/ HandleFetched]_batchVars
====
