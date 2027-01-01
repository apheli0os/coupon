---- MODULE RedisKafkaDurable ----
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS USERS, TOTAL_STOCK, MAX_VER, MAX_OID

VARIABLES
    activityPhase,
    redisRunId,
    metaRunId,
    stock,
    slotCursor,
    reclaimed,
    slotVersion,
    slotOwner,
    seq,
    redisState,
    redisOid,
    redisSlot,
    redisVer,
    nextOid,
    inFlight,
    protection,
    retryAt,
    kafkaLog,
    consumeCursor,
    promisedAccepted,
    quarantinedOids,
    dbState,
    dbOid,
    dbSlot,
    dbVer,
    dbActiveSlot,
    dbUsedSlotVer,
    dbQuarantineLog,
    releasedOids,
    rollbacksLeft

vars == <<
    activityPhase, redisRunId, metaRunId, stock, slotCursor, reclaimed,
    slotVersion, slotOwner, seq, redisState, redisOid, redisSlot, redisVer,
    nextOid, inFlight, protection, retryAt, kafkaLog, consumeCursor,
    promisedAccepted, quarantinedOids, dbState, dbOid, dbSlot, dbVer,
    dbActiveSlot, dbUsedSlotVer, dbQuarantineLog, releasedOids, rollbacksLeft
>>

Slots == 1..TOTAL_STOCK
Failures == {"ORDER", "DLQ", "CANCEL", "CANCEL_DLQ", "PARTITION_DRIFT", "STALE"}
Protected == protection = "HEALTHY"

KafkaMaxSeq ==
    IF Len(kafkaLog) = 0 THEN 0
    ELSE CHOOSE m \in {kafkaLog[i].seq : i \in 1..Len(kafkaLog)} :
         \A j \in 1..Len(kafkaLog) : m >= kafkaLog[j].seq

Init ==
    /\ retryAt = 0
    /\ activityPhase = "ACTIVE"
    /\ redisRunId = 1
    /\ metaRunId = 1
    /\ stock = TOTAL_STOCK
    /\ slotCursor = 0
    /\ reclaimed = {}
    /\ slotVersion = [s \in Slots |-> 0]
    /\ slotOwner = [s \in Slots |-> "NONE"]
    /\ seq = 0
    /\ redisState = [u \in USERS |-> "NONE"]
    /\ redisOid = [u \in USERS |-> 0]
    /\ redisSlot = [u \in USERS |-> 0]
    /\ redisVer = [u \in USERS |-> 0]
    /\ nextOid = 1
    /\ inFlight = {}
    /\ Protected
    /\ kafkaLog = <<>>
    /\ consumeCursor = 1
    /\ promisedAccepted = {}
    /\ quarantinedOids = {}
    /\ dbState = [u \in USERS |-> "NONE"]
    /\ dbOid = [u \in USERS |-> 0]
    /\ dbSlot = [u \in USERS |-> 0]
    /\ dbVer = [u \in USERS |-> 0]
    /\ dbActiveSlot = [s \in Slots |-> 0]
    /\ dbUsedSlotVer = {}
    /\ dbQuarantineLog = {}
    /\ releasedOids = {}
    /\ rollbacksLeft = 1

FenceTripped ==
    \/ metaRunId # redisRunId
    \/ seq < KafkaMaxSeq

HasEarlierConflict(idx) ==
    LET rec == kafkaLog[idx]
    IN \E j \in 1..(idx - 1):
        LET prev == kafkaLog[j]
        IN /\ prev.oid # rec.oid
           /\ \/ (prev.slot = rec.slot /\ prev.ver = rec.ver)
              \/ (prev.slot = rec.slot /\ prev.oid \notin releasedOids)
              \/ (prev.user = rec.user /\ prev.oid \notin releasedOids)

PriorOutcomeUnknown(idx) ==
    LET rec == kafkaLog[idx]
    IN \E j \in 1..(idx - 1):
        LET prev == kafkaLog[j]
        IN /\ prev.oid # rec.oid
           /\ prev.oid \in quarantinedOids
           /\ (prev.slot = rec.slot \/ prev.user = rec.user)
           /\ ~(prev.slot = rec.slot /\ prev.ver = rec.ver)

ReserveFenceFail(u) ==
    /\ activityPhase = "ACTIVE"
    /\ Protected
    /\ FenceTripped
    /\ activityPhase' = "PAUSED"
    /\ UNCHANGED <<
        redisRunId, metaRunId, stock, slotCursor, reclaimed, slotVersion, slotOwner,
        seq, redisState, redisOid, redisSlot, redisVer, nextOid, inFlight,
        protection, kafkaLog, consumeCursor, promisedAccepted, quarantinedOids,
        dbState, dbOid, dbSlot, dbVer, dbActiveSlot, dbUsedSlotVer,
        dbQuarantineLog, releasedOids, rollbacksLeft
        >>

ReserveSuccess(u) ==
    /\ activityPhase = "ACTIVE"
    /\ Protected
    /\ ~FenceTripped
    /\ nextOid <= MAX_OID
    /\ redisState[u] \in {"NONE", "RELEASED"}
    /\ stock > 0
    /\ \/ /\ reclaimed # {}
          /\ \E s \in reclaimed:
              /\ slotOwner[s] = "NONE"
              /\ slotVersion[s] < MAX_VER
              /\ LET nextVer == slotVersion[s] + 1
                     nextSeq == seq + 1
                     oid == nextOid
                     msg == [oid |-> oid, user |-> u, slot |-> s, ver |-> nextVer, seq |-> nextSeq]
                 IN /\ stock' = stock - 1
                    /\ reclaimed' = reclaimed \ {s}
                    /\ slotVersion' = [slotVersion EXCEPT ![s] = nextVer]
                    /\ slotOwner' = [slotOwner EXCEPT ![s] = u]
                    /\ seq' = nextSeq
                    /\ redisState' = [redisState EXCEPT ![u] = "PENDING"]
                    /\ redisOid' = [redisOid EXCEPT ![u] = oid]
                    /\ redisSlot' = [redisSlot EXCEPT ![u] = s]
                    /\ redisVer' = [redisVer EXCEPT ![u] = nextVer]
                    /\ nextOid' = oid + 1
                    /\ inFlight' = inFlight \cup {msg}
                    /\ UNCHANGED slotCursor
       \/ /\ reclaimed = {}
          /\ slotCursor < TOTAL_STOCK
          /\ LET s == slotCursor + 1
             IN /\ slotOwner[s] = "NONE"
                /\ slotVersion[s] < MAX_VER
                /\ LET nextVer == slotVersion[s] + 1
                       nextSeq == seq + 1
                       oid == nextOid
                       msg == [oid |-> oid, user |-> u, slot |-> s, ver |-> nextVer, seq |-> nextSeq]
                   IN /\ stock' = stock - 1
                      /\ slotCursor' = s
                      /\ slotVersion' = [slotVersion EXCEPT ![s] = nextVer]
                      /\ slotOwner' = [slotOwner EXCEPT ![s] = u]
                      /\ seq' = nextSeq
                      /\ redisState' = [redisState EXCEPT ![u] = "PENDING"]
                      /\ redisOid' = [redisOid EXCEPT ![u] = oid]
                      /\ redisSlot' = [redisSlot EXCEPT ![u] = s]
                      /\ redisVer' = [redisVer EXCEPT ![u] = nextVer]
                      /\ nextOid' = oid + 1
                      /\ inFlight' = inFlight \cup {msg}
                      /\ UNCHANGED reclaimed
    /\ UNCHANGED <<
        activityPhase, redisRunId, metaRunId, protection, kafkaLog, consumeCursor,
        promisedAccepted, quarantinedOids, dbState, dbOid, dbSlot, dbVer,
        dbActiveSlot, dbUsedSlotVer, dbQuarantineLog, releasedOids, rollbacksLeft
        >>

KafkaAppendInFlight(msg) ==
    /\ Protected
    /\ msg \in inFlight
    /\ kafkaLog' = Append(kafkaLog, msg)
    /\ inFlight' = inFlight \ {msg}
    /\ UNCHANGED <<
        activityPhase, redisRunId, metaRunId, stock, slotCursor, reclaimed,
        slotVersion, slotOwner, seq, redisState, redisOid, redisSlot, redisVer,
        nextOid, protection, consumeCursor, promisedAccepted, quarantinedOids,
        dbState, dbOid, dbSlot, dbVer, dbActiveSlot, dbUsedSlotVer,
        dbQuarantineLog, releasedOids, rollbacksLeft
        >>

AppendAloneDoesNotPromise ==
    [][Len(kafkaLog') > Len(kafkaLog) =>
        /\ Len(kafkaLog') = Len(kafkaLog) + 1
        /\ kafkaLog'[Len(kafkaLog')] \in inFlight
        /\ UNCHANGED <<promisedAccepted, redisState, consumeCursor, dbState, dbOid>>]_vars

ArbitrateAndPromise(idx) ==
    /\ Protected
    /\ idx \in 1..Len(kafkaLog)
    /\ LET rec == kafkaLog[idx]
           u == rec.user
       IN IF rec.oid \in releasedOids \/ rec.oid \in quarantinedOids THEN
              UNCHANGED vars
          ELSE IF HasEarlierConflict(idx) /\ dbState[u] = "CREATED" /\ dbOid[u] = rec.oid THEN
              /\ activityPhase' = "PAUSED"
              /\ UNCHANGED <<
                  redisRunId, metaRunId, stock, slotCursor, reclaimed, slotVersion, slotOwner,
                  seq, redisState, redisOid, redisSlot, redisVer, nextOid, inFlight,
                  protection, kafkaLog, consumeCursor, promisedAccepted, quarantinedOids,
                  dbState, dbOid, dbSlot, dbVer, dbActiveSlot, dbUsedSlotVer,
                  dbQuarantineLog, releasedOids, rollbacksLeft
                  >>
          ELSE IF PriorOutcomeUnknown(idx) THEN
              UNCHANGED vars
          ELSE IF HasEarlierConflict(idx) THEN
              /\ activityPhase' = "PAUSED"
              /\ quarantinedOids' = quarantinedOids \cup {rec.oid}
              /\ IF redisOid[u] = rec.oid THEN
                     redisState' = [redisState EXCEPT ![u] = "QUARANTINED"]
                 ELSE
                     UNCHANGED redisState
              /\ UNCHANGED <<
                  redisRunId, metaRunId, stock, slotCursor, reclaimed, slotVersion, slotOwner,
                  seq, redisOid, redisSlot, redisVer, nextOid, inFlight, protection,
                  kafkaLog, consumeCursor, promisedAccepted, dbState, dbOid, dbSlot, dbVer,
                  dbActiveSlot, dbUsedSlotVer, dbQuarantineLog, releasedOids, rollbacksLeft
                  >>
          ELSE IF redisOid[u] = rec.oid /\ redisSlot[u] = rec.slot /\ redisVer[u] = rec.ver
                  /\ redisState[u] \in {"PENDING", "ACKED", "CREATED"} THEN
              /\ redisState' = [redisState EXCEPT ![u] = IF redisState[u] = "CREATED" THEN "CREATED" ELSE "ACKED"]
              /\ promisedAccepted' = promisedAccepted \cup {rec}
              /\ UNCHANGED <<
                  activityPhase, redisRunId, metaRunId, stock, slotCursor, reclaimed,
                  slotVersion, slotOwner, seq, redisOid, redisSlot, redisVer, nextOid,
                  inFlight, protection, kafkaLog, consumeCursor, quarantinedOids,
                  dbState, dbOid, dbSlot, dbVer, dbActiveSlot, dbUsedSlotVer,
                  dbQuarantineLog, releasedOids, rollbacksLeft
                  >>
          ELSE IF dbOid[u] = rec.oid /\ dbState[u] = "CREATED" THEN
              /\ activityPhase' = "PAUSED"
              /\ promisedAccepted' = promisedAccepted \cup {rec}
              /\ UNCHANGED <<
                  redisRunId, metaRunId, stock, slotCursor, reclaimed, slotVersion, slotOwner,
                  seq, redisState, redisOid, redisSlot, redisVer, nextOid, inFlight,
                  protection, kafkaLog, consumeCursor, quarantinedOids,
                  dbState, dbOid, dbSlot, dbVer, dbActiveSlot, dbUsedSlotVer,
                  dbQuarantineLog, releasedOids, rollbacksLeft
                  >>
          ELSE
              /\ activityPhase' = "PAUSED"
              /\ UNCHANGED <<
                  redisRunId, metaRunId, stock, slotCursor, reclaimed, slotVersion, slotOwner,
                  seq, redisState, redisOid, redisSlot, redisVer, nextOid, inFlight,
                  protection, kafkaLog, consumeCursor, promisedAccepted, quarantinedOids,
                  dbState, dbOid, dbSlot, dbVer, dbActiveSlot, dbUsedSlotVer,
                  dbQuarantineLog, releasedOids, rollbacksLeft
                  >>

ToggleProtection ==
    /\ protection' \in IF Protected THEN Failures ELSE {"HEALTHY"}
    /\ UNCHANGED <<
        activityPhase, redisRunId, metaRunId, stock, slotCursor, reclaimed,
        slotVersion, slotOwner, seq, redisState, redisOid, redisSlot, redisVer,
        nextOid, inFlight, kafkaLog, consumeCursor, promisedAccepted, quarantinedOids,
        dbState, dbOid, dbSlot, dbVer, dbActiveSlot, dbUsedSlotVer,
        dbQuarantineLog, releasedOids, rollbacksLeft
        >>

RedisRollbackToOldSnapshot ==
    /\ rollbacksLeft > 0
    /\ seq > 0
    /\ rollbacksLeft' = rollbacksLeft - 1
    /\ stock' = TOTAL_STOCK
    /\ slotCursor' = 0
    /\ reclaimed' = {}
    /\ slotVersion' = [s \in Slots |-> 0]
    /\ slotOwner' = [s \in Slots |-> "NONE"]
    /\ seq' = 0
    /\ redisState' = [u \in USERS |-> "NONE"]
    /\ redisOid' = [u \in USERS |-> 0]
    /\ redisSlot' = [u \in USERS |-> 0]
    /\ redisVer' = [u \in USERS |-> 0]
    /\ \/ redisRunId' = 2
       \/ redisRunId' = redisRunId
    /\ UNCHANGED <<
        activityPhase, metaRunId, nextOid, inFlight, protection, kafkaLog,
        consumeCursor, promisedAccepted, quarantinedOids, dbState, dbOid,
        dbSlot, dbVer, dbActiveSlot, dbUsedSlotVer, dbQuarantineLog, releasedOids
        >>

HasPriorEvidence(rec) ==
    \/ rec.oid \in releasedOids
    \/ rec.oid \in quarantinedOids
    \/ \E q \in dbQuarantineLog : q.oid = rec.oid
    \/ \E u \in USERS : dbOid[u] = rec.oid

NewAllocationRequiresCleanHistory ==
    [][(consumeCursor <= Len(kafkaLog) /\ dbUsedSlotVer' # dbUsedSlotVer)
       => ~HasPriorEvidence(kafkaLog[consumeCursor])]_vars

ConsumeNextKafka ==
    /\ consumeCursor <= Len(kafkaLog)
    /\ LET idx == consumeCursor
           rec == kafkaLog[idx]
           u == rec.user
           slotVer == <<rec.slot, rec.ver>>
       IN /\ consumeCursor' = idx + 1
          /\ IF rec.oid \in releasedOids THEN
                 UNCHANGED <<
                     activityPhase, redisRunId, metaRunId, stock, slotCursor, reclaimed,
                     slotVersion, slotOwner, seq, redisState, redisOid, redisSlot, redisVer,
                     nextOid, inFlight, protection, kafkaLog, promisedAccepted,
                     quarantinedOids, dbState, dbOid, dbSlot, dbVer, dbActiveSlot,
                     dbUsedSlotVer, dbQuarantineLog, releasedOids, rollbacksLeft
                     >>
             ELSE IF dbOid[u] = rec.oid /\ dbState[u] = "CREATED" THEN
                 UNCHANGED <<
                     activityPhase, redisRunId, metaRunId, stock, slotCursor, reclaimed,
                     slotVersion, slotOwner, seq, redisState, redisOid, redisSlot, redisVer,
                     nextOid, inFlight, protection, kafkaLog, promisedAccepted,
                     quarantinedOids, dbState, dbOid, dbSlot, dbVer, dbActiveSlot,
                     dbUsedSlotVer, dbQuarantineLog, releasedOids, rollbacksLeft
                     >>
             ELSE IF rec.oid \in quarantinedOids \/ slotVer \in dbUsedSlotVer \/ dbActiveSlot[rec.slot] # 0 \/ dbState[u] = "CREATED" THEN
                 /\ activityPhase' = "PAUSED"
                 /\ quarantinedOids' = quarantinedOids \cup {rec.oid}
                 /\ dbQuarantineLog' = dbQuarantineLog \cup {[coord |-> idx, oid |-> rec.oid]}
                 /\ UNCHANGED <<
                     redisRunId, metaRunId, stock, slotCursor, reclaimed, slotVersion, slotOwner,
                     seq, redisState, redisOid, redisSlot, redisVer, nextOid, inFlight,
                     protection, kafkaLog, promisedAccepted, dbState, dbOid, dbSlot, dbVer,
                     dbActiveSlot, dbUsedSlotVer, releasedOids, rollbacksLeft
                     >>
             ELSE
                 /\ dbState' = [dbState EXCEPT ![u] = "CREATED"]
                 /\ dbOid' = [dbOid EXCEPT ![u] = rec.oid]
                 /\ dbSlot' = [dbSlot EXCEPT ![u] = rec.slot]
                 /\ dbVer' = [dbVer EXCEPT ![u] = rec.ver]
                 /\ dbActiveSlot' = [dbActiveSlot EXCEPT ![rec.slot] = rec.oid]
                 /\ dbUsedSlotVer' = dbUsedSlotVer \cup {slotVer}
                 /\ IF redisOid[u] # rec.oid THEN
                        /\ activityPhase' = "PAUSED"
                        /\ UNCHANGED redisState
                    ELSE
                        /\ redisState' = [redisState EXCEPT ![u] = "CREATED"]
                        /\ UNCHANGED activityPhase
                 /\ UNCHANGED <<
                     redisRunId, metaRunId, stock, slotCursor, reclaimed, slotVersion, slotOwner,
                     seq, redisOid, redisSlot, redisVer, nextOid, inFlight, protection,
                     kafkaLog, promisedAccepted, quarantinedOids, dbQuarantineLog,
                     releasedOids, rollbacksLeft
                     >>

CancelAndRelease(u) ==
    /\ dbState[u] = "CREATED"
    /\ LET s == dbSlot[u]
           oid == dbOid[u]
       IN /\ dbState' = [dbState EXCEPT ![u] = "RELEASED"]
          /\ dbActiveSlot' = [dbActiveSlot EXCEPT ![s] = 0]
          /\ releasedOids' = releasedOids \cup {oid}
          /\ IF slotOwner[s] = u /\ redisOid[u] = oid
                /\ redisSlot[u] = s /\ redisVer[u] = dbVer[u] THEN
                 /\ slotOwner' = [slotOwner EXCEPT ![s] = "NONE"]
                 /\ reclaimed' = reclaimed \cup {s}
                 /\ stock' = stock + 1
                 /\ redisState' = [redisState EXCEPT ![u] = "RELEASED"]
             ELSE
                 UNCHANGED <<slotOwner, reclaimed, stock, redisState>>
    /\ UNCHANGED <<
        activityPhase, redisRunId, metaRunId, slotCursor, slotVersion, seq,
        redisOid, redisSlot, redisVer, nextOid, inFlight, protection,
        kafkaLog, consumeCursor, promisedAccepted, quarantinedOids, dbOid,
        dbSlot, dbVer, dbUsedSlotVer, dbQuarantineLog, rollbacksLeft
        >>

UncommittedFailure ==
    /\ consumeCursor <= Len(kafkaLog)
    /\ retryAt' = consumeCursor
    /\ UNCHANGED <<
        activityPhase, redisRunId, metaRunId, stock, slotCursor, reclaimed,
        slotVersion, slotOwner, seq, redisState, redisOid, redisSlot, redisVer,
        nextOid, inFlight, protection, kafkaLog, consumeCursor, promisedAccepted,
        quarantinedOids, dbState, dbOid, dbSlot, dbVer, dbActiveSlot, dbUsedSlotVer,
        dbQuarantineLog, releasedOids, rollbacksLeft
        >>

Next ==
    \/ UncommittedFailure
    \/ /\ ConsumeNextKafka
       /\ retryAt' = 0
    \/ /\ UNCHANGED retryAt
       /\ \/ \E u \in USERS: ReserveFenceFail(u)
          \/ \E u \in USERS: ReserveSuccess(u)
          \/ \E msg \in inFlight: KafkaAppendInFlight(msg)
          \/ \E idx \in 1..Len(kafkaLog): ArbitrateAndPromise(idx)
          \/ ToggleProtection
          \/ RedisRollbackToOldSnapshot
          \/ \E u \in USERS: CancelAndRelease(u)

RetryPreservesHead ==
    retryAt = 0 \/ (retryAt = consumeCursor /\ retryAt <= Len(kafkaLog))

FailureCannotPublishCommit ==
    [][UncommittedFailure => UNCHANGED <<consumeCursor, dbState, dbOid, dbSlot, dbVer,
                                        dbActiveSlot, dbUsedSlotVer, redisState>>]_vars

ReservationOnServingNode ==
    [][nextOid' > nextOid =>
        /\ redisRunId = metaRunId
        /\ redisRunId' = redisRunId
        /\ seq' = seq + 1
        /\ activityPhase = "ACTIVE"]_vars

PreAckAllocationMatches ==
    \A rec \in inFlight :
        (redisOid[rec.user] = rec.oid /\ redisState[rec.user] = "PENDING")
        => redisSlot[rec.user] = rec.slot /\ redisVer[rec.user] = rec.ver

ReservationRespectsObservedFloor ==
    [][seq' > seq => seq >= KafkaMaxSeq]_vars

CreatedOrderRetainsAllocation ==
    \A u \in USERS :
        dbState[u] = "CREATED" =>
            /\ dbOid[u] \notin releasedOids
            /\ dbActiveSlot[dbSlot[u]] = dbOid[u]

CommittedOrderQueryable ==
    \A u \in USERS:
        dbState[u] = "CREATED" =>
            /\ dbOid[u] \notin quarantinedOids
            /\ \E i \in 1..(consumeCursor - 1):
                   kafkaLog[i].oid = dbOid[u] /\ kafkaLog[i].user = u

ReceiptSnapshot(rec) ==
    IF dbOid[rec.user] = rec.oid /\ dbState[rec.user] \in {"CREATED", "RELEASED"}
    THEN dbState[rec.user]
    ELSE IF rec.oid \in releasedOids THEN "RELEASED"
         ELSE IF \E q \in dbQuarantineLog : q.oid = rec.oid THEN "QUARANTINED"
              ELSE "PENDING"

SettledReceiptPrecedence ==
    \A i \in 1..(consumeCursor - 1) :
        LET rec == kafkaLog[i]
            state == ReceiptSnapshot(rec)
        IN /\ state # "PENDING"
           /\ (rec.oid \in releasedOids => state = "RELEASED")
           /\ (rec \in promisedAccepted => state \in {"CREATED", "RELEASED"})
           /\ (state = "CREATED" => dbOid[rec.user] = rec.oid /\ rec.oid \notin releasedOids)

Spec == Init /\ [][Next]_vars

NoOversell ==
    Cardinality({u \in USERS : dbState[u] = "CREATED"}) <= TOTAL_STOCK

AcceptedAlwaysInKafka ==
    \A r \in promisedAccepted: \E i \in 1..Len(kafkaLog): kafkaLog[i] = r

AcceptedCoordinatesAndAllocation ==
    \A r \in promisedAccepted:
        /\ r.slot \in 1..TOTAL_STOCK /\ r.ver \in 1..MAX_VER
        /\ \E offset \in 0..(Len(kafkaLog) - 1):
            LET source == kafkaLog[offset + 1]
            IN /\ source.user = r.user /\ source.oid = r.oid
               /\ source.slot = r.slot /\ source.ver = r.ver

AcceptedLookupAfterConsumption ==
    \A r \in promisedAccepted:
        (\E i \in 1..(consumeCursor - 1): kafkaLog[i] = r) =>
            \/ r.oid \in releasedOids
            \/ (dbOid[r.user] = r.oid /\ dbState[r.user] = "CREATED"
                /\ dbSlot[r.user] = r.slot /\ dbVer[r.user] = r.ver)

NoDoubleAcceptedConflict ==
    \A r1 \in promisedAccepted:
        \A r2 \in promisedAccepted:
            r1.oid # r2.oid =>
                /\ ~(r1.slot = r2.slot /\ r1.ver = r2.ver)
                /\ ((r1.slot = r2.slot \/ r1.user = r2.user) => (r1.oid \in releasedOids \/ r2.oid \in releasedOids))

AcceptedOwnsFirstSlotVersion ==
    \A rec \in promisedAccepted:
        \E i \in 1..Len(kafkaLog):
            /\ kafkaLog[i] = rec
            /\ \A j \in 1..(i - 1):
                LET prev == kafkaLog[j]
                IN (prev.slot = rec.slot /\ prev.ver = rec.ver) => prev.oid = rec.oid

PromisedNeverQuarantined ==
    \A r \in promisedAccepted:
        /\ r.oid \notin quarantinedOids
        /\ ~(\E q \in dbQuarantineLog : q.oid = r.oid)

ReleasedNeverResurrects ==
    \A oid \in releasedOids:
        \A u \in USERS: ~(dbOid[u] = oid /\ dbState[u] = "CREATED")

ConflictingLogEntriesQuarantined ==
    \A i \in 1..(consumeCursor - 1):
        LET rec == kafkaLog[i]
        IN \/ (dbOid[rec.user] = rec.oid /\ dbState[rec.user] \in {"CREATED", "RELEASED"})
           \/ rec.oid \in releasedOids
           \/ \E q \in dbQuarantineLog : q.coord = i /\ q.oid = rec.oid

====
