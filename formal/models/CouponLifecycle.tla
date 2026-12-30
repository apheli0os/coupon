---- MODULE CouponLifecycle ----
EXTENDS Naturals

IssuerScriptCall(script, enabled, packaged, pinned, readable, serverHasScript, redisReply) ==
  LET eligible == enabled /\ packaged /\ script \in {"revocation", "hold"}
      reuse == eligible /\ pinned
      ready == reuse \/ readable
  IN [pinned |-> eligible /\ ready,
      readBody |-> ~reuse,
      command |-> IF ~ready THEN "none" ELSE IF serverHasScript THEN "evalsha" ELSE "eval",
      reply |-> IF ready THEN redisReply ELSE "failed"]

IssuerScriptSourceIsolation ==
  \A script \in {"revocation", "hold", "other"}, enabled, packaged, serverHasScript \in BOOLEAN :
    LET missing == IssuerScriptCall(script, enabled, packaged, FALSE, FALSE, serverHasScript, "allowed")
        first == IssuerScriptCall(script, enabled, packaged, missing.pinned, TRUE, serverHasScript, "allowed")
        warm == IssuerScriptCall(script, enabled, packaged, first.pinned, TRUE, TRUE, "denied")
        flushed == IssuerScriptCall(script, enabled, packaged, warm.pinned, ~warm.pinned, FALSE, "denied")
    IN /\ ~missing.pinned /\ missing.command = "none" /\ missing.reply = "failed"
       /\ first.readBody /\ first.reply = "allowed"
       /\ first.pinned = (enabled /\ packaged /\ script # "other")
       /\ warm.command = "evalsha" /\ warm.reply = "denied"
       /\ flushed.command = "eval" /\ flushed.reply = "denied"
       /\ warm.readBody = ~first.pinned /\ flushed.readBody = ~first.pinned
ASSUME IssuerScriptSourceIsolation

VARIABLES
  stock,              \* Redis coupon:{id}:stock (0..1)
  claimedRedis,       \* Redis coupon:{id}:claims[user] (0..1)
  token,
  rollbackGuard,      \* BOOLEAN: coupon:{templateId}:rollback:{userCouponId}
  pendingSend,        \* BOOLEAN: claim() between Lua deduct and Kafka ack/timeout
  mqClaim,            \* BOOLEAN: CouponClaimMessage in Kafka
  dbCoupon,
  dbReceived,         \* 0..1: coupon_template.received
  settlement,
  orderBound,
  orderStatus,        \* "unpaid" | "paid" | "cancelled"
  lockPending,
  mqOrderPaid,
  mqCancelRefund,     \* BOOLEAN: seckill-cancel-topic event pending for OrderCancelCouponRefundConsumer
  lockStarted,
  lockUpdateSent,
  dbDeadlineReached,
  expirationCutoff,
  expirationCandidate,
  touchRequested,
  replayedAfterExpiry,
  raceReplayOutcome,
  raceReplayMatched,
  prefetchOutcome,
  couponExpired       \* BOOLEAN: wall-clock passed coupon.expireTime

lifecycleVars == <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbCoupon,
                   dbReceived, settlement, orderBound, orderStatus, lockPending, mqOrderPaid,
                   mqCancelRefund, couponExpired>>

sweepVars == <<lockStarted, lockUpdateSent, dbDeadlineReached, expirationCutoff, expirationCandidate>>
touchVars == <<touchRequested, replayedAfterExpiry>>
raceVars == <<raceReplayOutcome, raceReplayMatched>>
prefetchVars == <<prefetchOutcome>>
vars == <<lifecycleVars, sweepVars, touchVars, raceVars, prefetchVars>>

Init ==
  /\ stock = 1
  /\ claimedRedis = 0
  /\ token = "none"
  /\ rollbackGuard = FALSE
  /\ pendingSend = FALSE
  /\ mqClaim = FALSE
  /\ dbCoupon = "none"
  /\ dbReceived = 0
  /\ settlement = "none"
  /\ orderBound = FALSE
  /\ orderStatus = "unpaid"
  /\ lockPending = FALSE
  /\ mqOrderPaid = FALSE
  /\ mqCancelRefund = FALSE
  /\ couponExpired = FALSE
  /\ lockStarted = FALSE
  /\ lockUpdateSent = FALSE
  /\ dbDeadlineReached = FALSE
  /\ expirationCutoff = "idle"
  /\ expirationCandidate = FALSE
  /\ touchRequested = FALSE
  /\ replayedAfterExpiry = FALSE
  /\ raceReplayOutcome = "idle"
  /\ raceReplayMatched = FALSE
  /\ prefetchOutcome = "idle"

\* 1. CouponServiceImpl.claim(): coupon_claim.lua + per-userCouponId token (fresh ID when previous claim drained)
ClaimLua ==
  /\ ~pendingSend
  /\ ~mqClaim
  /\ claimedRedis < 1
  /\ stock > 0
  /\ stock' = stock - 1
  /\ claimedRedis' = claimedRedis + 1
  /\ token' = "raw"
  /\ rollbackGuard' = FALSE
  /\ pendingSend' = TRUE
  /\ UNCHANGED <<mqClaim, dbCoupon, dbReceived, settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund, couponExpired>>

\* 2a. Kafka ack
ClaimKafkaAck ==
  /\ pendingSend
  /\ mqClaim' = TRUE
  /\ pendingSend' = FALSE
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, dbCoupon, dbReceived, settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund, couponExpired>>

\* 2b. Kafka timeout after broker got message -> coupon_rollback.lua (with rollbackGuard NX)
ClaimKafkaTimeoutRollback ==
  /\ pendingSend
  /\ mqClaim' = TRUE
  /\ pendingSend' = FALSE
  /\ IF token = "raw"
     THEN /\ token' = "none"
          /\ IF ~rollbackGuard
             THEN /\ rollbackGuard' = TRUE
                  /\ stock' = stock + 1
                  /\ claimedRedis' = claimedRedis - 1
             ELSE UNCHANGED <<rollbackGuard, stock, claimedRedis>>
     ELSE UNCHANGED <<stock, claimedRedis, token, rollbackGuard>>
  /\ UNCHANGED <<dbCoupon, dbReceived, settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund, couponExpired>>

\* 3. Redis token TTL (30 min) expires while Kafka consumer lags
TokenTtlExpire ==
  /\ token = "raw"
  /\ ~pendingSend
  /\ token' = "expired"
  /\ UNCHANGED <<stock, claimedRedis, rollbackGuard, pendingSend, mqClaim, dbCoupon, dbReceived, settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund, couponExpired>>

ConsumeClaim ==
  /\ mqClaim
  /\ mqClaim' = FALSE
  /\ token' = IF dbCoupon = "none" /\ token = "raw" THEN "proc" ELSE token
  /\ UNCHANGED <<stock, claimedRedis, rollbackGuard, dbCoupon, dbReceived>>
  /\ UNCHANGED <<pendingSend, settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund, couponExpired>>

PersistClaim ==
  /\ token = "proc" /\ dbCoupon = "none"
  /\ dbCoupon' = "unused"
  /\ UNCHANGED <<stock, claimedRedis, rollbackGuard, dbReceived, token, mqClaim>>
  /\ UNCHANGED <<pendingSend, settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund, couponExpired>>

ConfirmClaim ==
  /\ token = "proc" /\ dbCoupon # "none" /\ dbReceived = 0
  /\ dbReceived' = dbReceived + 1
  /\ token' = "cons"
  /\ UNCHANGED <<stock, claimedRedis, rollbackGuard, dbCoupon, mqClaim>>
  /\ UNCHANGED <<pendingSend, settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund, couponExpired>>

\* 4b. CouponStockReconcileJob fallback in quiescent window (no active tokens)
ReconcileStock ==
  /\ ~pendingSend
  /\ ~mqClaim
  /\ token \in {"none", "expired"}
  /\ (stock + dbReceived # 1 \/ claimedRedis # dbReceived)
  /\ stock' = 1 - dbReceived
  /\ claimedRedis' = dbReceived
  /\ token' = "none"
  /\ UNCHANGED <<rollbackGuard, pendingSend, mqClaim, dbCoupon, dbReceived, settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund, couponExpired>>

CouponLockAvailable ==
  /\ dbCoupon = "unused"
  /\ settlement = "none"
  /\ orderStatus = "unpaid"
  /\ ~orderBound
  /\ ~lockPending

StartCouponLock ==
  /\ ~lockStarted
  /\ ~couponExpired
  /\ CouponLockAvailable
  /\ lockStarted' = TRUE
  /\ UNCHANGED <<lifecycleVars, lockUpdateSent, dbDeadlineReached, expirationCutoff, expirationCandidate>>

SendCouponLockUpdate ==
  /\ lockStarted
  /\ ~lockUpdateSent
  /\ ~couponExpired
  /\ ~dbDeadlineReached
  /\ lockUpdateSent' = TRUE
  /\ UNCHANGED <<lifecycleVars, lockStarted, dbDeadlineReached, expirationCutoff, expirationCandidate>>

CommitCouponLock ==
  /\ lockUpdateSent
  /\ CouponLockAvailable
  /\ lockStarted' = FALSE
  /\ lockUpdateSent' = FALSE
  /\ dbCoupon' = "locked"
  /\ settlement' = "locked"
  /\ lockPending' = TRUE
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbReceived,
                  orderBound, orderStatus, mqOrderPaid, mqCancelRefund, couponExpired,
                  dbDeadlineReached, expirationCutoff, expirationCandidate>>

AbortCouponLock ==
  /\ lockStarted
  /\ lockStarted' = FALSE
  /\ lockUpdateSent' = FALSE
  /\ UNCHANGED <<lifecycleVars, dbDeadlineReached, expirationCutoff, expirationCandidate>>

QuoteCannotAuthorizeBinding == [][~orderBound /\ orderBound' =>
  lockPending /\ orderStatus = "unpaid" /\ ~lockPending']_vars

BindOrderSuccess ==
  /\ lockPending
  /\ orderStatus = "unpaid"
  /\ ~orderBound
  /\ orderBound' = TRUE
  /\ lockPending' = FALSE
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbCoupon, dbReceived, settlement, orderStatus, mqOrderPaid, mqCancelRefund, couponExpired>>

BindOrderFailCompensateUnlock ==
  /\ lockPending
  /\ lockPending' = FALSE
  /\ IF settlement = "locked"
     THEN /\ settlement' = "cancelled"
          /\ dbCoupon' = IF couponExpired THEN "expired" ELSE "unused"
     ELSE UNCHANGED <<settlement, dbCoupon>>
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbReceived, orderBound, orderStatus, mqOrderPaid, mqCancelRefund, couponExpired>>

BindOrderFailCompensationLost ==
  /\ lockPending
  /\ lockPending' = FALSE
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbCoupon, dbReceived, settlement, orderBound, orderStatus, mqOrderPaid, mqCancelRefund, couponExpired>>

PayOrder ==
  /\ orderStatus = "unpaid"
  /\ orderStatus' = "paid"
  /\ mqOrderPaid' = IF orderBound THEN TRUE ELSE mqOrderPaid
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbCoupon, dbReceived, settlement, orderBound, lockPending, mqCancelRefund, couponExpired>>

ConsumeOrderPaid ==
  /\ mqOrderPaid
  /\ mqOrderPaid' = FALSE
  /\ IF settlement = "locked" /\ dbCoupon = "locked"
     THEN /\ settlement' = "settled"
          /\ dbCoupon' = "used"
     ELSE UNCHANGED <<settlement, dbCoupon>>
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbReceived, orderBound, orderStatus, lockPending, mqCancelRefund, couponExpired>>

DropOrderPaidEvent ==
  /\ mqOrderPaid
  /\ mqOrderPaid' = FALSE
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbCoupon, dbReceived, settlement, orderBound, orderStatus, lockPending, mqCancelRefund, couponExpired>>

CancelOrder ==
  /\ orderStatus = "unpaid"
  /\ orderStatus' = "cancelled"
  /\ mqCancelRefund' = TRUE
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbCoupon, dbReceived, settlement, orderBound, lockPending, mqOrderPaid, couponExpired>>

LateCancel ==
  /\ orderStatus = "paid" /\ ~mqCancelRefund
  /\ mqCancelRefund' = TRUE
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbCoupon, dbReceived, settlement,
                orderBound, orderStatus, lockPending, mqOrderPaid, couponExpired>>

ConsumeOrderCancelled ==
  /\ mqCancelRefund
  /\ mqCancelRefund' = FALSE
  /\ IF orderStatus = "cancelled" /\ settlement = "locked" /\ dbCoupon = "locked"
     THEN /\ settlement' = "cancelled"
          /\ dbCoupon' = IF couponExpired THEN "expired" ELSE "unused"
     ELSE UNCHANGED <<settlement, dbCoupon>>
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbReceived, orderBound, orderStatus, lockPending, mqOrderPaid, couponExpired>>

DropCancelEvent ==
  /\ mqCancelRefund
  /\ mqCancelRefund' = FALSE
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbCoupon, dbReceived, settlement, orderBound, orderStatus, lockPending, mqOrderPaid, couponExpired>>

SweepExpiredLock ==
  /\ settlement = "locked"
  /\ dbCoupon = "locked"
  /\ orderStatus # "unpaid"
  /\ IF orderStatus = "paid" /\ orderBound
     THEN /\ settlement' = "settled"
          /\ dbCoupon' = "used"
     ELSE /\ settlement' = "cancelled"
          /\ dbCoupon' = IF couponExpired THEN "expired" ELSE "unused"
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbReceived, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund, couponExpired>>

CouponTimePass ==
  /\ ~couponExpired
  /\ couponExpired' = TRUE
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbCoupon, dbReceived, settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund>>

DatabaseTimePass ==
  /\ ~dbDeadlineReached
  /\ dbDeadlineReached' = TRUE
  /\ UNCHANGED <<lifecycleVars, lockStarted, lockUpdateSent, expirationCutoff, expirationCandidate>>

StartExpirationScan ==
  /\ expirationCutoff = "idle"
  /\ expirationCutoff' = IF couponExpired THEN "reachedDeadline" ELSE "beforeDeadline"
  /\ UNCHANGED <<lifecycleVars, lockStarted, lockUpdateSent, dbDeadlineReached, expirationCandidate>>

DueAndUnused == couponExpired /\ dbCoupon = "unused"

RequestExpirationTouch ==
  /\ DueAndUnused
  /\ ~touchRequested
  /\ touchRequested' = TRUE
  /\ UNCHANGED <<lifecycleVars, sweepVars, replayedAfterExpiry>>

RollbackLateLock ==
  /\ lockStarted
  /\ ~lockUpdateSent
  /\ (couponExpired \/ dbDeadlineReached)
  /\ lockStarted' = FALSE
  /\ touchRequested' = (touchRequested \/ DueAndUnused)
  /\ UNCHANGED <<lifecycleVars, lockUpdateSent, dbDeadlineReached, expirationCutoff, expirationCandidate, replayedAfterExpiry>>

WriteExpirationTouch ==
  /\ touchRequested
  /\ touchRequested' = FALSE
  /\ dbCoupon' = IF DueAndUnused THEN "expired" ELSE dbCoupon
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbReceived,
                  settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund,
                  couponExpired, sweepVars, replayedAfterExpiry>>

ReplayExpiredOrderLock ==
  /\ couponExpired
  /\ settlement \in {"locked", "settled"}
  /\ ~replayedAfterExpiry
  /\ replayedAfterExpiry' = TRUE
  /\ UNCHANGED <<lifecycleVars, sweepVars, touchRequested>>

ReplayMatches(ownerMatch, orderMatch, couponMatch, merchantMatch, templateMatch) ==
  /\ ownerMatch
  /\ orderMatch
  /\ couponMatch
  /\ merchantMatch
  /\ templateMatch
  /\ settlement \in {"locked", "settled"}

RaceReplayStep ==
  /\ raceReplayOutcome = "idle"
  /\ lockStarted \/ settlement \in {"locked", "settled", "cancelled"}
  /\ \E ownerMatch, orderMatch, couponMatch, merchantMatch, templateMatch \in BOOLEAN :
       LET validMatch == ReplayMatches(ownerMatch, orderMatch, couponMatch, merchantMatch, templateMatch)
       IN /\ raceReplayMatched' = validMatch
          /\ raceReplayOutcome' = IF validMatch THEN "reused" ELSE "rejected"
  /\ UNCHANGED <<lifecycleVars, sweepVars, touchVars, prefetchVars>>

CombinedPrefetchStep ==
  /\ prefetchOutcome = "idle"
  /\ ~pendingSend
  /\ ~mqClaim
  /\ ~lockStarted
  /\ expirationCutoff = "idle"
  /\ ~touchRequested
  /\ raceReplayOutcome = "idle"
  /\ (token = "cons" \/ dbCoupon = "none")
  /\ \E complete, ownerMatch, orderMatch, couponMatch, merchantMatch, templateMatch \in BOOLEAN :
       LET fallbackNeeded == ~complete \/ dbCoupon = "none" \/ ~ownerMatch \/ ~couponMatch
           settlementReplay ==
             ~fallbackNeeded
             /\ dbCoupon \in {"locked", "used"}
             /\ ReplayMatches(ownerMatch, orderMatch, couponMatch, merchantMatch, templateMatch)
           newLockReady ==
             ~fallbackNeeded
             /\ merchantMatch
             /\ settlement = "none"
             /\ dbCoupon = "unused"
             /\ ~couponExpired
       IN prefetchOutcome' =
            IF fallbackNeeded THEN "fallback"
            ELSE IF settlementReplay THEN "replayed"
            ELSE IF newLockReady THEN "new_lock"
            ELSE "rejected"
  /\ UNCHANGED <<lifecycleVars, sweepVars, touchVars, raceVars>>

MatchesExpirationCutoff == expirationCutoff = "reachedDeadline" /\ dbCoupon = "unused"

SelectExpirationCandidate ==
  /\ expirationCutoff # "idle"
  /\ ~expirationCandidate
  /\ expirationCandidate' = MatchesExpirationCutoff
  /\ expirationCutoff' = IF expirationCandidate' THEN expirationCutoff ELSE "idle"
  /\ UNCHANGED <<lifecycleVars, lockStarted, lockUpdateSent, dbDeadlineReached>>

WriteExpirationCandidate ==
  /\ expirationCandidate
  /\ expirationCandidate' = FALSE
  /\ expirationCutoff' = "idle"
  /\ dbCoupon' = IF MatchesExpirationCutoff THEN "expired" ELSE dbCoupon
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbReceived,
                  settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund,
                  couponExpired, lockStarted, lockUpdateSent, dbDeadlineReached>>

InterruptExpiration ==
  /\ expirationCandidate
  /\ expirationCandidate' = FALSE
  /\ expirationCutoff' = "idle"
  /\ UNCHANGED <<lifecycleVars, lockStarted, lockUpdateSent, dbDeadlineReached>>

Done ==
  /\ ~pendingSend
  /\ ~mqClaim
  /\ ~lockPending
  /\ ~mqOrderPaid
  /\ ~mqCancelRefund
  /\ ~(settlement = "locked" /\ orderStatus # "unpaid")
  /\ ~lockStarted
  /\ expirationCutoff = "idle"
  /\ ~touchRequested
  /\ ~DueAndUnused
  /\ UNCHANGED vars

LifecycleNext ==
  \/ ClaimLua
  \/ ClaimKafkaAck
  \/ ClaimKafkaTimeoutRollback
  \/ TokenTtlExpire
  \/ ConsumeClaim
  \/ PersistClaim
  \/ ConfirmClaim
  \/ ReconcileStock
  \/ BindOrderSuccess
  \/ BindOrderFailCompensateUnlock
  \/ BindOrderFailCompensationLost
  \/ PayOrder
  \/ ConsumeOrderPaid
  \/ DropOrderPaidEvent
  \/ CancelOrder
  \/ LateCancel \/ ConsumeOrderCancelled
  \/ DropCancelEvent
  \/ SweepExpiredLock
  \/ CouponTimePass

NextWithoutTouch ==
  \/ LifecycleNext /\ UNCHANGED sweepVars
  \/ DatabaseTimePass
  \/ StartCouponLock
  \/ SendCouponLockUpdate
  \/ CommitCouponLock
  \/ AbortCouponLock
  \/ StartExpirationScan
  \/ SelectExpirationCandidate
  \/ WriteExpirationCandidate
  \/ InterruptExpiration

NextWithoutRace ==
  \/ NextWithoutTouch /\ UNCHANGED touchVars
  \/ RequestExpirationTouch
  \/ RollbackLateLock
  \/ WriteExpirationTouch
  \/ ReplayExpiredOrderLock

Next ==
  \/ NextWithoutRace /\ UNCHANGED <<raceVars, prefetchVars>>
  \/ RaceReplayStep
  \/ CombinedPrefetchStep
  \/ Done

\* ===== Invariants =====

CouponStockConserved ==
  /\ stock + claimedRedis = 1
  /\ dbReceived <= claimedRedis
  /\ (~pendingSend /\ ~mqClaim) =>
      (claimedRedis = dbReceived + (IF token \in {"expired", "proc"} THEN 1 ELSE 0))

SettlementCouponConsistency ==
  /\ (settlement = "locked") <=> (dbCoupon = "locked")
  /\ (settlement = "settled") <=> (dbCoupon = "used")
  /\ (settlement = "cancelled") => (dbCoupon \in {"unused", "expired"})

NoUnlockedCouponWhileBoundUnpaid ==
  (orderBound /\ orderStatus = "unpaid") => (settlement = "locked" /\ dbCoupon = "locked")

NoUsedCouponOnCancelledOrUnboundOrder ==
  (dbCoupon = "used" \/ settlement = "settled") => (orderBound /\ orderStatus = "paid")

PaidBoundOrderNeverCancelsSettlement ==
  (orderStatus = "paid" /\ orderBound) => (settlement # "cancelled")

ConfirmedOnlyAfterWallet == dbReceived = 1 => dbCoupon # "none"
ProcessedClaimsSettle == (token = "proc") ~> (token = "cons" /\ dbReceived = 1)
Spec == Init /\ [][Next]_vars
             /\ WF_vars(PersistClaim /\ UNCHANGED <<sweepVars, touchVars, raceVars, prefetchVars>>)
             /\ WF_vars(ConfirmClaim /\ UNCHANGED <<sweepVars, touchVars, raceVars, prefetchVars>>)
             /\ WF_vars(StartExpirationScan /\ UNCHANGED <<touchVars, raceVars, prefetchVars>>)
             /\ WF_vars(SelectExpirationCandidate /\ UNCHANGED <<touchVars, raceVars, prefetchVars>>)
             /\ SF_vars(WriteExpirationCandidate /\ UNCHANGED <<touchVars, raceVars, prefetchVars>>)
             /\ WF_vars(WriteExpirationTouch /\ UNCHANGED <<raceVars, prefetchVars>>)

NoExpirationOverwrite ==
  [][((WriteExpirationCandidate \/ WriteExpirationTouch) /\ dbCoupon \in {"locked", "used"})
      => UNCHANGED dbCoupon]_vars

NoLateLockUpdate ==
  [][(~lockUpdateSent /\ lockUpdateSent') => (~couponExpired /\ ~dbDeadlineReached)]_vars

LockRequiresTimelyUpdate ==
  [][(dbCoupon = "unused" /\ dbCoupon' = "locked") => lockUpdateSent]_vars

ReplayPreservesLock ==
  [][(~replayedAfterExpiry /\ replayedAfterExpiry') =>
      (settlement \in {"locked", "settled"} /\ UNCHANGED <<settlement, dbCoupon, orderBound>>)]_vars

NoPrematureExpiration == (dbCoupon = "expired") => couponExpired

ExpirationProgress == DueAndUnused ~> (dbCoupon # "unused")
TouchProgress == touchRequested ~> ~touchRequested

TouchCompletesExpiration ==
  [][(touchRequested /\ ~touchRequested' /\ DueAndUnused) => dbCoupon' = "expired"]_vars

RaceReplayOutcomeValid ==
  /\ raceReplayOutcome \in {"idle", "reused", "rejected"}
  /\ (raceReplayOutcome = "reused") => raceReplayMatched
  /\ (raceReplayOutcome = "rejected") => ~raceReplayMatched
  /\ (raceReplayOutcome = "idle") => ~raceReplayMatched

RaceReplayPreservesLockAndRejectsConflict ==
  [][(raceReplayOutcome = "idle" /\ raceReplayOutcome' = "reused") =>
      (settlement \in {"locked", "settled"}
       /\ dbCoupon \in {"locked", "used"}
       /\ UNCHANGED <<settlement, dbCoupon, orderBound>>)]_vars

RaceReplayConflictNeverReusesOrMutates ==
  [][(raceReplayOutcome = "idle" /\ raceReplayOutcome' = "rejected") =>
      (~raceReplayMatched' /\ UNCHANGED <<settlement, dbCoupon, orderBound>>)]_vars

CombinedPrefetchOutcomeValid ==
  prefetchOutcome \in {"idle", "new_lock", "replayed", "fallback", "rejected"}

CombinedPrefetchReplayPreservesState ==
  [][(prefetchOutcome = "idle" /\ prefetchOutcome' = "replayed") =>
      (settlement \in {"locked", "settled"}
       /\ dbCoupon \in {"locked", "used"}
       /\ UNCHANGED <<settlement, dbCoupon, orderBound>>)]_vars

CombinedPrefetchNewLockRequiresAvailable ==
  [][(prefetchOutcome = "idle" /\ prefetchOutcome' = "new_lock") =>
      (settlement = "none"
       /\ dbCoupon = "unused"
       /\ ~couponExpired
       /\ UNCHANGED <<settlement, dbCoupon, orderBound>>)]_vars

CombinedPrefetchFallbackOrRejectNeverMutates ==
  [][(prefetchOutcome = "idle" /\ prefetchOutcome' \in {"fallback", "rejected"}) =>
      UNCHANGED <<settlement, dbCoupon, orderBound>>]_vars

CombinedPrefetchDanglingSettlementFallsBack ==
  [][(prefetchOutcome = "idle" /\ prefetchOutcome' # "idle" /\ dbCoupon = "none") =>
      prefetchOutcome' = "fallback"]_vars

====
