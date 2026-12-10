---- MODULE CouponLifecycle ----
EXTENDS Naturals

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
  expirationCutoff,
  expirationCandidate,
  couponExpired       \* BOOLEAN: wall-clock passed coupon.expireTime

lifecycleVars == <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbCoupon,
                   dbReceived, settlement, orderBound, orderStatus, lockPending, mqOrderPaid,
                   mqCancelRefund, couponExpired>>

vars == <<lifecycleVars, lockStarted, expirationCutoff, expirationCandidate>>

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
  /\ expirationCutoff = "idle"
  /\ expirationCandidate = FALSE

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
  /\ IF dbCoupon = "none" /\ token \in {"raw", "proc"}
     THEN /\ dbCoupon' = "unused"
          /\ dbReceived' = dbReceived + 1
          /\ token' = "cons"
          /\ UNCHANGED <<stock, claimedRedis, rollbackGuard>>
     ELSE UNCHANGED <<stock, claimedRedis, rollbackGuard, dbCoupon, dbReceived, token>>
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
  /\ UNCHANGED <<lifecycleVars, expirationCutoff, expirationCandidate>>

CommitCouponLock ==
  /\ lockStarted
  /\ CouponLockAvailable
  /\ lockStarted' = FALSE
  /\ dbCoupon' = "locked"
  /\ settlement' = "locked"
  /\ lockPending' = TRUE
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbReceived,
                  orderBound, orderStatus, mqOrderPaid, mqCancelRefund, couponExpired, expirationCutoff, expirationCandidate>>

AbortCouponLock ==
  /\ lockStarted
  /\ lockStarted' = FALSE
  /\ UNCHANGED <<lifecycleVars, expirationCutoff, expirationCandidate>>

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

ConsumeOrderCancelled ==
  /\ mqCancelRefund
  /\ mqCancelRefund' = FALSE
  /\ IF settlement = "locked" /\ dbCoupon = "locked"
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

StartExpirationScan ==
  /\ expirationCutoff = "idle"
  /\ expirationCutoff' = IF couponExpired THEN "reachedDeadline" ELSE "beforeDeadline"
  /\ UNCHANGED <<lifecycleVars, lockStarted, expirationCandidate>>

DueAndUnused == couponExpired /\ dbCoupon = "unused"

MatchesExpirationCutoff == expirationCutoff = "reachedDeadline" /\ dbCoupon = "unused"

SelectExpirationCandidate ==
  /\ expirationCutoff # "idle"
  /\ ~expirationCandidate
  /\ expirationCandidate' = MatchesExpirationCutoff
  /\ expirationCutoff' = IF expirationCandidate' THEN expirationCutoff ELSE "idle"
  /\ UNCHANGED <<lifecycleVars, lockStarted>>

WriteExpirationCandidate ==
  /\ expirationCandidate
  /\ expirationCandidate' = FALSE
  /\ expirationCutoff' = "idle"
  /\ dbCoupon' = IF MatchesExpirationCutoff THEN "expired" ELSE dbCoupon
  /\ UNCHANGED <<stock, claimedRedis, token, rollbackGuard, pendingSend, mqClaim, dbReceived,
                  settlement, orderBound, orderStatus, lockPending, mqOrderPaid, mqCancelRefund,
                  couponExpired, lockStarted>>

InterruptExpiration ==
  /\ expirationCandidate
  /\ expirationCandidate' = FALSE
  /\ expirationCutoff' = "idle"
  /\ UNCHANGED <<lifecycleVars, lockStarted>>

Done ==
  /\ ~pendingSend
  /\ ~mqClaim
  /\ ~lockPending
  /\ ~mqOrderPaid
  /\ ~mqCancelRefund
  /\ ~(settlement = "locked" /\ orderStatus # "unpaid")
  /\ ~lockStarted
  /\ expirationCutoff = "idle"
  /\ ~DueAndUnused
  /\ UNCHANGED vars

LifecycleNext ==
  \/ ClaimLua
  \/ ClaimKafkaAck
  \/ ClaimKafkaTimeoutRollback
  \/ TokenTtlExpire
  \/ ConsumeClaim
  \/ ReconcileStock
  \/ BindOrderSuccess
  \/ BindOrderFailCompensateUnlock
  \/ BindOrderFailCompensationLost
  \/ PayOrder
  \/ ConsumeOrderPaid
  \/ DropOrderPaidEvent
  \/ CancelOrder
  \/ ConsumeOrderCancelled
  \/ DropCancelEvent
  \/ SweepExpiredLock
  \/ CouponTimePass

Next ==
  \/ LifecycleNext /\ UNCHANGED <<lockStarted, expirationCutoff, expirationCandidate>>
  \/ StartCouponLock
  \/ CommitCouponLock
  \/ AbortCouponLock
  \/ StartExpirationScan
  \/ SelectExpirationCandidate
  \/ WriteExpirationCandidate
  \/ InterruptExpiration
  \/ Done

\* ===== Invariants =====

CouponStockConserved ==
  /\ stock + claimedRedis = 1
  /\ dbReceived <= claimedRedis
  /\ (~pendingSend /\ ~mqClaim) =>
      (claimedRedis = dbReceived + (IF token = "expired" THEN 1 ELSE 0))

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

Spec == Init /\ [][Next]_vars
             /\ WF_vars(StartExpirationScan)
             /\ WF_vars(SelectExpirationCandidate)
             /\ SF_vars(WriteExpirationCandidate)

NoExpirationOverwrite ==
  [][(WriteExpirationCandidate /\ dbCoupon \in {"locked", "used"}) => UNCHANGED dbCoupon]_vars

NoPrematureExpiration == (dbCoupon = "expired") => couponExpired

ExpirationProgress == DueAndUnused ~> (dbCoupon # "unused")

====
