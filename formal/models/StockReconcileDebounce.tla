---- MODULE StockReconcileDebounce ----
EXTENDS Naturals

CONSTANTS Total, MaxAutoFix

VARIABLES
  unconfirmed,
  dbCount,
  redisStock,
  inFlightToken,
  pendingDir,
  phase,
  observedStock,
  autoFixCount,
  alertCount,
  lastAction,
  lastHadInFlight,
  lastHadPendingSameDir,
  lastDriftAbs,
  claimDrift

vars == <<unconfirmed, dbCount, redisStock, inFlightToken, pendingDir, phase, observedStock, autoFixCount, alertCount, lastAction, lastHadInFlight, lastHadPendingSameDir, lastDriftAbs, claimDrift>>

ExpectedStock == Total - dbCount

DriftDir ==
  IF ExpectedStock > redisStock THEN "UNDER"
  ELSE IF ExpectedStock < redisStock THEN "OVER"
  ELSE IF claimDrift THEN "CLAIMS" ELSE "NONE"

AbsDiff ==
  IF ExpectedStock = redisStock THEN (IF claimDrift THEN 1 ELSE 0)
  ELSE IF ExpectedStock > redisStock THEN ExpectedStock - redisStock
  ELSE redisStock - ExpectedStock

Init ==
  /\ unconfirmed = 0
  /\ dbCount = 0
  /\ redisStock = Total
  /\ inFlightToken = 0
  /\ pendingDir = "NONE"
  /\ phase = "IDLE"
  /\ observedStock = Total
  /\ autoFixCount = 0
  /\ alertCount = 0
  /\ lastAction = "INIT"
  /\ lastHadInFlight = FALSE
  /\ lastHadPendingSameDir = FALSE
  /\ claimDrift = FALSE
  /\ lastDriftAbs = 0

ClaimPreDeduct ==
  /\ redisStock > 0
  /\ dbCount + inFlightToken < Total
  /\ redisStock' = redisStock - 1
  /\ inFlightToken' = inFlightToken + 1
  /\ lastAction' = "CLAIM"
  /\ lastHadInFlight' = (inFlightToken > 0)
  /\ lastHadPendingSameDir' = FALSE
  /\ lastDriftAbs' = AbsDiff
  /\ phase' = IF phase = "OBSERVED" THEN "INVALID" ELSE phase
  /\ UNCHANGED <<claimDrift, dbCount, pendingDir, observedStock, autoFixCount, alertCount>>

ConsumerCommit ==
  /\ inFlightToken > 0
  /\ dbCount < Total
  /\ inFlightToken' = inFlightToken - 1
  /\ dbCount' = dbCount + 1
  /\ lastAction' = "COMMIT"
  /\ lastHadInFlight' = TRUE
  /\ lastHadPendingSameDir' = FALSE
  /\ lastDriftAbs' = AbsDiff
  /\ UNCHANGED <<claimDrift, redisStock, pendingDir, phase, observedStock, autoFixCount, alertCount>>

SimulateUnderDrift ==
  /\ phase = "IDLE"
  /\ inFlightToken = 0
  /\ redisStock > 0
  /\ redisStock' = redisStock - 1
  /\ lastAction' = "DRIFT"
  /\ lastHadInFlight' = FALSE
  /\ lastHadPendingSameDir' = FALSE
  /\ lastDriftAbs' = AbsDiff
  /\ UNCHANGED <<claimDrift, dbCount, inFlightToken, pendingDir, phase, observedStock, autoFixCount, alertCount>>

SimulateOverDrift ==
  /\ phase = "IDLE"
  /\ inFlightToken = 0
  /\ redisStock < Total
  /\ redisStock' = redisStock + 1
  /\ lastAction' = "DRIFT"
  /\ lastHadInFlight' = FALSE
  /\ lastHadPendingSameDir' = FALSE
  /\ lastDriftAbs' = AbsDiff
  /\ UNCHANGED <<claimDrift, dbCount, inFlightToken, pendingDir, phase, observedStock, autoFixCount, alertCount>>

SimulateUserDrift ==
  /\ phase = "IDLE"
  /\ inFlightToken = 0
  /\ ~claimDrift
  /\ claimDrift' = TRUE
  /\ lastAction' = "USER_DRIFT"
  /\ UNCHANGED <<dbCount, redisStock, inFlightToken, pendingDir, phase, observedStock,
                 autoFixCount, alertCount, lastHadInFlight, lastHadPendingSameDir, lastDriftAbs>>

ReconcileMatched ==
  /\ phase = "IDLE"
  /\ inFlightToken = 0
  /\ DriftDir = "NONE"
  /\ pendingDir' = "NONE"
  /\ lastAction' = "MATCH"
  /\ lastHadInFlight' = FALSE
  /\ lastHadPendingSameDir' = FALSE
  /\ lastDriftAbs' = 0
  /\ UNCHANGED <<claimDrift, dbCount, redisStock, inFlightToken, phase, observedStock, autoFixCount, alertCount>>

ReconcileRound1 ==
  /\ phase = "IDLE"
  /\ inFlightToken = 0
  /\ DriftDir # "NONE"
  /\ pendingDir # DriftDir
  /\ pendingDir' = DriftDir
  /\ lastAction' = "ROUND1"
  /\ lastHadInFlight' = FALSE
  /\ lastHadPendingSameDir' = FALSE
  /\ lastDriftAbs' = AbsDiff
  /\ UNCHANGED <<claimDrift, dbCount, redisStock, inFlightToken, phase, observedStock, autoFixCount, alertCount>>

ObserveRound2 ==
  /\ phase = "IDLE"
  /\ inFlightToken = 0
  /\ DriftDir # "NONE"
  /\ pendingDir = DriftDir
  /\ AbsDiff <= MaxAutoFix
  /\ autoFixCount < Total
  /\ phase' = "OBSERVED"
  /\ observedStock' = redisStock
  /\ lastAction' = "OBSERVE"
  /\ lastHadInFlight' = FALSE
  /\ lastHadPendingSameDir' = TRUE
  /\ lastDriftAbs' = AbsDiff
  /\ UNCHANGED <<claimDrift, dbCount, redisStock, inFlightToken, pendingDir, autoFixCount, alertCount>>

CommitRound2AutoFix ==
  /\ phase = "OBSERVED"
  /\ inFlightToken = 0
  /\ redisStock = observedStock
  /\ redisStock' = ExpectedStock
  /\ pendingDir' = "NONE"
  /\ phase' = "IDLE"
  /\ autoFixCount' = autoFixCount + 1
  /\ lastAction' = "AUTOFIX"
  /\ lastHadInFlight' = FALSE
  /\ lastHadPendingSameDir' = TRUE
  /\ lastDriftAbs' = AbsDiff
  /\ claimDrift' = FALSE
  /\ UNCHANGED <<dbCount, inFlightToken, observedStock, alertCount>>

AbortRound2OnCasMismatch ==
  /\ phase \in {"OBSERVED", "INVALID"}
  /\ (phase = "INVALID" \/ redisStock # observedStock \/ inFlightToken > 0)
  /\ phase' = "IDLE"
  /\ lastAction' = "CAS_ABORT"
  /\ lastHadInFlight' = (inFlightToken > 0)
  /\ lastHadPendingSameDir' = TRUE
  /\ lastDriftAbs' = AbsDiff
  /\ UNCHANGED <<claimDrift, dbCount, redisStock, inFlightToken, pendingDir, observedStock, autoFixCount, alertCount>>

ReconcileRound2Alert ==
  /\ phase = "IDLE"
  /\ inFlightToken = 0
  /\ DriftDir # "NONE"
  /\ pendingDir = DriftDir
  /\ AbsDiff > MaxAutoFix
  /\ alertCount < Total
  /\ pendingDir' = "NONE"
  /\ alertCount' = alertCount + 1
  /\ lastAction' = "ALERT"
  /\ lastHadInFlight' = FALSE
  /\ lastHadPendingSameDir' = TRUE
  /\ lastDriftAbs' = AbsDiff
  /\ UNCHANGED <<claimDrift, dbCount, redisStock, inFlightToken, phase, observedStock, autoFixCount>>

SkipBusyTemplate ==
  /\ phase = "IDLE" /\ inFlightToken > 0
  /\ lastAction' = "SHARED_SCAN_SKIP" /\ lastHadInFlight' = TRUE
  /\ UNCHANGED <<dbCount, redisStock, inFlightToken, pendingDir, phase, observedStock, autoFixCount,
                  alertCount, lastHadPendingSameDir, lastDriftAbs, claimDrift>>

GeneralStep ==
  \/ SkipBusyTemplate
  \/ ClaimPreDeduct
  \/ SimulateUnderDrift
  \/ SimulateOverDrift
  \/ SimulateUserDrift
  \/ ReconcileMatched
  \/ ReconcileRound1
  \/ ObserveRound2
  \/ CommitRound2AutoFix
  \/ AbortRound2OnCasMismatch
  \/ ReconcileRound2Alert

ConfirmWallet ==
  /\ unconfirmed > 0
  /\ unconfirmed' = unconfirmed - 1
  /\ lastAction' = "CONFIRM"
  /\ UNCHANGED <<dbCount, redisStock, inFlightToken, pendingDir, phase, observedStock,
                 autoFixCount, alertCount, lastHadInFlight, lastHadPendingSameDir, lastDriftAbs, claimDrift>>

Next ==
  \/ ConsumerCommit /\ unconfirmed' = unconfirmed + 1
  \/ ConfirmWallet
  \/ GeneralStep /\ UNCHANGED unconfirmed
     /\ (unconfirmed = 0 \/ lastAction' \notin {"AUTOFIX", "OBSERVE", "ALERT", "ROUND1"})

NoRepairDuringPartialCommit == unconfirmed \in 0..dbCount /\ (lastAction = "AUTOFIX" => unconfirmed = 0)

NoFixWhileTokenInFlight ==
  (lastAction \in {"AUTOFIX", "ALERT"}) => ~lastHadInFlight

NoAutoFixWithoutPriorSameDirectionObservation ==
  (lastAction = "AUTOFIX") => (lastHadPendingSameDir /\ lastDriftAbs > 0 /\ lastDriftAbs <= MaxAutoFix)

LargeDriftRaisesAlertWithoutAutoFix ==
  (lastAction = "ALERT") => (lastHadPendingSameDir /\ lastDriftAbs > MaxAutoFix)

CasPreventsOverwritingConcurrentClaim ==
  (lastAction = "AUTOFIX") => (redisStock = ExpectedStock /\ inFlightToken = 0 /\ ~claimDrift)

====
