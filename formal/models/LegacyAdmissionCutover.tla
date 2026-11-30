---- MODULE LegacyAdmissionCutover ----
EXTENDS Naturals, FiniteSets
CONSTANTS Users, Total
VARIABLES phase, owners, orderStatus, remaining, inFlight, imported, available, projected, pending, waitingFinish
vars == <<phase, owners, orderStatus, remaining, inFlight, imported, available, projected, pending, waitingFinish>>
Eligible(user) == orderStatus[user] \in {"unpaid", "paid"}
OrderOwners == {u \in Users : Eligible(u)}
Init ==
  /\ phase = "legacy" /\ owners \in SUBSET Users
  /\ orderStatus \in [Users -> {"unpaid", "paid", "cancelled", "unknown"}]
  /\ remaining \in 0..Total /\ inFlight \in BOOLEAN
  /\ imported = {} /\ available = 0 /\ projected = FALSE
  /\ pending = FALSE /\ waitingFinish = FALSE
Freeze ==
  /\ phase = "legacy" /\ phase' = "frozen"
  /\ UNCHANGED <<owners, orderStatus, remaining, inFlight, imported, available, projected, pending, waitingFinish>>
CommitLedger ==
  /\ phase = "frozen" /\ ~inFlight
  /\ Cardinality(owners) = Cardinality(OrderOwners)
  /\ \A u \in owners : Eligible(u)
  /\ remaining + Cardinality(owners) = Total
  /\ phase' = "staged" /\ imported' = owners /\ available' = remaining
  /\ pending' = TRUE /\ UNCHANGED <<owners, orderStatus, remaining, inFlight, projected, waitingFinish>>
Install ==
  /\ phase = "staged" /\ projected' = TRUE
  /\ UNCHANGED <<phase, owners, orderStatus, remaining, inFlight, imported, available, pending, waitingFinish>>
LoseProjection ==
  /\ phase = "staged" /\ projected /\ projected' = FALSE
  /\ UNCHANGED <<phase, owners, orderStatus, remaining, inFlight, imported, available, pending, waitingFinish>>
Publish ==
  /\ phase = "staged" /\ projected /\ phase' = "managed" /\ pending' = FALSE
  /\ UNCHANGED <<owners, orderStatus, remaining, inFlight, imported, available, projected, waitingFinish>>
BeginRetry ==
  /\ phase = "staged" /\ pending /\ ~waitingFinish /\ waitingFinish' = TRUE
  /\ UNCHANGED <<phase, owners, orderStatus, remaining, inFlight, imported, available, projected, pending>>
FinishRetry ==
  /\ waitingFinish /\ ~pending /\ waitingFinish' = FALSE
  /\ UNCHANGED <<phase, owners, orderStatus, remaining, inFlight, imported, available, projected, pending>>
EndExpired ==
  /\ phase = "staged" /\ pending /\ phase' = "ended" /\ pending' = FALSE
  /\ UNCHANGED <<owners, orderStatus, remaining, inFlight, imported, available, projected, waitingFinish>>
Next == Freeze \/ CommitLedger \/ Install \/ LoseProjection \/ Publish \/ BeginRetry \/ FinishRetry \/ EndExpired \/ UNCHANGED vars
EvidenceMatches == phase \in {"staged", "managed", "ended"} => imported = OrderOwners /\ imported = owners /\ ~inFlight
Conserved == phase \in {"staged", "managed", "ended"} => available + Cardinality(imported) = Total
ClosedBeforeProof == phase \in {"legacy", "frozen"} => available = 0 /\ imported = {}
ProjectedAfterCommit == projected => phase \in {"staged", "managed", "ended"}
CanResume == phase = "staged" => IF projected THEN ENABLED Publish ELSE ENABLED Install
ReopenedWithoutPendingCutover == pending <=> phase = "staged"
StaleFinishIsHarmless == waitingFinish /\ phase \in {"managed", "ended"} => ENABLED FinishRetry
====
