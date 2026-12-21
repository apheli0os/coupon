---- MODULE LegacyCancellation ----
EXTENDS Naturals
VARIABLES phase, order, legacyHeld, captured, sqlHeld, available, acknowledged, response
vars == <<phase, order, legacyHeld, captured, sqlHeld, available, acknowledged, response>>

Init ==
    /\ phase = "legacy" /\ order = "unpaid" /\ legacyHeld = TRUE
    /\ captured = FALSE /\ sqlHeld = "none" /\ available = 0
    /\ acknowledged = FALSE /\ response = FALSE

Cancel ==
    /\ order = "unpaid" /\ order' = "cancelled"
    /\ UNCHANGED <<phase, legacyHeld, captured, sqlHeld, available, acknowledged, response>>

StartCutover ==
    /\ phase = "legacy"
    /\ IF legacyHeld THEN order = "unpaid" ELSE acknowledged
    /\ phase' = "checking" /\ captured' = legacyHeld
    /\ UNCHANGED <<order, legacyHeld, sqlHeld, available, acknowledged, response>>

CommitLedger ==
    /\ phase = "checking" /\ phase' = "staged"
    /\ sqlHeld' = IF captured THEN "old" ELSE "none"
    /\ available' = IF captured THEN 0 ELSE 1
    /\ UNCHANGED <<order, legacyHeld, captured, acknowledged, response>>

RetryCutover ==
    /\ phase = "checking" /\ phase' = "legacy"
    /\ UNCHANGED <<order, legacyHeld, captured, sqlHeld, available, acknowledged, response>>

ReleaseLegacy ==
    /\ order = "cancelled" /\ phase = "legacy"
    /\ legacyHeld' = FALSE /\ response' = TRUE
    /\ UNCHANGED <<phase, order, captured, sqlHeld, available, acknowledged>>

ReleaseImported ==
    /\ order = "cancelled" /\ phase \in {"staged", "open"} /\ captured
    /\ sqlHeld' = IF sqlHeld = "old" THEN "none" ELSE sqlHeld
    /\ available' = IF sqlHeld = "old" THEN available + 1 ELSE available
    /\ response' = TRUE
    /\ UNCHANGED <<phase, order, legacyHeld, captured, acknowledged>>

UnconfirmedInBatch ==
    /\ order = "cancelled" /\ ~acknowledged /\ response' = FALSE
    /\ UNCHANGED <<phase, order, legacyHeld, captured, sqlHeld, available, acknowledged>>

LoseResponse ==
    /\ response /\ response' = FALSE
    /\ UNCHANGED <<phase, order, legacyHeld, captured, sqlHeld, available, acknowledged>>

MarkRestored ==
    /\ response /\ acknowledged' = TRUE
    /\ UNCHANGED <<phase, order, legacyHeld, captured, sqlHeld, available, response>>

Reopen ==
    /\ phase = "staged" /\ phase' = "open"
    /\ UNCHANGED <<order, legacyHeld, captured, sqlHeld, available, acknowledged, response>>

Repurchase ==
    /\ phase = "open" /\ order = "cancelled" /\ available = 1
    /\ sqlHeld' = "new" /\ available' = 0
    /\ UNCHANGED <<phase, order, legacyHeld, captured, acknowledged, response>>

Next == Cancel \/ StartCutover \/ CommitLedger \/ RetryCutover \/ ReleaseLegacy \/ ReleaseImported
        \/ LoseResponse \/ MarkRestored \/ UnconfirmedInBatch \/ Reopen \/ Repurchase \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars
Conserved == phase \in {"staged", "open"} => available + (IF sqlHeld = "none" THEN 0 ELSE 1) = 1
ConfirmedRelease == acknowledged => (IF phase \in {"staged", "open"} THEN sqlHeld # "old" ELSE ~legacyHeld)
Recoverable == order = "cancelled" /\ ~acknowledged /\ phase # "checking" =>
    ENABLED (ReleaseLegacy \/ ReleaseImported) \/ ENABLED MarkRestored
NewPurchasePreserved == [][sqlHeld = "new" => sqlHeld' = "new"]_vars
====
