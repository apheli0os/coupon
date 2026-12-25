---- MODULE RefundWalletVisibility ----
EXTENDS Naturals

VARIABLES lateScenario, redisUp, wallet, index, delayed, lateApplied, lost, redisAck, sourceCommit
VARIABLES readPhase, dbAttempts, bypassIndex
walletVars == <<lateScenario, redisUp, wallet, index, delayed, lateApplied, lost, redisAck, sourceCommit>>
vars == <<walletVars, readPhase, dbAttempts, bypassIndex>>

Init ==
    /\ lateScenario \in BOOLEAN /\ redisUp \in BOOLEAN
    /\ wallet = "available" /\ index = "absent" /\ delayed = FALSE /\ lateApplied = FALSE
    /\ lost = FALSE /\ redisAck = FALSE /\ sourceCommit = FALSE
    /\ readPhase = "idle" /\ dbAttempts = 0 /\ bypassIndex = FALSE

BindOriginal ==
    /\ wallet = "available"
    /\ wallet' = "occupied" /\ delayed' = TRUE
    /\ UNCHANGED <<lateScenario, redisUp, index, lateApplied, lost, redisAck, sourceCommit>>

CommitRefund ==
    /\ wallet = "occupied"
    /\ wallet' = "returned"
    /\ UNCHANGED <<lateScenario, redisUp, index, delayed, lateApplied, lost, redisAck, sourceCommit>>

LoseAfterDb ==
    /\ wallet = "returned" /\ ~sourceCommit /\ ~lost
    /\ lost' = TRUE /\ redisAck' = FALSE
    /\ UNCHANGED <<lateScenario, redisUp, wallet, index, delayed, lateApplied, sourceCommit>>

AcknowledgeRefundIndex ==
    /\ wallet \in {"returned", "reused"} /\ redisUp /\ ~redisAck
    /\ index' = "absent" /\ redisAck' = TRUE
    /\ UNCHANGED <<lateScenario, redisUp, wallet, delayed, lateApplied, lost, sourceCommit>>

CommitSource ==
    /\ redisAck /\ ~sourceCommit
    /\ sourceCommit' = TRUE
    /\ UNCHANGED <<lateScenario, redisUp, wallet, index, delayed, lateApplied, lost, redisAck>>

Refresh ==
    /\ redisUp /\ index = "absent"
    /\ index' = IF wallet \in {"available", "returned"} THEN "visible" ELSE "hidden"
    /\ UNCHANGED <<lateScenario, redisUp, wallet, delayed, lateApplied, lost, redisAck, sourceCommit>>

ApplyDelayedInvalidation ==
    /\ delayed /\ redisUp
    /\ ~lateScenario \/ (wallet = "returned" /\ sourceCommit /\ index = "visible")
    /\ index' = "absent" /\ delayed' = FALSE /\ lateApplied' = TRUE
    /\ UNCHANGED <<lateScenario, redisUp, wallet, lost, redisAck, sourceCommit>>

Reuse ==
    /\ wallet = "returned" /\ sourceCommit
    /\ ~lateScenario \/ lateApplied
    /\ wallet' = "reused"
    /\ UNCHANGED <<lateScenario, redisUp, index, delayed, lateApplied, lost, redisAck, sourceCommit>>

RecoverRedis ==
    /\ ~redisUp /\ redisUp' = TRUE
    /\ UNCHANGED <<lateScenario, wallet, index, delayed, lateApplied, lost, redisAck, sourceCommit>>

StartRead ==
    /\ readPhase \in {"idle", "done", "sqlError", "rejected"} /\ dbAttempts' = 0
    /\ bypassIndex' \in BOOLEAN
    /\ readPhase' \in IF redisUp /\ index # "absent" /\ ~bypassIndex' THEN {"byIndex", "byUser"} ELSE {"byUser"}
    /\ UNCHANGED walletVars
StartFocusedQuote(validSelection) ==
    /\ readPhase \in {"idle", "done", "sqlError", "rejected"}
    /\ bypassIndex' = TRUE /\ dbAttempts' = 0
    /\ readPhase' = IF validSelection THEN "byId" ELSE "rejected"
    /\ UNCHANGED walletVars
FocusedRow(owner, id) ==
    IF wallet \in {"available", "returned"} /\ owner = "buyer" /\ id = "selected"
       THEN {<<"buyer", "selected">>} ELSE {}
ReadWallet ==
    /\ readPhase \in {"byIndex", "byUser", "byId"}
    /\ dbAttempts' = dbAttempts + 1 /\ readPhase' \in {"done", "sqlError"}
    /\ UNCHANGED <<walletVars, bypassIndex>>
WalletStep == BindOriginal \/ CommitRefund \/ LoseAfterDb \/ AcknowledgeRefundIndex \/ CommitSource
              \/ Refresh \/ ApplyDelayedInvalidation \/ Reuse \/ RecoverRedis
Next == (WalletStep /\ UNCHANGED <<readPhase, dbAttempts, bypassIndex>>) \/ StartRead \/ (\E valid \in BOOLEAN : StartFocusedQuote(valid)) \/ ReadWallet
FocusedQuoteIdentity ==
    readPhase = "byId" =>
        /\ bypassIndex /\ dbAttempts = 0
        /\ FocusedRow("other", "selected") = {}
        /\ FocusedRow("buyer", "different") = {}
        /\ (FocusedRow("buyer", "selected") # {} <=> wallet \in {"available", "returned"})
RejectedFocusCannotLoadWallet == readPhase = "rejected" => bypassIndex /\ dbAttempts = 0 /\ ~ENABLED ReadWallet
SingleSqlAttempt == dbAttempts <= 1 /\ (readPhase = "sqlError" => ~ENABLED ReadWallet)
DirectReadUsesDatabase == bypassIndex => readPhase # "byIndex" /\ (readPhase = "done" => dbAttempts = 1)

Spec == Init /\ [][Next]_vars /\ WF_walletVars(BindOriginal) /\ WF_walletVars(CommitRefund)
        /\ WF_walletVars(RecoverRedis) /\ WF_walletVars(AcknowledgeRefundIndex) /\ WF_walletVars(CommitSource)
        /\ WF_walletVars(Refresh) /\ WF_walletVars(ApplyDelayedInvalidation) /\ WF_walletVars(Reuse)

CommitRequiresCache == sourceCommit => redisAck /\ wallet \in {"returned", "reused"}
VisibleAfterCommit == (sourceCommit /\ wallet = "returned") => index # "hidden"
RecoveryCompletes == <>sourceCommit
DelayedActionCompletes == lateScenario => <>(lateApplied /\ wallet = "reused")
ReuseStaysOccupied == [](wallet = "reused" => [](wallet = "reused"))
====
