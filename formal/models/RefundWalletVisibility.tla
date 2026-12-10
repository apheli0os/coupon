---- MODULE RefundWalletVisibility ----
EXTENDS Naturals

VARIABLES lateScenario, redisUp, wallet, index, delayed, lateApplied, lost, redisAck, sourceCommit
vars == <<lateScenario, redisUp, wallet, index, delayed, lateApplied, lost, redisAck, sourceCommit>>

Init ==
    /\ lateScenario \in BOOLEAN /\ redisUp \in BOOLEAN
    /\ wallet = "available" /\ index = "absent" /\ delayed = FALSE /\ lateApplied = FALSE
    /\ lost = FALSE /\ redisAck = FALSE /\ sourceCommit = FALSE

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

Next == BindOriginal \/ CommitRefund \/ LoseAfterDb \/ AcknowledgeRefundIndex \/ CommitSource
        \/ Refresh \/ ApplyDelayedInvalidation \/ Reuse \/ RecoverRedis

Spec == Init /\ [][Next]_vars /\ WF_vars(BindOriginal) /\ WF_vars(CommitRefund)
        /\ WF_vars(RecoverRedis) /\ WF_vars(AcknowledgeRefundIndex) /\ WF_vars(CommitSource)
        /\ WF_vars(Refresh) /\ WF_vars(ApplyDelayedInvalidation) /\ WF_vars(Reuse)

CommitRequiresCache == sourceCommit => redisAck /\ wallet \in {"returned", "reused"}
VisibleAfterCommit == (sourceCommit /\ wallet = "returned") => index # "hidden"
RecoveryCompletes == <>sourceCommit
DelayedActionCompletes == lateScenario => <>(lateApplied /\ wallet = "reused")
ReuseStaysOccupied == [](wallet = "reused" => [](wallet = "reused"))
====
