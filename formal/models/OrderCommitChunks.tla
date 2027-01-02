---- MODULE OrderCommitChunks ----
EXTENDS Naturals

VARIABLES chunks, verified, phase, durable, attempted, acknowledged, fault, replayed
vars == <<chunks, verified, phase, durable, attempted, acknowledged, fault, replayed>>

Init ==
    /\ chunks \in 2..8
    /\ verified = 0 /\ phase = "read" /\ durable = 0 /\ attempted = 0
    /\ acknowledged = 0 /\ fault = "none" /\ replayed = FALSE

Read ==
    /\ phase = "read" /\ verified < chunks
    /\ verified' = verified + 1
    /\ UNCHANGED <<chunks, phase, durable, attempted, acknowledged, fault, replayed>>

Reject ==
    /\ phase = "read" /\ verified < chunks
    /\ fault' \in {"epoch", "missing", "identity", "run"}
    /\ phase' = "split"
    /\ UNCHANGED <<chunks, verified, durable, attempted, acknowledged, replayed>>

Write ==
    /\ phase = "read" /\ verified = chunks
    /\ fault' \in {"none", "rollback", "lostReply"}
    /\ durable' = IF fault' = "rollback" THEN 0 ELSE chunks
    /\ phase' = IF fault' = "none" THEN "project" ELSE "retry"
    /\ UNCHANGED <<chunks, verified, attempted, acknowledged, replayed>>

Replay ==
    /\ phase = "retry"
    /\ phase' = "project"
    /\ durable' = chunks /\ replayed' = TRUE
    /\ UNCHANGED <<chunks, verified, attempted, acknowledged, fault>>

RejectReplay ==
    /\ phase = "retry" /\ durable = chunks
    /\ phase' = "split" /\ fault' \in {"quarantine", "price", "owner", "coordinate", "released", "partial"}
    /\ UNCHANGED <<chunks, verified, durable, attempted, acknowledged, replayed>>

AttemptProjection ==
    /\ phase = "project" /\ attempted < chunks
    /\ attempted' = attempted + 1
    /\ UNCHANGED <<chunks, verified, phase, durable, acknowledged, fault, replayed>>

Restart ==
    /\ phase = "project" /\ ~replayed
    /\ phase' = "retry" /\ attempted' = 0
    /\ UNCHANGED <<chunks, verified, durable, acknowledged, fault, replayed>>

Ack ==
    /\ phase = "project" /\ attempted = chunks
    /\ acknowledged' = chunks /\ phase' = "done"
    /\ UNCHANGED <<chunks, verified, durable, attempted, fault, replayed>>

DuplicateOrder ==
    /\ phase = "read" /\ verified = chunks
    /\ phase' = "rollback" /\ fault' = "orderConflict"
    /\ UNCHANGED <<chunks,verified,durable,attempted,acknowledged,replayed>>

LeanDuplicateFallback ==
    /\ phase = "read" /\ verified = chunks
    /\ phase' = "split" /\ fault' = "duplicate"
    /\ UNCHANGED <<chunks,verified,durable,attempted,acknowledged,replayed>>

ConcurrentDuplicateRollback ==
    /\ phase = "read" /\ verified = chunks
    /\ phase' = "reconcile" /\ fault' = "concurrentDuplicate" /\ durable' = chunks
    /\ UNCHANGED <<chunks,verified,attempted,acknowledged,replayed>>

ReconcileFreshSnapshot ==
    /\ phase = "reconcile" /\ durable = chunks
    /\ phase' = "project" /\ replayed' = TRUE
    /\ UNCHANGED <<chunks,verified,durable,attempted,acknowledged,fault>>

RollbackAuthority ==
    /\ phase = "rollback" /\ durable = 0
    /\ phase' = "isolate"
    /\ UNCHANGED <<chunks,verified,durable,attempted,acknowledged,fault,replayed>>

CommitQuarantine ==
    /\ phase = "isolate" /\ phase' = "quarantined"
    /\ UNCHANGED <<chunks,verified,durable,attempted,acknowledged,fault,replayed>>

Next == DuplicateOrder \/ LeanDuplicateFallback \/ ConcurrentDuplicateRollback \/ ReconcileFreshSnapshot \/ RollbackAuthority \/ CommitQuarantine \/ Read \/ Reject \/ Write \/ Replay \/ RejectReplay \/ AttemptProjection \/ Restart \/ Ack
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
AtomicCommit == durable \in {0, chunks} /\ (durable > 0 => verified = chunks)
ReadyToNotify == phase = "project" /\ attempted = 0
SignalNeedsCommit == ReadyToNotify => (durable = chunks /\ verified = chunks /\ acknowledged = 0)
NoRejectedNotification == [][(Reject \/ RejectReplay \/ DuplicateOrder \/ LeanDuplicateFallback \/ ConcurrentDuplicateRollback) => ~ReadyToNotify']_vars
SuffixCannotEscape == phase \in {"split", "retry", "reconcile"} => (attempted = 0 /\ acknowledged = 0)
NoEarlyAck == acknowledged <= attempted /\ attempted <= durable /\ acknowledged \in {0, chunks}
ReplayCannotDoubleWrite == [][durable = chunks => durable' = chunks]_vars
ProofMismatchCannotAdvance == [][RejectReplay => UNCHANGED <<attempted, acknowledged, durable>>]_vars
IsolatedNeverCreated == fault = "orderConflict" => durable = 0 /\ acknowledged = 0 /\ attempted = 0
LeanDuplicateNeverCommits == fault = "duplicate" => durable = 0 /\ acknowledged = 0 /\ attempted = 0
ConcurrentDuplicateNeverQuarantines == fault = "concurrentDuplicate" => (phase # "quarantined" /\ phase # "isolate")
EventuallyResolved == <>(phase \in {"split", "done", "quarantined"})
====
