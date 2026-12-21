---- MODULE PaymentRecoveryScan ----
EXTENDS Naturals

Rows == 1..3
VARIABLES cursor, sent, saved, retried, attempted, healthy
vars == <<cursor, sent, saved, retried, attempted, healthy>>

Init == /\ cursor = 1 /\ sent = {} /\ saved = {} /\ retried = {}
        /\ attempted = {} /\ healthy = FALSE

Step(outcome) ==
    /\ cursor \in Rows
    /\ healthy => outcome = "ack"
    /\ cursor \in saved => outcome = "ack"
    /\ attempted' = attempted \cup {cursor}
    /\ sent' = IF outcome \in {"ack", "ackWriteUnknown"} THEN sent \cup {cursor} ELSE sent
    /\ saved' = IF outcome = "ack" THEN saved \cup {cursor} ELSE saved
    /\ retried' = IF outcome = "backoff" THEN retried \cup {cursor} ELSE retried
    /\ cursor' = cursor + 1
    /\ UNCHANGED healthy

Scan == \/ \E result \in {"ack", "ackWriteUnknown", "backoff", "backoffWriteFailed"} : Step(result)
        \/ /\ cursor = 4 /\ cursor' = 1
           /\ UNCHANGED <<sent, saved, retried, attempted, healthy>>
Recover == /\ ~healthy /\ healthy' = TRUE
           /\ UNCHANGED <<cursor, sent, saved, retried, attempted>>
Spec == Init /\ [][Scan \/ Recover]_vars /\ WF_vars(Scan) /\ WF_vars(Recover)
NoLostWork == saved \subseteq sent /\ sent \subseteq attempted /\ retried \subseteq attempted
NoSkippedRow == cursor = 4 => attempted = Rows
NoBlockedTail == <>(attempted = Rows)
Converges == <>(saved = Rows)
====
