---- MODULE PaymentRecoveryScan ----
EXTENDS Naturals, FiniteSets

Rows == 1..5
PageLimit == 4
VARIABLES cursor, sent, saved, retried, attempted, healthy, remaining, visited, dispatched
scan == <<remaining, visited, dispatched>>
vars == <<cursor, sent, saved, retried, attempted, healthy, scan>>

Init == /\ cursor = 1 /\ sent = {} /\ saved = {} /\ retried = {}
        /\ attempted = {} /\ healthy = FALSE
        /\ remaining = PageLimit /\ visited = {} /\ dispatched = 0

Step(outcome) ==
    /\ cursor \in Rows
    /\ remaining > 0 /\ cursor \notin visited
    /\ visited' = visited \cup {cursor}
    /\ dispatched' = dispatched + 1
    /\ remaining' = IF outcome = "ack" THEN remaining - 1 ELSE 0
    /\ healthy => outcome = "ack"
    /\ cursor \in saved => outcome = "ack"
    /\ attempted' = attempted \cup {cursor}
    /\ sent' = IF outcome \in {"ack", "ackWriteUnknown"} THEN sent \cup {cursor} ELSE sent
    /\ saved' = IF outcome = "ack" THEN saved \cup {cursor} ELSE saved
    /\ retried' = IF outcome = "backoff" THEN retried \cup {cursor} ELSE retried
    /\ cursor' = cursor + 1
    /\ UNCHANGED healthy

Scan == \/ \E result \in {"ack", "ackWriteUnknown", "backoff", "backoffWriteFailed"} : Step(result)
        \/ /\ cursor = 6 \/ remaining = 0 \/ cursor \in visited
           /\ cursor' = IF cursor = 6 THEN 1 ELSE cursor
           /\ remaining' = PageLimit /\ visited' = {} /\ dispatched' = 0
           /\ UNCHANGED <<sent, saved, retried, attempted, healthy>>
        \/ /\ ~healthy /\ remaining > 0 /\ visited # {} /\ cursor \in Rows
           /\ cursor' \in visited
           /\ remaining' = 0
           /\ UNCHANGED <<sent, saved, retried, attempted, healthy, visited, dispatched>>
Recover == /\ ~healthy /\ healthy' = TRUE
           /\ UNCHANGED <<cursor, sent, saved, retried, attempted, scan>>
Spec == Init /\ [][Scan \/ Recover]_vars /\ WF_vars(Scan) /\ WF_vars(Recover)
BoundedRecovery == remaining \in 0..PageLimit /\ dispatched + remaining <= PageLimit
NoDuplicateInTick == /\ dispatched = Cardinality(visited)
                     /\ visited \subseteq attempted
                     /\ visited \subseteq Rows
NoLostWork == saved \subseteq sent /\ sent \subseteq attempted /\ retried \subseteq attempted
NoSkippedRow == cursor = 6 => attempted = Rows
NoBlockedTail == <>(attempted = Rows)
Converges == <>(saved = Rows)
====
