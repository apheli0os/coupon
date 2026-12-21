---- MODULE ConsumerTakeover ----
EXTENDS Naturals
CONSTANTS HeartbeatMs, SessionMs
ASSUME HeartbeatMs > 0 /\ 3 * HeartbeatMs <= SessionMs
Deadline == (SessionMs + HeartbeatMs - 1) \div HeartbeatMs
VARIABLES lost, missed, generation, work, written, effects, committed, acknowledged
vars == <<lost, missed, generation, work, written, effects, committed, acknowledged>>
Init ==
    /\ lost = FALSE /\ missed = 0 /\ generation = 1
    /\ work = {} /\ written = {} /\ effects = 0
    /\ committed = FALSE /\ acknowledged = FALSE
Disconnect ==
    /\ ~lost /\ lost' = TRUE
    /\ UNCHANGED <<missed, generation, work, written, effects, committed, acknowledged>>
Tick ==
    /\ generation = 1 /\ missed < Deadline /\ missed' = missed + 1
    /\ UNCHANGED <<lost, generation, work, written, effects, committed, acknowledged>>
Heartbeat ==
    /\ ~lost /\ missed < Deadline /\ generation = 1 /\ missed' = 0
    /\ UNCHANGED <<lost, generation, work, written, effects, committed, acknowledged>>
Rebalance ==
    /\ generation = 1 /\ missed = Deadline /\ generation' = 2
    /\ UNCHANGED <<lost, missed, work, written, effects, committed, acknowledged>>
Fetch ==
    /\ ~committed /\ (generation = 2 \/ (~lost /\ missed < Deadline))
    /\ generation \notin work \cup written
    /\ work' = work \cup {generation}
    /\ UNCHANGED <<lost, missed, generation, written, effects, committed, acknowledged>>
Write(g) ==
    /\ g \in work /\ work' = work \ {g}
    /\ written' = written \cup {g}
    /\ effects' = IF written = {} THEN effects + 1 ELSE effects
    /\ UNCHANGED <<lost, missed, generation, committed, acknowledged>>
OffsetCommit ==
    /\ generation \in written /\ ~committed
    /\ (generation = 2 \/ (~lost /\ missed < Deadline))
    /\ committed' = TRUE
    /\ UNCHANGED <<lost, missed, generation, work, written, effects, acknowledged>>
Confirm ==
    /\ written # {} /\ ~acknowledged /\ acknowledged' = TRUE
    /\ UNCHANGED <<lost, missed, generation, work, written, effects, committed>>
Next == Disconnect \/ Tick \/ Heartbeat \/ Rebalance \/ Fetch
        \/ Write(1) \/ Write(2) \/ OffsetCommit \/ Confirm
        \/ (committed /\ acknowledged /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Rebalance)
        /\ WF_vars(Fetch) /\ WF_vars(Write(2)) /\ WF_vars(OffsetCommit) /\ WF_vars(Confirm)
NoPrematureTakeover == generation = 2 => missed = Deadline
IdempotentUnderReplay == effects = IF written = {} THEN 0 ELSE 1
NoPrematureAck == (committed \/ acknowledged) => effects = 1
StaleOffsetFenced == [][(~committed /\ committed') => generation \in written]_vars
StablePeerTakesOver == lost ~> (generation = 2 /\ committed /\ acknowledged)
====
