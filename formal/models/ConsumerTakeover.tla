---- MODULE ConsumerTakeover ----
EXTENDS Naturals
CONSTANTS HeartbeatMs, SessionMs
ASSUME HeartbeatMs > 0 /\ 3 * HeartbeatMs <= SessionMs
Deadline == (SessionMs + HeartbeatMs - 1) \div HeartbeatMs
VARIABLE prepared
VARIABLES lost, missed, generation, work, written, effects, committed, acknowledged
vars == <<prepared, lost, missed, generation, work, written, effects, committed, acknowledged>>
Init ==
    /\ prepared = {}
    /\ lost = FALSE /\ missed = 0 /\ generation = 1
    /\ work = {} /\ written = {} /\ effects = 0
    /\ committed = FALSE /\ acknowledged = FALSE
Disconnect ==
    /\ ~lost /\ lost' = TRUE
    /\ UNCHANGED <<prepared, missed, generation, work, written, effects, committed, acknowledged>>
Tick ==
    /\ generation = 1 /\ missed < Deadline /\ missed' = missed + 1
    /\ UNCHANGED <<prepared, lost, generation, work, written, effects, committed, acknowledged>>
Heartbeat ==
    /\ ~lost /\ missed < Deadline /\ generation = 1 /\ missed' = 0
    /\ UNCHANGED <<prepared, lost, generation, work, written, effects, committed, acknowledged>>
Rebalance ==
    /\ generation = 1 /\ missed = Deadline /\ generation' = 2
    /\ prepared' = {}
    /\ UNCHANGED <<lost, missed, work, written, effects, committed, acknowledged>>
Fetch ==
    /\ ~committed /\ (generation = 2 \/ (~lost /\ missed < Deadline))
    /\ generation \notin work \cup written
    /\ work' = work \cup {generation}
    /\ prepared' \in {prepared, prepared \cup {generation}}
    /\ UNCHANGED <<lost, missed, generation, written, effects, committed, acknowledged>>
Prepare(g) ==
    /\ g \in work /\ g \notin prepared
    /\ prepared' = prepared \cup {g}
    /\ UNCHANGED <<lost, missed, generation, work, written, effects, committed, acknowledged>>
Write(g) ==
    /\ g \in prepared /\ g \in work /\ work' = work \ {g}
    /\ written' = written \cup {g}
    /\ effects' = IF written = {} THEN effects + 1 ELSE effects
    /\ UNCHANGED <<prepared, lost, missed, generation, committed, acknowledged>>
OffsetCommit ==
    /\ generation \in written /\ ~committed
    /\ (generation = 2 \/ (~lost /\ missed < Deadline))
    /\ committed' = TRUE
    /\ UNCHANGED <<prepared, lost, missed, generation, work, written, effects, acknowledged>>
Confirm ==
    /\ written # {} /\ ~acknowledged /\ acknowledged' = TRUE
    /\ UNCHANGED <<prepared, lost, missed, generation, work, written, effects, committed>>
Next == Disconnect \/ Tick \/ Heartbeat \/ Rebalance \/ Fetch
        \/ Prepare(1) \/ Prepare(2)
        \/ Write(1) \/ Write(2) \/ OffsetCommit \/ Confirm
        \/ (committed /\ acknowledged /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Prepare(1)) /\ WF_vars(Prepare(2)) /\ WF_vars(Tick) /\ WF_vars(Rebalance)
        /\ WF_vars(Fetch) /\ WF_vars(Write(2)) /\ WF_vars(OffsetCommit) /\ WF_vars(Confirm)
NoPrematureTakeover == generation = 2 => missed = Deadline
IdempotentUnderReplay == effects = IF written = {} THEN 0 ELSE 1
NoPrematureAck == (committed \/ acknowledged) => effects = 1
PreparingNeverAcknowledges == [][(Fetch \/ Prepare(1) \/ Prepare(2)) =>
    UNCHANGED <<written, effects, committed, acknowledged>>]_vars
StaleOffsetFenced == [][(~committed /\ committed') => generation \in written]_vars
StablePeerTakesOver == lost ~> (generation = 2 /\ committed /\ acknowledged)
====
