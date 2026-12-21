---- MODULE SettlementSweep ----
EXTENDS Naturals, FiniteSets
CONSTANTS RowCount, RowsPerTick, Blocked
VARIABLES cursor, budget, handled, shardAFailed, shardAOutageUsed, infraSplit
vars == <<cursor, budget, handled, shardAFailed, shardAOutageUsed, infraSplit>>
Rows == 1..RowCount
ShardA == {r \in Rows : r % 2 = 1}
ShardB == {r \in Rows : r % 2 = 0}
ASSUME /\ RowCount > 0 /\ RowsPerTick > 0 /\ Blocked \subseteq Rows
Init == /\ cursor = 0 /\ budget = RowsPerTick /\ handled = {}
        /\ shardAFailed = FALSE /\ shardAOutageUsed = FALSE /\ infraSplit = FALSE
Inspect == /\ budget > 0 /\ cursor < RowCount
           /\ cursor' = cursor + 1 /\ budget' = budget - 1
           /\ handled' = IF cursor' \in Blocked THEN handled ELSE handled \cup {cursor'}
           /\ UNCHANGED <<shardAFailed, shardAOutageUsed, infraSplit>>
BatchSettleShard(shard) ==
           /\ \E batch \in SUBSET ((shard \ Blocked) \ handled) :
                /\ batch # {} /\ Cardinality(batch) <= RowsPerTick
                /\ handled' = handled \cup batch
           /\ UNCHANGED <<cursor, budget, shardAFailed, shardAOutageUsed, infraSplit>>
ShardAInfraOutage ==
           /\ ~shardAFailed /\ ~shardAOutageUsed
           /\ shardAFailed' = TRUE /\ shardAOutageUsed' = TRUE
           /\ UNCHANGED <<cursor, budget, handled, infraSplit>>
ShardARecover ==
           /\ shardAFailed
           /\ shardAFailed' = FALSE
           /\ UNCHANGED <<cursor, budget, handled, shardAOutageUsed, infraSplit>>
NextTick == /\ (cursor = RowCount \/ budget = 0)
            /\ cursor' = IF cursor = RowCount THEN 0 ELSE cursor
            /\ budget' = RowsPerTick
            /\ UNCHANGED <<handled, shardAFailed, shardAOutageUsed, infraSplit>>
Next == Inspect
        \/ (~shardAFailed /\ BatchSettleShard(ShardA))
        \/ BatchSettleShard(ShardB)
        \/ ShardAInfraOutage \/ ShardARecover
        \/ NextTick
Spec == Init /\ [][Next]_vars /\ WF_vars(Inspect \/ NextTick \/ ShardARecover)
TypeOK == /\ cursor \in 0..RowCount /\ budget \in 0..RowsPerTick /\ handled \subseteq Rows \ Blocked
NoInfraSplit == ~infraSplit
HealthyShardIndependent ==
  (shardAFailed /\ ((ShardB \ Blocked) \ handled # {})) => ENABLED BatchSettleShard(ShardB)
EventuallyHandled == <>(handled = Rows \ Blocked)
====
