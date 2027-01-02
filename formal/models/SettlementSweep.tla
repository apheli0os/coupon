---- MODULE SettlementSweep ----
EXTENDS Naturals, FiniteSets
CONSTANTS RowCount, RowsPerTick, Blocked
VARIABLES cursor, budget, handled, shardAFailed, shardAOutageUsed, infraSplit
vars == <<cursor, budget, handled, shardAFailed, shardAOutageUsed, infraSplit>>
Rows == 1..RowCount
ShardA == {r \in Rows : r % 2 = 1}
ShardB == {r \in Rows : r % 2 = 0}
ASSUME /\ RowCount > 0 /\ RowsPerTick > 0 /\ Blocked \subseteq Rows
PaidAttempt(keys, ledgerLocks, walletLocks, exactOrders, local, outcome) ==
    LET requested == IF local THEN keys ELSE {}
        ledger == requested \cap ledgerLocks \cap exactOrders
        wallets == IF Cardinality(ledger) = Cardinality(keys)
                   THEN requested \cap walletLocks \cap exactOrders ELSE {}
        full == Cardinality(wallets) = Cardinality(keys)
        committed == full /\ outcome \in {"ack", "lostCommitAck"}
    IN [settled |-> IF committed THEN ledger ELSE {},
        used |-> IF committed THEN wallets ELSE {},
        evicted |-> IF committed /\ outcome = "ack" THEN keys ELSE {},
        retry |-> local /\ ~full /\ outcome = "ack"]

GuardedAtomicity ==
    LET sample == {1, 2}
    IN \A keys \in (SUBSET sample) \ {{}}, ledgerLocks, walletLocks, exactOrders \in SUBSET sample,
          local \in BOOLEAN, outcome \in {"ack", "lostCommitAck", "rollbackError", "sqlError"} :
        LET result == PaidAttempt(keys, ledgerLocks, walletLocks, exactOrders, local, outcome)
            eligible == local /\ keys \subseteq (ledgerLocks \cap walletLocks \cap exactOrders)
        IN /\ result.settled = result.used
           /\ result.used \in {{}, keys}
           /\ (result.settled # {} => eligible)
           /\ (result.evicted = keys <=> eligible /\ outcome = "ack")
           /\ (result.retry <=> local /\ ~eligible /\ outcome = "ack")
           /\ (result.retry => result.used = {} /\ result.evicted = {})
           /\ (outcome # "ack" => ~result.retry /\ result.evicted = {})
ASSUME GuardedAtomicity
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
GuardedRedemption(shard) ==
           /\ \E batch \in SUBSET shard :
                /\ batch # {} /\ Cardinality(batch) <= RowsPerTick
                /\ LET locked == (shard \ Blocked) \ handled
                       result == PaidAttempt(batch, locked, locked, shard, TRUE, "ack")
                   IN /\ ~result.retry
                      /\ handled' = handled \cup result.settled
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
        \/ (~shardAFailed /\ GuardedRedemption(ShardA))
        \/ GuardedRedemption(ShardB)
        \/ ShardAInfraOutage \/ ShardARecover
        \/ NextTick
Spec == Init /\ [][Next]_vars /\ WF_vars(Inspect \/ NextTick \/ ShardARecover)
TypeOK == /\ cursor \in 0..RowCount /\ budget \in 0..RowsPerTick /\ handled \subseteq Rows \ Blocked
NoInfraSplit == ~infraSplit
ExactBatchOnly == [][
    (GuardedRedemption(ShardA) \/ GuardedRedemption(ShardB)) =>
        /\ handled \subseteq handled'
        /\ (handled' \ handled) \subseteq (Rows \ Blocked)
        /\ Cardinality(handled' \ handled) \in 1..RowsPerTick
]_vars
HealthyShardIndependent ==
  (shardAFailed /\ ((ShardB \ Blocked) \ handled # {})) => ENABLED BatchSettleShard(ShardB)
BatchFetchPreservesBoundedProgress ==
  handled \subseteq Rows \ Blocked /\ budget \in 0..RowsPerTick
DirectLockNeverBypassesBlocked ==
  (handled \cap Blocked) = {}
EventuallyHandled == <>(handled = Rows \ Blocked)
====
