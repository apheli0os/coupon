---- MODULE SettlementSweep ----
EXTENDS Naturals, FiniteSets
CONSTANTS RowCount, RowsPerTick, Blocked
VARIABLES cursor, budget, handled
vars == <<cursor, budget, handled>>
Rows == 1..RowCount
ASSUME /\ RowCount > 0 /\ RowsPerTick > 0 /\ Blocked \subseteq Rows
Init == /\ cursor = 0 /\ budget = RowsPerTick /\ handled = {}
Inspect == /\ budget > 0 /\ cursor < RowCount
           /\ cursor' = cursor + 1 /\ budget' = budget - 1
           /\ handled' = IF cursor' \in Blocked THEN handled ELSE handled \cup {cursor'}
NextTick == /\ (cursor = RowCount \/ budget = 0)
            /\ cursor' = IF cursor = RowCount THEN 0 ELSE cursor
            /\ budget' = RowsPerTick /\ UNCHANGED handled
Next == Inspect \/ NextTick
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
TypeOK == /\ cursor \in 0..RowCount /\ budget \in 0..RowsPerTick /\ handled \subseteq Rows \ Blocked
EventuallyHandled == <>(handled = Rows \ Blocked)
====
