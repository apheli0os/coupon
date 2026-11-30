---- MODULE ActivityExpiryScan ----
EXTENDS Naturals
VARIABLES dueAfter, legacyAfter, reclaimed, activeEnded, legacyEnded, legacyWrites
vars == <<dueAfter, legacyAfter, reclaimed, activeEnded, legacyEnded, legacyWrites>>

Init ==
  /\ dueAfter = 0 /\ legacyAfter = 0 /\ reclaimed = 0
  /\ activeEnded = FALSE /\ legacyEnded = FALSE /\ legacyWrites = {}

NextId(ids, after) ==
  LET pending == {i \in ids : i > after}
  IN IF pending = {} THEN 0 ELSE CHOOSE i \in pending : \A j \in pending : i <= j

DueScan ==
  LET candidates == {1} \cup (IF reclaimed = 0 THEN {2} ELSE {}) \cup (IF activeEnded THEN {} ELSE {3})
      id == NextId(candidates, dueAfter)
  IN /\ dueAfter' = id
     /\ reclaimed' = IF id = 2 THEN reclaimed + 1 ELSE reclaimed
     /\ activeEnded' = (activeEnded \/ id = 3)
     /\ UNCHANGED <<legacyAfter, legacyEnded, legacyWrites>>

LegacyScan ==
  LET id == NextId(IF legacyEnded THEN {4, 5} ELSE {4, 5, 6}, legacyAfter)
  IN /\ legacyAfter' = id
     /\ legacyEnded' = (legacyEnded \/ id = 6)
     /\ legacyWrites' = IF id = 6 THEN legacyWrites \cup {6} ELSE legacyWrites
     /\ UNCHANGED <<dueAfter, reclaimed, activeEnded>>

Next == DueScan \/ LegacyScan
Spec == Init /\ [][Next]_vars /\ WF_vars(DueScan) /\ WF_vars(LegacyScan)
NativeQuotaReturnedOnce == reclaimed \in 0..1
UnmarkedLegacyDraftsNeverLocked == legacyWrites \subseteq {6}
EligibleRowsFinish == <>(activeEnded /\ reclaimed = 1 /\ legacyEnded)
====
