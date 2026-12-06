---- MODULE GatewayActivityAdmission ----
EXTENDS Naturals, FiniteSets
CONSTANTS Activities, WriteLimit, ActivityLimit, ReadLimit
VARIABLES writes, reads, activityLimits, backlog
vars == <<writes, reads, activityLimits, backlog>>
WriteSlots == Activities \X (1..ActivityLimit)
TotalWrites == Cardinality({slot \in WriteSlots : slot[2] <= writes[slot[1]]})

Init ==
  /\ writes = [a \in Activities |-> 0] /\ reads = 0
  /\ activityLimits = [a \in Activities |-> ActivityLimit] /\ backlog = FALSE

Buy(a) ==
  /\ ~backlog /\ TotalWrites < WriteLimit /\ writes[a] < activityLimits[a]
  /\ writes' = [writes EXCEPT ![a] = @ + 1]
  /\ UNCHANGED <<reads, activityLimits, backlog>>

BuyFinished(a, failed) ==
  /\ writes[a] > 0 /\ writes' = [writes EXCEPT ![a] = @ - 1]
  /\ activityLimits' = IF failed /\ activityLimits[a] > 1 THEN [activityLimits EXCEPT ![a] = @ - 1] ELSE activityLimits
  /\ UNCHANGED <<reads, backlog>>

Read ==
  /\ reads < ReadLimit /\ reads' = reads + 1
  /\ UNCHANGED <<writes, activityLimits, backlog>>

ReadFinished ==
  /\ reads > 0 /\ reads' = reads - 1
  /\ UNCHANGED <<writes, activityLimits, backlog>>

SetBacklog ==
  /\ backlog' = ~backlog
  /\ UNCHANGED <<writes, reads, activityLimits>>

Next ==
  \/ \E a \in Activities : Buy(a) \/ BuyFinished(a, TRUE) \/ BuyFinished(a, FALSE)
  \/ Read \/ ReadFinished \/ SetBacklog

TypeOK ==
  /\ writes \in [Activities -> 0..ActivityLimit] /\ reads \in 0..ReadLimit
  /\ activityLimits \in [Activities -> 1..ActivityLimit] /\ backlog \in BOOLEAN
  /\ TotalWrites <= WriteLimit
ReadIsolation == reads < ReadLimit => ENABLED Read
ActivityIsolation ==
  \A a, b \in Activities :
    (a # b /\ ~backlog /\ writes[a] = activityLimits[a] /\ writes[b] = 0) => ENABLED Buy(b)
====
