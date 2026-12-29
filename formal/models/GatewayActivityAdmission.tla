---- MODULE GatewayActivityAdmission ----
EXTENDS Naturals, FiniteSets
CONSTANTS Activities, WriteLimit, ActivityLimit, ReadLimit
ASSUME 1 <= ActivityLimit /\ ActivityLimit < WriteLimit
DefaultWrite == [initial |-> 96, maximum |-> 128]
DefaultActivity == [initial |-> 64, maximum |-> 96]
ASSUME /\ DefaultActivity.initial < DefaultWrite.initial
       /\ DefaultActivity.maximum < DefaultWrite.maximum
VARIABLES writes, permits, reads, activityLimits, backlog, active, routeLimit, shadow
resources == <<writes, permits, reads, activityLimits, backlog, active>>
vars == <<resources, routeLimit, shadow>>
RouteCeiling == IF shadow THEN WriteLimit ELSE routeLimit
ActivityCeiling(a) == IF shadow THEN ActivityLimit ELSE activityLimits[a]
RejectionCauses(a) ==
  {reason \in {"local","reserve","both"} :
    LET local == permits[a] >= ActivityCeiling(a)
        reserved == permits[a] + 1 >= RouteCeiling
    IN CASE reason = "both" -> local /\ reserved
         [] reason = "local" -> local /\ ~reserved
         [] OTHER -> ~local /\ reserved}
WriteSlots == Activities \X (1..ActivityLimit)
TotalWrites == Cardinality({slot \in WriteSlots : slot[2] <= writes[slot[1]]})

Init ==
  /\ writes = [a \in Activities |-> 0] /\ permits = writes /\ reads = 0
  /\ activityLimits = [a \in Activities |-> ActivityLimit] /\ backlog = FALSE
  /\ active = {}
  /\ routeLimit = WriteLimit
  /\ shadow \in BOOLEAN

AcquireActivity(a) ==
  /\ ~backlog /\ permits[a] < ActivityCeiling(a)
  /\ permits[a] + 1 < RouteCeiling
  /\ permits' = [permits EXCEPT ![a] = @ + 1]
  /\ active' = active \cup {a}
  /\ UNCHANGED <<writes, reads, activityLimits, backlog>>

EnterRoute(a) ==
  /\ writes[a] < permits[a] /\ TotalWrites < RouteCeiling
  /\ writes' = [writes EXCEPT ![a] = @ + 1]
  /\ UNCHANGED <<permits, reads, activityLimits, backlog, active>>

LeaveRoute(a) ==
  /\ writes[a] > 0 /\ writes' = [writes EXCEPT ![a] = @ - 1]
  /\ UNCHANGED <<permits, reads, activityLimits, backlog, active>>

ReleaseActivity(a, failed) ==
  /\ permits[a] > writes[a] /\ permits' = [permits EXCEPT ![a] = @ - 1]
  /\ activityLimits' = IF failed /\ activityLimits[a] > 1 THEN [activityLimits EXCEPT ![a] = @ - 1] ELSE activityLimits
  /\ UNCHANGED <<writes, reads, backlog, active>>

Retire(a) ==
  /\ a \in active /\ permits[a] = 0
  /\ active' = active \ {a}
  /\ UNCHANGED <<writes, permits, reads, activityLimits, backlog>>

EvictIdle(a) ==
  /\ a \notin active /\ activityLimits[a] < ActivityLimit
  /\ activityLimits' = [activityLimits EXCEPT ![a] = ActivityLimit]
  /\ UNCHANGED <<writes, permits, reads, backlog, active>>

Read ==
  /\ reads < ReadLimit /\ reads' = reads + 1
  /\ UNCHANGED <<writes, permits, activityLimits, backlog, active>>

ReadFinished ==
  /\ reads > 0 /\ reads' = reads - 1
  /\ UNCHANGED <<writes, permits, activityLimits, backlog, active>>

SetBacklog ==
  /\ backlog' = ~backlog
  /\ UNCHANGED <<writes, permits, reads, activityLimits, active>>

Traffic ==
  \/ \E a \in Activities : AcquireActivity(a) \/ EnterRoute(a) \/ LeaveRoute(a)
  \/ \E a \in Activities : ReleaseActivity(a, TRUE) \/ ReleaseActivity(a, FALSE)
  \/ \E a \in Activities : Retire(a) \/ EvictIdle(a)
  \/ Read \/ ReadFinished \/ SetBacklog

Retune ==
  /\ routeLimit' \in 2..WriteLimit
  /\ UNCHANGED resources

Next == ((Traffic /\ UNCHANGED routeLimit) \/ Retune) /\ UNCHANGED shadow

TypeOK ==
  /\ routeLimit \in 2..WriteLimit /\ shadow \in BOOLEAN
  /\ writes \in [Activities -> 0..ActivityLimit] /\ reads \in 0..ReadLimit
  /\ permits \in [Activities -> 0..ActivityLimit]
  /\ \A a \in Activities : writes[a] <= permits[a]
  /\ activityLimits \in [Activities -> 1..ActivityLimit] /\ backlog \in BOOLEAN
  /\ active \subseteq Activities
  /\ TotalWrites <= WriteLimit
ActivePermits == \A a \in Activities : permits[a] > 0 => a \in active
ReadIsolation == reads < ReadLimit => ENABLED Read
ExactRejectionAttribution ==
  \A a \in Activities :
    ~backlog => Cardinality(RejectionCauses(a)) = (IF ENABLED AcquireActivity(a) THEN 0 ELSE 1)
ActivityIsolation ==
  \A a, b \in Activities :
    (a # b /\ ~backlog /\ permits[a] >= activityLimits[a] /\ permits[b] = 0 /\ TotalWrites = writes[a])
      => (TotalWrites < WriteLimit /\ ENABLED AcquireActivity(b))
RouteAdjustmentPreservesWork == [][routeLimit' # routeLimit => UNCHANGED resources]_vars
NoAdmissionWhenDraining == [][TotalWrites >= RouteCeiling => TotalWrites' <= TotalWrites]_vars
ReserveForOtherActivities ==
  [][\A a \in Activities : permits'[a] > permits[a] => permits'[a] < RouteCeiling]_vars
ShadowKeepsHardBounds ==
  [][\A a \in Activities : (shadow /\ permits'[a] > permits[a]) =>
        ~backlog /\ permits'[a] <= ActivityLimit /\ permits'[a] < WriteLimit]_vars
ShadowAllowsObservation ==
  \A a \in Activities : (shadow /\ ~backlog /\ permits[a] < ActivityLimit) => ENABLED AcquireActivity(a)
====
