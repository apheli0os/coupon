---- MODULE ServiceAdmissionPolicy ----
EXTENDS Naturals

CONSTANT Slots
ASSUME Slots >= 1
Services == {"seckill", "couponClaim"}
Modes == {"default", "capacity", "explicitQps", "both", "nacosTemplate"}
Concurrent(m) == m # "explicitQps"
Ceiling(m) == IF m = "capacity" THEN 2 * Slots ELSE Slots
AllowedForRun(m, expanded) ==
  Concurrent(m) /\ Ceiling(m) = (IF expanded THEN 2 * Slots ELSE Slots)

VARIABLES mode, capacity, started, active, inWindow, rejection
vars == <<mode, capacity, started, active, inWindow, rejection>>

Init ==
  /\ mode \in [Services -> Modes]
  /\ capacity \in BOOLEAN
  /\ started = FALSE
  /\ active = [s \in Services |-> 0]
  /\ inWindow = [s \in Services |-> 0]
  /\ rejection = "none"

BeginMeasurement ==
  /\ ~started
  /\ \A s \in Services : AllowedForRun(mode[s], capacity)
  /\ started' = TRUE
  /\ UNCHANGED <<mode, capacity, active, inWindow>>

Available(s) == IF Concurrent(mode[s]) THEN active[s] < Ceiling(mode[s]) ELSE inWindow[s] < Slots

Accept(s) ==
  /\ Available(s)
  /\ active' = [active EXCEPT ![s] = @ + 1]
  /\ inWindow' = [inWindow EXCEPT ![s] = IF @ < Slots THEN @ + 1 ELSE @]
  /\ UNCHANGED <<mode, capacity, started>>

Release(s) ==
  /\ active[s] > 0
  /\ active' = [active EXCEPT ![s] = @ - 1]
  /\ UNCHANGED <<mode, capacity, started, inWindow>>

AdvanceWindow ==
  /\ inWindow' = [s \in Services |-> 0]
  /\ UNCHANGED <<mode, capacity, started, active>>

Traffic ==
  \/ BeginMeasurement
  \/ AdvanceWindow
  \/ \E s \in Services : (active[s] < 2 * Slots /\ Accept(s)) \/ Release(s)

RejectBeforeAdmission ==
  /\ ~Available("couponClaim")
  /\ rejection' = "sentinel"
  /\ UNCHANGED <<mode, capacity, started, active, inWindow>>

RejectAfterAdmission ==
  /\ Release("couponClaim")
  /\ rejection' \in {"queueFull", "timeout"}

Next == (Traffic /\ UNCHANGED rejection) \/ RejectBeforeAdmission \/ RejectAfterAdmission

RejectionPreservesPermits ==
  [][(rejection' # rejection) => UNCHANGED <<active["seckill"], inWindow>>]_vars
RejectionMatchesSource ==
  [][(rejection' # rejection) =>
       IF rejection' = "sentinel" THEN ~Available("couponClaim") /\ active' = active
       ELSE active["couponClaim"] = active'["couponClaim"] + 1]_vars

OnlyVerifiedMeasurement == started => \A s \in Services : AllowedForRun(mode[s], capacity)
BoundedConcurrency ==
  \A s \in Services : Concurrent(mode[s]) => active[s] \in 0..Ceiling(mode[s])
NoRateCeilingForConcurrency ==
  \A s \in Services : Concurrent(mode[s]) /\ active[s] < Ceiling(mode[s]) => ENABLED Accept(s)
ExplicitQpsRespected ==
  \A s \in Services : ~Concurrent(mode[s]) /\ inWindow[s] >= Slots => ~ENABLED Accept(s)
====
