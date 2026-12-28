---- MODULE ServiceAdmissionPolicy ----
EXTENDS Naturals

CONSTANT Slots
ASSUME Slots >= 1
Wide(size) == IF size > 64 THEN size ELSE 0
BatchCoverage ==
  \A cap \in {64, 128} : \A first, second \in 1..cap :
    LET large == Wide(first) + Wide(second)
        count == (IF Wide(first) > 0 THEN 1 ELSE 0) + (IF Wide(second) > 0 THEN 1 ELSE 0)
    IN /\ large >= count * 65 /\ large <= count * cap
       /\ first + second - large <= (2 - count) * 64
       /\ (cap = 64 => count = 0)
ASSUME BatchCoverage
Services == {"seckill", "couponClaim"}
Modes == {"default", "capacity", "explicitQps", "both", "nacosTemplate"}
Concurrent(m) == m # "explicitQps"
Ceiling(m) == IF m = "capacity" THEN 2 * Slots ELSE Slots
AllowedForRun(m, expanded) ==
  Concurrent(m) /\ Ceiling(m) = (IF expanded THEN 2 * Slots ELSE Slots)

VARIABLES mode, capacity, started, active, inWindow, rejection, waiting
admissions == <<mode, capacity, started, active, inWindow, rejection>>

vars == <<admissions, waiting>>

Init ==
  /\ waiting = 0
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
  /\ active[s] > (IF s = "couponClaim" THEN waiting ELSE 0)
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

Linger ==
  /\ waiting < active["couponClaim"]
  /\ waiting' = waiting + 1
  /\ UNCHANGED admissions

Wake ==
  /\ waiting > 0
  /\ waiting' = waiting - 1
  /\ UNCHANGED admissions

Next ==
  \/ /\ (Traffic /\ UNCHANGED rejection) \/ RejectBeforeAdmission \/ RejectAfterAdmission
     /\ UNCHANGED waiting
  \/ Linger
  \/ Wake

WakeKeepsPermit ==
  [][waiting' < waiting => UNCHANGED <<active, rejection, inWindow>>]_vars

WaitingUsesPermit == waiting \in 0..active["couponClaim"]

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
