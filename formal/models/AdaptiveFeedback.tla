---- MODULE AdaptiveFeedback ----
EXTENDS Naturals

VARIABLES limit, base, previous, raisedAt, cooldown, slow, cutAt, decision, phase
control == <<limit, base, previous, raisedAt, cooldown, slow, cutAt, decision>>
vars == <<control, phase>>
Initial == 10
Floor == 4
Ceiling == 15
Target == 100
Threshold == IF base * 3 > Target * 2 THEN (base * 3) \div 2 ELSE Target
Better(rate, prior) == prior > 0 /\ rate * 100 >= prior * 103
Init ==
  /\ phase = "start"
  /\ limit = Initial /\ base = 0 /\ previous = 0 /\ raisedAt = 0
  /\ cooldown = 0 /\ slow = FALSE /\ cutAt = 0 /\ decision = "init"

Learn(ms) ==
  /\ base' = IF base = 0 THEN ms ELSE (7 * base + ms) \div 8
  /\ decision' = "learn" /\ slow' = FALSE /\ cutAt' = 0
  /\ previous' = 0 /\ raisedAt' = 0 /\ cooldown' = 0
  /\ UNCHANGED limit

Sample(rate, ms, hotOnly) ==
  LET plateau == raisedAt > 0 /\ ~Better(rate, raisedAt)
      wait == IF plateau THEN 2 ELSE cooldown
      severe == ms > Target * 2
      sameDelay == cutAt > 0 /\ ms * 100 >= cutAt * 95 /\ ms * 100 < cutAt * 120
      mild == ms > Threshold /\ ~severe /\ ~Better(rate, previous) /\ ~sameDelay
      reduce == ~hotOnly /\ (severe \/ (mild /\ slow))
      grow == ms <= 70 /\ wait = 0 /\ limit < Ceiling
      smaller == IF severe THEN (limit * 4) \div 5 ELSE (limit * 9) \div 10
      larger == limit + ((limit + 9) \div 10)
  IN /\ previous' = rate
     /\ slow' = ~hotOnly /\ mild /\ ~slow
     /\ limit' = IF reduce THEN (IF smaller < Floor THEN Floor ELSE smaller)
                 ELSE IF grow THEN (IF larger > Ceiling THEN Ceiling ELSE larger)
                 ELSE limit
     /\ decision' = CASE reduce -> "cut" [] grow -> "raise"
                      [] OTHER -> IF hotOnly THEN "isolate" ELSE "hold"
     /\ raisedAt' = IF grow THEN rate ELSE 0
     /\ cooldown' = IF reduce \/ wait = 0 THEN 0 ELSE wait - 1
     /\ cutAt' = IF reduce THEN ms ELSE IF ms <= Target THEN 0 ELSE cutAt
     /\ UNCHANGED base

Gap ==
  /\ decision' = "reset" /\ base' = 0 /\ slow' = FALSE /\ cooldown' = 0
  /\ previous' = 0 /\ cutAt' = 0 /\ raisedAt' = 0 /\ UNCHANGED limit

PaymentStages ==
    [start |-> "verified", verified |-> "decision", decision |-> "authorized", authorized |-> "admission",
     admission |-> "routing", routing |-> "headers", headers |-> "complete", complete |-> "start"]
ObservePayment ==
    /\ phase' \in {PaymentStages[phase], "start"}
    /\ UNCHANGED control

ControlStep ==
  \/ Gap
  \/ \E ms \in {60, 90} : Learn(ms)
  \/ \E rate \in {100, 105}, ms \in {40, 120, 160, 220}, isolated \in BOOLEAN :
       Sample(rate, ms, isolated)

Next == ObservePayment \/ (ControlStep /\ UNCHANGED phase)

SparseGrowth(current, prior, clean) ==
    IF current < Initial /\ prior = 2 /\ clean
    THEN IF current + ((current + 9) \div 10) > Initial THEN Initial ELSE current + ((current + 9) \div 10)
    ELSE current
SparseRecoveryBound ==
    \A prior \in 0..2, clean \in BOOLEAN :
        LET result == SparseGrowth(limit, prior, clean) IN
            /\ result >= limit
            /\ (result > limit => clean /\ prior = 2 /\ result <= Initial)
            /\ (limit < Initial /\ clean /\ prior = 2 => result > limit)

IntakePercent(current, fresh) ==
    IF ~fresh \/ current >= Initial THEN 100
    ELSE LET pct == (100 * current) \div Initial IN IF pct < 25 THEN 25 ELSE pct
IntakeBounds ==
    /\ IntakePercent(limit, FALSE) = 100
    /\ IntakePercent(limit, TRUE) \in 25..100
    /\ (limit >= Initial => IntakePercent(limit, TRUE) = 100)
    /\ \A other \in limit..Ceiling : IntakePercent(limit, TRUE) <= IntakePercent(other, TRUE)

ProtectedLimit(current, healthy) ==
    IF ~healthy THEN current
    ELSE LET reserve == IF current \div 4 > 0 THEN current \div 4 ELSE 1
         IN IF current + reserve > Ceiling THEN Ceiling ELSE current + reserve
PaymentReserveBounds ==
    /\ ProtectedLimit(limit, FALSE) = limit
    /\ ProtectedLimit(limit, TRUE) \in limit..Ceiling
    /\ (limit < Ceiling => ProtectedLimit(limit, TRUE) > limit)
    /\ (limit = Ceiling => ProtectedLimit(limit, TRUE) = Ceiling)

CutIntakePercent(current, ref, fresh) ==
    IF ~fresh \/ current >= ref THEN 100
    ELSE LET pct == (100 * current) \div ref IN IF pct < 25 THEN 25 ELSE pct
PressureRecovery(current, held, urgent, ordinary) ==
    LET initialShare == CutIntakePercent(current, Initial, TRUE)
    IN IF urgent /\ held * 5 >= current * 4 /\ ordinary > initialShare THEN initialShare ELSE ordinary

HoldPreservesCapacity ==
    /\ \A active \in {0, limit - 1, limit, limit + 1}, urgent \in BOOLEAN, pct \in {25, 50, 75, 100} :
         LET result == PressureRecovery(limit, active, urgent, pct)
         IN /\ result \in 25..pct
            /\ (result < pct => (urgent /\ active * 5 >= limit * 4 /\ limit < Initial))
    /\ PressureRecovery(5, 4, TRUE, 71) = 50
    /\ PressureRecovery(5, 3, TRUE, 71) = 71

CutIntakeBounds ==
    \A ref \in Initial..Ceiling :
        /\ CutIntakePercent(limit, ref, FALSE) = 100
        /\ CutIntakePercent(limit, ref, TRUE) \in 25..100
        /\ (limit >= ref => CutIntakePercent(limit, ref, TRUE) = 100)

AllowClaimWait(samples, age, faults, ms) ==
  /\ samples >= 20 /\ age < 2 /\ faults = 0
  /\ limit >= Initial /\ cutAt = 0 /\ ms * 4 <= Target
ClaimWaitRequiresHealth ==
  \A n \in {0,19,20,100}, age \in {1,2}, faults \in {0,1}, ms \in {20,25,26,110} :
    AllowClaimWait(n, age, faults, ms) =>
        /\ limit >= Initial /\ cutAt = 0 /\ faults = 0
        /\ n >= 20 /\ age < 2 /\ ms <= Target \div 4

PaymentTimingOrder ==
  [][(phase' # phase /\ phase' # "start") => phase' = PaymentStages[phase]]_vars
ObservationDoesNotChangeLimits ==
  [][phase' # phase => UNCHANGED control]_vars
Bounds == limit \in Floor..Ceiling /\ Threshold \in Target..150 /\ cooldown \in 0..2
NoDoubleCut == [][decision' = "isolate" => limit' = limit]_vars
HoldAfterFlatGrowth ==
  [][(raisedAt > 0 /\ ~Better(previous', raisedAt)) => limit' <= limit]_vars
GapResetsHistory ==
  [][decision' = "reset" => (limit' = limit /\ ~slow' /\ raisedAt' = 0 /\ cutAt' = 0)]_vars
MildCutsNeedEvidence ==
  [][(limit' < limit /\ cutAt' <= 200) => (slow /\ ~Better(previous', previous) /\ cutAt' > Threshold)]_vars
====
