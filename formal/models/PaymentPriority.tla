---- MODULE PaymentPriority ----
EXTENDS Naturals

VARIABLES limit, age, cohort, shadow, inflight, action

NewWork == {"claim", "buy"}
Existing == {"pay", "read"}
Deferred(r) ==
    CASE r = "claim" -> "defer-claim"
      [] r = "buy" -> "defer-buy"
      [] r = "pay" -> "defer-pay"
      [] OTHER -> "defer-read"
Denied == {Deferred(r) : r \in NewWork}
Routes == NewWork \cup Existing
vars == <<limit, age, cohort, shadow, inflight, action>>
Capacity(r) == IF r = "pay" THEN limit ELSE 1
Recovery(t) == IF t > 1 THEN (t - 1) * 25 ELSE 0
Share(n,t) == IF n * 25 + Recovery(t) > 100 THEN 100 ELSE n * 25 + Recovery(t)
Fresh == Share(limit,age) < 100
Rejectable == Fresh /\ ~shadow /\ cohort # "allow"
Busy == [r \in Routes |-> 0]

Init ==
    /\ limit = 4 /\ age = 4 /\ cohort = "absent" /\ shadow \in BOOLEAN
    /\ inflight = Busy /\ action = "initial"

Reduce ==
    /\ limit' = IF limit > 1 THEN limit - 1 ELSE 1
    /\ age' = 0 /\ action' = "cut"
    /\ UNCHANGED <<cohort, shadow, inflight>>

Restore ==
    /\ limit < 4 /\ limit' = limit + 1 /\ action' = "grow"
    /\ UNCHANGED <<age, cohort, shadow, inflight>>

Tick ==
    /\ age' = IF age < 4 THEN age + 1 ELSE 4
    /\ cohort' = "absent" /\ action' = "tick"
    /\ UNCHANGED <<limit, shadow, inflight>>

Admit(r) ==
    /\ inflight[r] < Capacity(r)
    /\ (r \in NewWork /\ Fresh => cohort # "defer" \/ shadow)
    /\ inflight' = [inflight EXCEPT ![r] = @ + 1]
    /\ IF r \in NewWork /\ Fresh /\ cohort = "absent"
       THEN cohort' \in IF shadow THEN {"allow", "defer"} ELSE {"allow"}
       ELSE UNCHANGED cohort
    /\ action' = r
    /\ UNCHANGED <<limit, age, shadow>>

Reject(r) ==
    /\ r \in NewWork /\ Rejectable
    /\ cohort' = "defer" /\ action' = Deferred(r)
    /\ UNCHANGED <<limit, age, shadow, inflight>>

Finish(r) ==
    /\ inflight[r] > 0
    /\ inflight' = [inflight EXCEPT ![r] = @ - 1]
    /\ action' = "complete"
    /\ UNCHANGED <<limit, age, cohort, shadow>>

Next ==
    \/ Reduce \/ Restore \/ Tick
    \/ \E r \in Routes : Admit(r) \/ Finish(r) \/ Reject(r)

Bounds ==
    /\ limit \in 1..4 /\ age \in 0..4
    /\ \A r \in Routes : inflight[r] \in 0..(IF r = "pay" THEN 4 ELSE 1)
TimeRecovery ==
    [][action' = "tick" => (Share(limit',age') >= Share(limit,age)
        /\ Share(limit',age') <= Share(limit,age) + 25 /\ UNCHANGED inflight)]_vars
RecoveryBound == Share(limit,age) \in 25..100 /\ (age = 4 => Share(limit,age) = 100)
PaymentAndReadIsolation ==
    \A r \in Existing : inflight[r] < Capacity(r) => ENABLED Admit(r)
NoStaleDenials ==
    (shadow \/ ~Fresh) => \A r \in NewWork : inflight[r] = 0 => ENABLED Admit(r)
IntakeOnly ==
    [][action' \in Denied => (Rejectable /\ UNCHANGED inflight)]_vars
Attribution ==
    [][\A r \in Routes : action' = Deferred(r) =>
        r \in NewWork /\ ~shadow /\ Fresh /\ cohort' = "defer" /\ UNCHANGED inflight]_vars
NoRevocation ==
    [][action' # "complete" => \A r \in Routes : inflight'[r] >= inflight[r]]_vars
PreserveDecision ==
    [][cohort # "absent" /\ action' # "tick" => cohort' = cohort]_vars
====
