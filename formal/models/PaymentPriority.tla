---- MODULE PaymentPriority ----
EXTENDS Naturals

VARIABLES limit, age, cohort, mode, healthy, slow, inflight, action

InitialPay == 4
MaxPay == 5
Modes == {"off", "shadow", "enforce"}
NewWork == {"claim", "buy"}
Existing == {"pay", "read"}
Deferred(r) ==
    CASE r = "claim" -> "defer-claim"
      [] r = "buy" -> "defer-buy"
      [] r = "pay" -> "defer-pay"
      [] OTHER -> "defer-read"
Denied == {Deferred(r) : r \in NewWork}
Routes == NewWork \cup Existing
vars == <<limit, age, cohort, mode, healthy, slow, inflight, action>>
Min2(a, b) == IF a <= b THEN a ELSE b
Recovery(t) == IF t > 1 THEN (t - 1) * 25 ELSE 0
CutShare(n, t) ==
    IF n >= InitialPay \/ t = 4 THEN 100
    ELSE IF n * 25 + Recovery(t) > 100 THEN 100 ELSE n * 25 + Recovery(t)
ConcurrencyShare(f, n) ==
    IF f > n THEN 25
    ELSE IF f = n THEN 50
    ELSE IF f * 5 >= n * 4 THEN 75
    ELSE 100
SlowShare(s) == IF s THEN 75 ELSE 100
Share(m, n, t, f, s) ==
    IF m = "off" THEN 100
    ELSE Min2(CutShare(n, t), Min2(ConcurrencyShare(f, n), SlowShare(s)))
CurrentShare == Share(mode, limit, age, inflight["pay"], slow)
Fresh == CurrentShare < 100
Rejectable == Fresh /\ mode = "enforce" /\ cohort # "allow"
PayCap(auth) ==
    IF auth /\ mode = "enforce" /\ healthy
    THEN IF limit + 1 > MaxPay THEN MaxPay ELSE limit + 1
    ELSE limit
Busy == [r \in Routes |-> 0]

Init ==
    /\ limit = InitialPay /\ age = 4 /\ cohort = "absent" /\ mode \in Modes
    /\ healthy = TRUE /\ slow = FALSE /\ inflight = Busy /\ action = "other"

Reduce ==
    /\ limit' = IF limit > 1 THEN limit - 1 ELSE 1
    /\ age' = 0 /\ healthy' = FALSE /\ slow' = FALSE /\ action' = "other"
    /\ UNCHANGED <<cohort, mode, inflight>>

ErrorSignal ==
    /\ healthy
    /\ healthy' = FALSE /\ action' = "other"
    /\ UNCHANGED <<limit, age, cohort, mode, slow, inflight>>

SlowSignal ==
    /\ ~slow
    /\ slow' = TRUE /\ action' = "other"
    /\ UNCHANGED <<limit, age, cohort, mode, healthy, inflight>>

Restore ==
    /\ limit < MaxPay \/ ~healthy \/ slow
    /\ limit' = IF limit < MaxPay THEN limit + 1 ELSE limit
    /\ healthy' = TRUE /\ slow' = FALSE /\ action' = "other"
    /\ UNCHANGED <<age, cohort, mode, inflight>>

Tick ==
    /\ age' = IF age < 4 THEN age + 1 ELSE 4
    /\ cohort' = "absent" /\ slow' = FALSE
    /\ healthy' = IF age >= 2 THEN TRUE ELSE healthy
    /\ action' = "tick"
    /\ UNCHANGED <<limit, mode, inflight>>

AdmitPay(auth) ==
    /\ inflight["pay"] < PayCap(auth)
    /\ inflight' = [inflight EXCEPT !["pay"] = @ + 1]
    /\ action' = IF ~auth THEN "pay-unauth"
                 ELSE IF inflight["pay"] >= limit THEN "pay-reserve"
                 ELSE "pay-auth"
    /\ UNCHANGED <<limit, age, cohort, mode, healthy, slow>>

AdmitOther(r) ==
    /\ r \in Routes \ {"pay"}
    /\ inflight[r] < 1
    /\ (r \in NewWork /\ Fresh /\ mode = "enforce" => cohort # "defer")
    /\ inflight' = [inflight EXCEPT ![r] = @ + 1]
    /\ IF r \in NewWork /\ mode # "off"
       THEN IF ~Fresh
            THEN cohort' = "allow"
            ELSE IF cohort = "absent"
                 THEN cohort' \in IF mode = "shadow" THEN {"allow", "defer"} ELSE {"allow"}
                 ELSE UNCHANGED cohort
       ELSE UNCHANGED cohort
    /\ action' = IF r \in NewWork /\ ~Fresh THEN "intake-healthy" ELSE "other"
    /\ UNCHANGED <<limit, age, mode, healthy, slow>>

Reject(r) ==
    /\ r \in NewWork /\ Rejectable
    /\ cohort' = "defer" /\ action' = Deferred(r)
    /\ UNCHANGED <<limit, age, mode, healthy, slow, inflight>>

Finish(r) ==
    /\ inflight[r] > 0
    /\ inflight' = [inflight EXCEPT ![r] = @ - 1]
    /\ action' = "complete"
    /\ UNCHANGED <<limit, age, cohort, mode, healthy, slow>>

Next ==
    \/ Reduce \/ ErrorSignal \/ SlowSignal \/ Restore \/ Tick
    \/ \E auth \in BOOLEAN : AdmitPay(auth)
    \/ \E r \in Routes \ {"pay"} : AdmitOther(r)
    \/ \E r \in NewWork : Reject(r)
    \/ \E r \in Routes : Finish(r)

Bounds ==
    /\ limit \in 1..MaxPay /\ age \in 0..4 /\ mode \in Modes
    /\ healthy \in BOOLEAN /\ slow \in BOOLEAN
    /\ inflight["pay"] \in 0..MaxPay
    /\ \A r \in Routes \ {"pay"} : inflight[r] \in 0..1

RecoveryBound ==
    /\ CurrentShare \in 25..100
    /\ (mode = "off" => CurrentShare = 100)
    /\ ((age = 4 /\ inflight["pay"] * 5 < limit * 4 /\ ~slow) => CurrentShare = 100)

PaymentAndReadIsolation ==
    /\ (inflight["pay"] < limit => (ENABLED AdmitPay(TRUE) /\ ENABLED AdmitPay(FALSE)))
    /\ (inflight["read"] < 1 => ENABLED AdmitOther("read"))

ProtectedReserveGuard ==
    /\ ((mode = "enforce" /\ healthy /\ limit < MaxPay /\ inflight["pay"] = limit) =>
        (ENABLED AdmitPay(TRUE) /\ ~ENABLED AdmitPay(FALSE)))
    /\ (((~healthy \/ mode # "enforce") /\ inflight["pay"] >= limit) =>
        (~ENABLED AdmitPay(TRUE) /\ ~ENABLED AdmitPay(FALSE)))
    /\ (inflight["pay"] = MaxPay => (~ENABLED AdmitPay(TRUE) /\ ~ENABLED AdmitPay(FALSE)))

ProactivePressure ==
    /\ ((mode # "off" /\ (inflight["pay"] * 5 >= limit * 4 \/ slow)) => CurrentShare <= 75)
    /\ ((mode # "off" /\ inflight["pay"] >= limit) => CurrentShare <= 50)
    /\ ((mode # "off" /\ inflight["pay"] > limit) => CurrentShare = 25)

NoStaleDenials ==
    (mode # "enforce" \/ ~Fresh) => \A r \in NewWork : inflight[r] = 0 => ENABLED AdmitOther(r)

TimeRecovery ==
    [][action' = "tick" => (
        Share(mode', limit', age', inflight'["pay"], slow') >= CurrentShare
        /\ Share(mode', limit', age', inflight'["pay"], slow') <= CurrentShare + 25
        /\ UNCHANGED inflight)]_vars

IntakeOnly ==
    [][action' \in Denied => (Rejectable /\ UNCHANGED inflight)]_vars

Attribution ==
    [][\A r \in Routes : action' = Deferred(r) =>
        r \in NewWork /\ mode = "enforce" /\ Fresh /\ cohort' = "defer" /\ UNCHANGED inflight]_vars

NoRevocation ==
    [][action' # "complete" => \A r \in Routes : inflight'[r] >= inflight[r]]_vars

PreserveDecision ==
    [][cohort # "absent" /\ Fresh /\ action' # "tick" => cohort' = cohort]_vars

NoHealthyToPressureSplit ==
    [][cohort = "allow" /\ action' # "tick" => cohort' = "allow"]_vars

RecoveryClearsDefer ==
    [][action' = "intake-healthy" /\ mode # "off" => cohort' = "allow"]_vars

ReserveAdmissionBound ==
    [][/\ (action' = "pay-reserve" =>
            mode = "enforce" /\ healthy /\ inflight["pay"] >= limit
            /\ inflight'["pay"] = limit + 1 /\ inflight'["pay"] <= MaxPay)
       /\ (action' = "pay-auth" => inflight'["pay"] <= limit)
       /\ (action' = "pay-unauth" => inflight'["pay"] <= limit)]_vars
====
