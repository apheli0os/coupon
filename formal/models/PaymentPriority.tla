---- MODULE PaymentPriority ----
EXTENDS Naturals

VARIABLES limit, age, cohort, mode, early, hold, healthy, slow, severe, inflight, action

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
DeferredEarly(r) ==
    CASE r = "claim" -> "defer-early-claim"
      [] r = "buy" -> "defer-early-buy"
      [] r = "pay" -> "defer-early-pay"
      [] OTHER -> "defer-early-read"
DeniedBase == {Deferred(r) : r \in NewWork}
DeniedEarly == {DeferredEarly(r) : r \in NewWork}
Denied == DeniedBase \cup DeniedEarly
DeferCohorts == {"defer-base", "defer-early"}
Routes == NewWork \cup Existing
vars == <<limit, age, cohort, mode, early, hold, healthy, slow, severe, inflight, action>>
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
BaseShare(m, n, t, f, s) ==
    IF m = "off" THEN 100
    ELSE Min2(CutShare(n, t), Min2(ConcurrencyShare(f, n), SlowShare(s)))
EarlyActive == mode = "enforce" /\ early
EarlyUrgentShare(h, t) ==
    IF ~h /\ t <= 1 THEN 50
    ELSE IF ~h /\ t = 2 THEN 75
    ELSE 100
EarlySevereShare(sev) == IF sev THEN 75 ELSE 100
EarlyShare(m, e, t, h, sev) ==
    IF m = "enforce" /\ e
    THEN Min2(EarlyUrgentShare(h, t), EarlySevereShare(sev))
    ELSE 100
AdjustedBase(m, e, n, t, f, h, s, sev, enabled) ==
    LET ordinary == BaseShare(m, n, t, f, s)
        held == CutShare(n, 0)
    IN IF enabled /\ m = "enforce" /\ ~h /\ f * 5 >= n * 4
          /\ Min2(ordinary, EarlyShare(m, e, t, h, sev)) > held
       THEN held ELSE ordinary
Share(m, e, n, t, f, h, s, sev, enabled) ==
    Min2(AdjustedBase(m, e, n, t, f, h, s, sev, enabled), EarlyShare(m, e, t, h, sev))
CurrentBaseShare == AdjustedBase(mode, early, limit, age, inflight["pay"], healthy, slow, severe, hold)
CurrentShare == Share(mode, early, limit, age, inflight["pay"], healthy, slow, severe, hold)
BaseFresh == CurrentBaseShare < 100
Fresh == CurrentShare < 100
EarlyOnlyFresh == EarlyActive /\ CurrentShare < CurrentBaseShare
RejectableBase == BaseFresh /\ mode = "enforce" /\ cohort \in {"absent", "defer-base"}
RejectableEarly ==
    EarlyActive /\ Fresh /\ (cohort = "defer-early" \/ (EarlyOnlyFresh /\ cohort = "absent"))
Rejectable == RejectableBase \/ RejectableEarly
PayCap(auth) ==
    IF auth /\ mode = "enforce" /\ healthy
    THEN IF limit + 1 > MaxPay THEN MaxPay ELSE limit + 1
    ELSE limit
Busy == [r \in Routes |-> 0]

Init ==
    /\ limit = InitialPay /\ age = 4 /\ cohort = "absent" /\ mode \in Modes /\ early \in BOOLEAN
    /\ hold \in BOOLEAN /\ (hold => mode = "enforce")
    /\ healthy = TRUE /\ slow = FALSE /\ severe = FALSE /\ inflight = Busy /\ action = "other"

Reduce ==
    /\ limit' = IF limit > 1 THEN limit - 1 ELSE 1
    /\ age' = 0 /\ healthy' = FALSE /\ slow' = FALSE /\ severe' = FALSE /\ action' = "other"
    /\ UNCHANGED <<cohort, mode, early, hold, inflight>>

ErrorSignal ==
    /\ healthy
    /\ healthy' = FALSE /\ action' = "other"
    /\ UNCHANGED <<limit, age, cohort, mode, early, hold, slow, severe, inflight>>

SlowSignal ==
    /\ ~slow
    /\ slow' = TRUE /\ action' = "other"
    /\ UNCHANGED <<limit, age, cohort, mode, early, hold, healthy, severe, inflight>>

SevereSignal ==
    /\ ~severe
    /\ severe' = TRUE /\ healthy' = FALSE /\ action' = "other"
    /\ UNCHANGED <<limit, age, cohort, mode, early, hold, slow, inflight>>

Restore ==
    /\ limit < MaxPay \/ ~healthy \/ slow \/ severe
    /\ limit' = IF limit < MaxPay THEN limit + 1 ELSE limit
    /\ healthy' = TRUE /\ slow' = FALSE /\ severe' = FALSE /\ action' = "other"
    /\ UNCHANGED <<age, cohort, mode, early, hold, inflight>>

Tick ==
    /\ age' = IF age < 4 THEN age + 1 ELSE 4
    /\ cohort' = "absent" /\ slow' = FALSE /\ severe' = FALSE
    /\ healthy' = IF age >= 2 THEN TRUE ELSE healthy
    /\ action' = "tick"
    /\ UNCHANGED <<limit, mode, early, hold, inflight>>

AdmitPay(auth) ==
    /\ inflight["pay"] < PayCap(auth)
    /\ inflight' = [inflight EXCEPT !["pay"] = @ + 1]
    /\ action' = IF ~auth THEN "pay-unauth"
                 ELSE IF inflight["pay"] >= limit THEN "pay-reserve"
                 ELSE "pay-auth"
    /\ UNCHANGED <<limit, age, cohort, mode, early, hold, healthy, slow, severe>>

AdmitOther(r) ==
    /\ r \in Routes \ {"pay"}
    /\ inflight[r] < 1
    /\ (r \in NewWork /\ Fresh /\ mode = "enforce" => cohort \notin DeferCohorts)
    /\ inflight' = [inflight EXCEPT ![r] = @ + 1]
    /\ IF r \in NewWork /\ mode # "off"
       THEN IF ~Fresh
            THEN cohort' = "allow"
            ELSE IF cohort = "absent"
                 THEN cohort' \in IF mode = "shadow" THEN {"allow", "defer-base"} ELSE {"allow"}
                 ELSE UNCHANGED cohort
       ELSE UNCHANGED cohort
    /\ action' = IF r \in NewWork /\ ~Fresh THEN "intake-healthy" ELSE "other"
    /\ UNCHANGED <<limit, age, mode, early, hold, healthy, slow, severe>>

RejectBase(r) ==
    /\ r \in NewWork /\ RejectableBase
    /\ cohort' = "defer-base" /\ action' = Deferred(r)
    /\ UNCHANGED <<limit, age, mode, early, hold, healthy, slow, severe, inflight>>

RejectEarly(r) ==
    /\ r \in NewWork /\ RejectableEarly
    /\ cohort' = "defer-early" /\ action' = DeferredEarly(r)
    /\ UNCHANGED <<limit, age, mode, early, hold, healthy, slow, severe, inflight>>

Finish(r) ==
    /\ inflight[r] > 0
    /\ inflight' = [inflight EXCEPT ![r] = @ - 1]
    /\ action' = "complete"
    /\ UNCHANGED <<limit, age, cohort, mode, early, hold, healthy, slow, severe>>

Next ==
    \/ Reduce \/ ErrorSignal \/ SlowSignal \/ SevereSignal \/ Restore \/ Tick
    \/ \E auth \in BOOLEAN : AdmitPay(auth)
    \/ \E r \in Routes \ {"pay"} : AdmitOther(r)
    \/ \E r \in NewWork : RejectBase(r)
    \/ \E r \in NewWork : RejectEarly(r)
    \/ \E r \in Routes : Finish(r)

Bounds ==
    /\ limit \in 1..MaxPay /\ age \in 0..4 /\ mode \in Modes /\ early \in BOOLEAN
    /\ hold \in BOOLEAN /\ (hold => mode = "enforce")
    /\ healthy \in BOOLEAN /\ slow \in BOOLEAN /\ severe \in BOOLEAN
    /\ cohort \in {"absent", "allow", "defer-base", "defer-early"}
    /\ inflight["pay"] \in 0..MaxPay
    /\ \A r \in Routes \ {"pay"} : inflight[r] \in 0..1

RecoveryBound ==
    /\ CurrentShare \in 25..100
    /\ (mode = "off" => CurrentShare = 100)
    /\ ((age = 4 /\ inflight["pay"] * 5 < limit * 4 /\ ~slow /\ ~severe) => CurrentShare = 100)

EarlyGateMonotonic ==
    /\ (~EarlyActive => CurrentShare = CurrentBaseShare /\ cohort # "defer-early")
    /\ (EarlyActive => CurrentShare <= CurrentBaseShare)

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
    /\ ((EarlyActive /\ severe) => CurrentShare <= 75)
    /\ ((EarlyActive /\ ~healthy /\ age <= 1) => CurrentShare <= 50)

RecoveryHoldBounds ==
    LET ordinary == Share(mode, early, limit, age, inflight["pay"], healthy, slow, severe, FALSE)
    IN /\ CurrentShare <= ordinary
       /\ (CurrentShare < ordinary =>
             (hold /\ ~healthy /\ mode = "enforce" /\ inflight["pay"] * 5 >= limit * 4
              /\ CurrentShare = CutShare(limit, 0)))

NoStaleDenials ==
    (mode # "enforce" \/ ~Fresh) => \A r \in NewWork : inflight[r] = 0 => ENABLED AdmitOther(r)

TimeRecovery ==
    [][action' = "tick" => (
        Share(mode', early', limit', age', inflight'["pay"], healthy', slow', severe', hold') >= CurrentShare
        /\ Share(mode', early', limit', age', inflight'["pay"], healthy', slow', severe', hold') <= CurrentShare + 25
        /\ UNCHANGED inflight)]_vars

IntakeOnly ==
    [][action' \in Denied => (Rejectable /\ UNCHANGED inflight)]_vars

Attribution ==
    [][\A r \in Routes :
        /\ (action' = Deferred(r) =>
            r \in NewWork /\ mode = "enforce" /\ BaseFresh /\ cohort' = "defer-base" /\ UNCHANGED inflight)
        /\ (action' = DeferredEarly(r) =>
            r \in NewWork /\ EarlyActive /\ Fresh /\ cohort' = "defer-early" /\ UNCHANGED inflight)]_vars

NoRevocation ==
    [][action' # "complete" => \A r \in Routes : inflight'[r] >= inflight[r]]_vars

PreserveDecision ==
    [][cohort # "absent" /\ Fresh /\ action' # "tick" => cohort' = cohort]_vars

NoHealthyToPressureSplit ==
    [][cohort = "allow" /\ action' # "tick" => cohort' = "allow"]_vars

RecoveryClearsDefer ==
    [][action' = "intake-healthy" /\ mode # "off" => cohort' = "allow"]_vars

OnlyHealthyIntakeReplacesDefer ==
    [][(cohort \in DeferCohorts /\ cohort' = "allow") => (action' = "intake-healthy" /\ ~Fresh)]_vars

ReserveAdmissionBound ==
    [][/\ (action' = "pay-reserve" =>
            mode = "enforce" /\ healthy /\ inflight["pay"] >= limit
            /\ inflight'["pay"] = limit + 1 /\ inflight'["pay"] <= MaxPay)
       /\ (action' = "pay-auth" => inflight'["pay"] <= limit)
       /\ (action' = "pay-unauth" => inflight'["pay"] <= limit)]_vars
====
