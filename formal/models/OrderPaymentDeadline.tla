---- MODULE OrderPaymentDeadline ----
EXTENDS Naturals

CONSTANT Deadline
VARIABLES now, status, paymentLock, paidAt, expiredAt, events, selected,
          waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
          couponState, couponAppliedAt
vars == <<now, status, paymentLock, paidAt, expiredAt, events, selected,
          waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
          couponState, couponAppliedAt>>

Init ==
    /\ now = 0
    /\ status = "pending"
    /\ paymentLock = FALSE
    /\ paidAt = Deadline + 2
    /\ expiredAt = Deadline + 2
    /\ events = {}
    /\ selected = FALSE
    /\ waitingSimulated = FALSE
    /\ simulatedCaptured = FALSE
    /\ capturedAt = Deadline + 2
    /\ externalCaptured = FALSE
    /\ refunded = FALSE
    /\ couponState = "none"
    /\ couponAppliedAt = Deadline + 2

Tick ==
    /\ now <= Deadline
    /\ now' = now + 1
    /\ UNCHANGED <<status, paymentLock, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt>>

LockForPayment ==
    /\ status = "pending" /\ ~paymentLock
    /\ paymentLock' = TRUE
    /\ UNCHANGED <<now, status, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt>>

StartSimulatedCaptureWait ==
    /\ ~waitingSimulated /\ ~simulatedCaptured /\ ~externalCaptured
    /\ status = "pending" /\ now < Deadline
    /\ waitingSimulated' = TRUE
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected,
                   simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt>>

FinishSimulatedCapture ==
    /\ waitingSimulated /\ ~paymentLock
    /\ waitingSimulated' = FALSE
    /\ IF status = "pending" /\ now < Deadline /\ ~externalCaptured
          THEN /\ simulatedCaptured' = TRUE /\ capturedAt' = now
          ELSE UNCHANGED <<simulatedCaptured, capturedAt>>
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected, externalCaptured, refunded,
                   couponState, couponAppliedAt>>

ApplyCouponBeforePayment ==
    /\ ~paymentLock /\ status = "pending" /\ now < Deadline
    /\ couponState = "none" /\ ~simulatedCaptured /\ ~externalCaptured
    /\ couponState' = "bound" /\ couponAppliedAt' = now
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded>>

FinishConfirmedCapture(expCoupon) ==
    /\ waitingSimulated /\ ~paymentLock
    /\ waitingSimulated' = FALSE
    /\ IF status = "pending" /\ now < Deadline /\ ~externalCaptured /\ ~simulatedCaptured
          /\ expCoupon = couponState
          THEN /\ simulatedCaptured' = TRUE /\ capturedAt' = now
          ELSE UNCHANGED <<simulatedCaptured, capturedAt>>
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected,
                   externalCaptured, refunded, couponState, couponAppliedAt>>

ExternalCaptureNotice ==
    /\ ~simulatedCaptured /\ ~externalCaptured /\ status # "paid"
    /\ externalCaptured' = TRUE
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, refunded,
                   couponState, couponAppliedAt>>

CompleteExternalRefund ==
    /\ externalCaptured /\ status = "cancelled" /\ ~refunded
    /\ refunded' = TRUE
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured,
                   couponState, couponAppliedAt>>

DecidePayment ==
    /\ paymentLock
    /\ paymentLock' = FALSE
    /\ IF now < Deadline
          THEN /\ status' = "paid" /\ paidAt' = now /\ events' = {"paid"}
          ELSE UNCHANGED <<status, paidAt, events>>
    /\ UNCHANGED <<now, expiredAt, selected, waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt>>

Cancel ==
    /\ status = "pending" /\ ~paymentLock
    /\ status' = "cancelled" /\ events' = {"cancelled"}
    /\ UNCHANGED <<now, paymentLock, paidAt, waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt>>

UserCancel == Cancel /\ UNCHANGED <<expiredAt, selected>>
SweepExpired == Cancel /\ now >= Deadline /\ expiredAt' = now

SelectExpired ==
    /\ status = "pending" /\ now >= Deadline /\ ~selected
    /\ selected' = TRUE
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt>>

AttemptExpiry ==
    /\ selected /\ selected' = FALSE
    /\ \/ SweepExpired
       \/ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events,
                      waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                      couponState, couponAppliedAt>>

Next == Tick \/ LockForPayment \/ StartSimulatedCaptureWait \/ FinishSimulatedCapture
        \/ ApplyCouponBeforePayment \/ FinishConfirmedCapture("none") \/ FinishConfirmedCapture("bound")
        \/ ExternalCaptureNotice \/ CompleteExternalRefund
        \/ DecidePayment \/ UserCancel \/ SelectExpired \/ AttemptExpiry \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

PaymentWithinWindow == status = "paid" => paidAt \in 0..(Deadline - 1)
NoSimulatedCaptureAfterDeadline == simulatedCaptured => capturedAt \in 0..(Deadline - 1)
CouponWithinWindow == couponState = "bound" => couponAppliedAt \in 0..(Deadline - 1)
SweepAfterDeadline == expiredAt # Deadline + 2 => expiredAt \in Deadline..(Deadline + 1)
RefundOnlyForExternalCancelled == refunded => (externalCaptured /\ status = "cancelled")
TerminalEvent ==
    /\ (status = "pending") = (events = {})
    /\ (status = "paid") = (events = {"paid"})
    /\ (status = "cancelled") = (events = {"cancelled"})
TerminalRemainsFinal == [][status # "pending" => status' = status]_vars
====
