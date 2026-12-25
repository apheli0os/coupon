---- MODULE OrderPaymentDeadline ----
EXTENDS Naturals

CONSTANT Deadline
VARIABLES now, status, paymentLock, paidAt, expiredAt, events, selected,
          waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
          couponState, couponAppliedAt, stockReleased, asyncV2
vars == <<now, status, paymentLock, paidAt, expiredAt, events, selected,
          waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
          couponState, couponAppliedAt, stockReleased, asyncV2>>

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
    /\ stockReleased = FALSE
    /\ asyncV2 \in {FALSE, TRUE}

Tick ==
    /\ now <= Deadline
    /\ now' = now + 1
    /\ UNCHANGED <<status, paymentLock, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt, stockReleased, asyncV2>>

LockForPayment ==
    /\ ~asyncV2 /\ status = "pending" /\ ~paymentLock
    /\ paymentLock' = TRUE
    /\ UNCHANGED <<now, status, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt, stockReleased, asyncV2>>

StartSimulatedCaptureWait ==
    /\ ~waitingSimulated /\ ~simulatedCaptured /\ ~externalCaptured
    /\ status = "pending" /\ now < Deadline
    /\ waitingSimulated' = TRUE
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected,
                   simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt, stockReleased, asyncV2>>

FinishSimulatedCapture ==
    /\ ~asyncV2 /\ waitingSimulated /\ ~paymentLock
    /\ waitingSimulated' = FALSE
    /\ IF status = "pending" /\ now < Deadline /\ ~externalCaptured
          THEN /\ simulatedCaptured' = TRUE /\ capturedAt' = now
               /\ UNCHANGED status
          ELSE UNCHANGED <<simulatedCaptured, capturedAt, status>>
    /\ UNCHANGED <<now, paymentLock, paidAt, expiredAt, events, selected, externalCaptured, refunded,
                   couponState, couponAppliedAt, stockReleased, asyncV2>>

ApplyCouponBeforePayment ==
    /\ ~paymentLock /\ status = "pending" /\ now < Deadline
    /\ couponState = "none" /\ ~simulatedCaptured /\ ~externalCaptured
    /\ couponState' = "bound" /\ couponAppliedAt' = now
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   stockReleased, asyncV2>>

FinishConfirmedCapture(expCoupon) ==
    /\ waitingSimulated /\ ~paymentLock
    /\ waitingSimulated' = FALSE
    /\ IF status = "pending" /\ now < Deadline /\ ~externalCaptured /\ ~simulatedCaptured
          /\ expCoupon = couponState
          THEN /\ simulatedCaptured' = TRUE /\ capturedAt' = now
               /\ IF asyncV2 THEN status' = "debited" ELSE UNCHANGED status
          ELSE UNCHANGED <<simulatedCaptured, capturedAt, status>>
    /\ UNCHANGED <<now, paymentLock, paidAt, expiredAt, events, selected,
                   externalCaptured, refunded, couponState, couponAppliedAt, stockReleased, asyncV2>>

GuardedMark(expected) ==
    /\ asyncV2 /\ waitingSimulated /\ ~paymentLock /\ status = "pending"
    /\ expected = couponState /\ ~simulatedCaptured
    /\ paymentLock' = TRUE
    /\ UNCHANGED <<now, status, paidAt, expiredAt, events, selected, waitingSimulated,
                   simulatedCaptured, capturedAt, externalCaptured, refunded, couponState,
                   couponAppliedAt, stockReleased, asyncV2>>

FinishGuarded(activeConstraint) ==
    /\ asyncV2 /\ paymentLock /\ waitingSimulated
    /\ paymentLock' = FALSE /\ waitingSimulated' = FALSE
    /\ IF now < Deadline /\ activeConstraint /\ ~externalCaptured
          THEN /\ simulatedCaptured' = TRUE /\ capturedAt' = now /\ status' = "debited"
          ELSE UNCHANGED <<status, simulatedCaptured, capturedAt>>
    /\ UNCHANGED <<now, paidAt, expiredAt, events, selected, externalCaptured,
                   refunded, couponState, couponAppliedAt, stockReleased, asyncV2>>

ExternalCaptureNotice ==
    /\ ~simulatedCaptured /\ ~externalCaptured /\ status \in {"pending", "cancelled"}
    /\ externalCaptured' = TRUE
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, refunded,
                   couponState, couponAppliedAt, stockReleased, asyncV2>>

CompleteExternalRefund ==
    /\ externalCaptured /\ status = "cancelled" /\ ~refunded
    /\ refunded' = TRUE
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured,
                   couponState, couponAppliedAt, stockReleased, asyncV2>>

SettleDebited ==
    /\ asyncV2 /\ status = "debited"
    /\ status' = "paid" /\ paidAt' = capturedAt /\ events' = {"paid"}
    /\ UNCHANGED <<now, paymentLock, expiredAt, selected, waitingSimulated, simulatedCaptured,
                   capturedAt, externalCaptured, refunded, couponState, couponAppliedAt, stockReleased, asyncV2>>

CancelDebitedAnomaly ==
    /\ asyncV2 /\ status = "debited"
    /\ status' = "cancelled" /\ events' = {"cancelled"}
    /\ UNCHANGED <<now, paymentLock, paidAt, expiredAt, selected, waitingSimulated, simulatedCaptured,
                   capturedAt, externalCaptured, refunded, couponState, couponAppliedAt, stockReleased, asyncV2>>

ReleaseStock ==
    /\ status = "cancelled" /\ ~stockReleased
    /\ stockReleased' = TRUE
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events, selected,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt, asyncV2>>

DecidePayment ==
    /\ ~asyncV2 /\ paymentLock
    /\ paymentLock' = FALSE
    /\ IF now < Deadline /\ ~asyncV2
          THEN /\ status' = "paid" /\ paidAt' = now /\ events' = {"paid"}
          ELSE UNCHANGED <<status, paidAt, events>>
    /\ UNCHANGED <<now, expiredAt, selected, waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt, stockReleased, asyncV2>>

Cancel ==
    /\ status = "pending" /\ ~paymentLock
    /\ status' = "cancelled" /\ events' = {"cancelled"}
    /\ UNCHANGED <<now, paymentLock, paidAt, waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt, stockReleased, asyncV2>>

UserCancel == Cancel /\ UNCHANGED <<expiredAt, selected>>
SweepExpired == Cancel /\ now >= Deadline /\ expiredAt' = now

SelectExpired ==
    /\ status = "pending" /\ now >= Deadline /\ ~selected
    /\ selected' = TRUE
    /\ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events,
                   waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                   couponState, couponAppliedAt, stockReleased, asyncV2>>

AttemptExpiry ==
    /\ selected /\ selected' = FALSE
    /\ \/ SweepExpired
       \/ UNCHANGED <<now, status, paymentLock, paidAt, expiredAt, events,
                      waitingSimulated, simulatedCaptured, capturedAt, externalCaptured, refunded,
                      couponState, couponAppliedAt, stockReleased, asyncV2>>

Next == Tick \/ LockForPayment \/ StartSimulatedCaptureWait \/ FinishSimulatedCapture
        \/ GuardedMark("none") \/ GuardedMark("bound") \/ FinishGuarded(TRUE) \/ FinishGuarded(FALSE)
        \/ ApplyCouponBeforePayment \/ FinishConfirmedCapture("none") \/ FinishConfirmedCapture("bound")
        \/ ExternalCaptureNotice \/ CompleteExternalRefund \/ SettleDebited \/ CancelDebitedAnomaly \/ ReleaseStock
        \/ DecidePayment \/ UserCancel \/ SelectExpired \/ AttemptExpiry \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TentativeChangeIsPrivate ==
    (asyncV2 /\ paymentLock) => (status = "pending" /\ waitingSimulated /\ ~simulatedCaptured /\ ~stockReleased)
NoGuardedDebitAfterWait ==
    [][(asyncV2 /\ paymentLock /\ (now >= Deadline \/ externalCaptured)) => UNCHANGED simulatedCaptured]_vars
PaymentWithinWindow == status = "paid" => paidAt \in 0..(Deadline - 1)
AsyncPaidCapturedWithinWindow == (asyncV2 /\ status = "paid") => (capturedAt \in 0..(Deadline - 1) /\ paidAt = capturedAt)
NoSimulatedCaptureAfterDeadline == simulatedCaptured => capturedAt \in 0..(Deadline - 1)
CouponWithinWindow == couponState = "bound" => couponAppliedAt \in 0..(Deadline - 1)
SweepAfterDeadline == expiredAt # Deadline + 2 => expiredAt \in Deadline..(Deadline + 1)
RefundOnlyForExternalCancelled == refunded => (externalCaptured /\ status = "cancelled")
StockReleasedOnlyWhenCancelled == stockReleased => status = "cancelled"
DebitedBlocksStockRelease == status = "debited" => ~stockReleased
DebitedHasCaptureBeforeDeadline == status = "debited" => (asyncV2 /\ simulatedCaptured /\ capturedAt \in 0..(Deadline - 1))
SyncNeverDebited == ~asyncV2 => status # "debited"
TerminalEvent ==
    /\ (status \in {"pending", "debited"}) = (events = {})
    /\ (status = "paid") = (events = {"paid"})
    /\ (status = "cancelled") = (events = {"cancelled"})
TerminalRemainsFinal == [][(status \in {"paid", "cancelled"}) => status' = status]_vars
DebitedNeverBackToPending == [][status = "debited" => status' \in {"debited", "paid", "cancelled"}]_vars
====
