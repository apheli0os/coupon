---- MODULE OrderPaymentDeadline ----
EXTENDS Naturals

CONSTANT Deadline
VARIABLES now, status, paymentLock, paidAt, expiredAt, events
vars == <<now, status, paymentLock, paidAt, expiredAt, events>>

Init ==
    /\ now = 0
    /\ status = "pending"
    /\ paymentLock = FALSE
    /\ paidAt = Deadline + 2
    /\ expiredAt = Deadline + 2
    /\ events = {}

Tick ==
    /\ now <= Deadline
    /\ now' = now + 1
    /\ UNCHANGED <<status, paymentLock, paidAt, expiredAt, events>>

LockForPayment ==
    /\ status = "pending" /\ ~paymentLock
    /\ paymentLock' = TRUE
    /\ UNCHANGED <<now, status, paidAt, expiredAt, events>>

DecidePayment ==
    /\ paymentLock
    /\ paymentLock' = FALSE
    /\ IF now < Deadline
          THEN /\ status' = "paid" /\ paidAt' = now /\ events' = {"paid"}
          ELSE UNCHANGED <<status, paidAt, events>>
    /\ UNCHANGED <<now, expiredAt>>

Cancel ==
    /\ status = "pending" /\ ~paymentLock
    /\ status' = "cancelled" /\ events' = {"cancelled"}
    /\ UNCHANGED <<now, paymentLock, paidAt>>

UserCancel == Cancel /\ UNCHANGED expiredAt
SweepExpired == Cancel /\ now >= Deadline /\ expiredAt' = now

Next == Tick \/ LockForPayment \/ DecidePayment \/ UserCancel \/ SweepExpired \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars

PaymentWithinWindow == status = "paid" => paidAt \in 0..(Deadline - 1)
SweepAfterDeadline == expiredAt # Deadline + 2 => expiredAt \in Deadline..(Deadline + 1)
TerminalEvent ==
    /\ (status = "pending") = (events = {})
    /\ (status = "paid") = (events = {"paid"})
    /\ (status = "cancelled") = (events = {"cancelled"})
TerminalRemainsFinal == [][status # "pending" => status' = status]_vars
====
