---- MODULE OptionalCouponCheckout ----
EXTENDS Naturals

VARIABLES order, claim, wallet, fast, choice, bound, shown, charge, commits, redisWallet
vars == <<order, claim, wallet, fast, choice, bound, shown, charge, commits, redisWallet>>
Due == IF bound THEN 70 ELSE 80
FirstClaimRead(early) == IF early /\ claim = "pending" THEN 400 ELSE 800
SecondClaimRead(early) == IF early /\ claim = "pending" THEN 2000 ELSE 1600
ParallelReadBudget ==
    \A early \in BOOLEAN :
        /\ FirstClaimRead(early) + SecondClaimRead(early) = 2400
        /\ (FirstClaimRead(early) = 400 => claim = "pending" /\ early)

Init ==
    /\ redisWallet \in BOOLEAN
    /\ order = "new" /\ claim = "none"
    /\ wallet = FALSE /\ fast = "idle" /\ bound = FALSE
    /\ choice = "none" /\ shown = 0 /\ charge = 0 /\ commits = 0

Buy ==
    /\ order = "new"
    /\ order' \in {"open", "rejected"}
    /\ UNCHANGED <<claim, wallet, fast, choice, bound, shown, charge, commits>>

Claim ==
    /\ claim = "none" /\ order \in {"new", "open"}
    /\ claim' \in {"pending", "ineligible", "existing"}
    /\ wallet' = (claim' = "existing")
    /\ UNCHANGED <<order, fast, choice, bound, shown, charge, commits>>

ChooseCoupon ==
    /\ order = "open" /\ charge = 0 /\ ~bound
    /\ claim \in {"pending", "delivered", "existing"}
    /\ choice' = "coupon" /\ shown' = 0
    /\ UNCHANGED <<order, claim, wallet, fast, bound, charge, commits>>

Expedite ==
    /\ order = "open" /\ choice = "coupon" /\ claim = "pending"
    /\ fast = "idle" /\ charge = 0
    /\ fast' = "active"
    /\ UNCHANGED <<order, claim, wallet, choice, bound, shown, charge, commits>>

QueueResult(prefer, enabled) == IF prefer /\ enabled THEN "queuePending" ELSE "throttled"
PendingReceipts == {"queuePending", "readPending", "workerPending"}
LookupStates == PendingReceipts \cup {"throttled", "lookup"}

ExpediteThrottled ==
    /\ order = "open" /\ choice = "coupon" /\ claim = "pending"
    /\ fast = "idle" /\ charge = 0
    /\ \E prefer, enabled \in BOOLEAN :
        \/ fast' = QueueResult(prefer, enabled)
        \/ prefer /\ fast' \in {"readPending", "workerPending"}
    /\ UNCHANGED <<order, claim, wallet, choice, bound, shown, charge, commits>>

ExpediteUnknown ==
    /\ redisWallet /\ fast = "active" /\ claim = "pending" /\ fast' = "lookup"
    /\ UNCHANGED <<order, claim, wallet, choice, bound, shown, charge, commits>>

WaitForSignal(enabled, available, remaining) ==
    /\ fast \in PendingReceipts /\ enabled /\ available /\ remaining
    /\ fast' = "waitSignal"
    /\ UNCHANGED <<order, claim, wallet, choice, bound, shown, charge, commits>>

FinishSignal ==
    /\ fast = "waitSignal"
    /\ \E local, inTime \in BOOLEAN :
        fast' = IF local /\ inTime /\ claim = "delivered" THEN "idle" ELSE "lookup"
    /\ UNCHANGED <<order, claim, wallet, choice, bound, shown, charge, commits>>

QueryReceipt ==
    /\ order = "open" /\ choice = "coupon" /\ charge = 0
    /\ claim \in {"pending", "delivered"}
    /\ fast \in LookupStates
    /\ fast' = "idle"
    /\ UNCHANGED <<order, claim, wallet, choice, bound, shown, charge, commits>>

Materialize ==
    /\ claim = "pending" /\ ~wallet
    /\ wallet' = TRUE
    /\ UNCHANGED <<order, claim, fast, choice, bound, shown, charge, commits>>

UndeliveredExpiry ==
    /\ redisWallet /\ claim = "pending" /\ ~wallet /\ claim' = "expired"
    /\ UNCHANGED <<order, wallet, fast, choice, bound, shown, charge, commits>>

ConfirmDelivery ==
    /\ claim = "pending" /\ wallet
    /\ claim' = "delivered" /\ commits' = commits + 1
    /\ UNCHANGED <<order, wallet, fast, choice, bound, shown, charge>>

FinishFast ==
    /\ fast = "active"
    /\ fast' = "idle"
    /\ UNCHANGED <<order, claim, wallet, choice, bound, shown, charge, commits>>

ChoosePlain ==
    /\ order = "open" /\ charge = 0 /\ ~bound
    /\ choice' = "plain" /\ shown' = 80
    /\ UNCHANGED <<order, claim, wallet, fast, bound, charge, commits>>

Bind ==
    /\ order = "open" /\ charge = 0 /\ ~bound
    /\ wallet /\ claim \in {"delivered", "existing"}
    /\ bound' = TRUE
    /\ UNCHANGED <<order, claim, wallet, fast, choice, shown, charge, commits>>

ReviewDiscount ==
    /\ order = "open" /\ charge = 0 /\ bound
    /\ choice' = "coupon" /\ shown' = Due
    /\ UNCHANGED <<order, claim, wallet, fast, bound, charge, commits>>

Capture ==
    /\ order = "open" /\ charge = 0
    /\ shown = Due /\ (bound = (choice = "coupon"))
    /\ charge' = Due
    /\ UNCHANGED <<order, claim, wallet, fast, choice, bound, shown, commits>>

PostPayment ==
    /\ order = "open" /\ charge > 0
    /\ order' = "paid"
    /\ UNCHANGED <<claim, wallet, fast, choice, bound, shown, charge, commits>>

Close ==
    /\ order = "open"
    /\ order' = IF charge = 0 THEN "closed" ELSE "refundDue"
    /\ UNCHANGED <<claim, wallet, fast, choice, bound, shown, charge, commits>>

Checkout == Buy \/ Claim \/ ChooseCoupon \/ Expedite \/ ExpediteThrottled \/ ExpediteUnknown \/ QueryReceipt
        \/ Materialize \/ ConfirmDelivery \/ UndeliveredExpiry \/ FinishFast \/ ChoosePlain \/ Bind
        \/ ReviewDiscount \/ Capture \/ PostPayment \/ Close \/ FinishSignal
        \/ \E enabled, available, remaining \in BOOLEAN : WaitForSignal(enabled, available, remaining)
Next == Checkout /\ UNCHANGED redisWallet
Spec == Init /\ [][Next]_vars
        /\ WF_vars(Materialize /\ UNCHANGED redisWallet)
        /\ WF_vars(ConfirmDelivery /\ UNCHANGED redisWallet)
        /\ WF_vars(FinishFast /\ UNCHANGED redisWallet)
        /\ WF_vars(QueryReceipt /\ UNCHANGED redisWallet)
        /\ WF_vars(FinishSignal /\ UNCHANGED redisWallet)

NoDoubleCredit == commits = (IF claim = "delivered" THEN 1 ELSE 0)
PaidOnlyAsConfirmed == charge > 0 => (charge = shown /\ charge = Due /\ (bound = (choice = "coupon")))
BindingRequiresWallet == bound => (wallet /\ claim \in {"existing", "delivered"})
NoCouponDependency == order = "new" => ENABLED Buy
PlainCheckoutAvailable == (order = "open" /\ ~bound /\ charge = 0) => ENABLED ChoosePlain
ThrottledCanQuery ==
    (fast \in LookupStates /\ order = "open" /\ choice = "coupon" /\ charge = 0 /\ claim \in {"pending", "delivered"})
        => ENABLED QueryReceipt
NoSilentBinding == [][
    (Materialize \/ ConfirmDelivery \/ Expedite \/ ExpediteThrottled \/ ExpediteUnknown \/ FinishFast \/ QueryReceipt
        \/ WaitForSignal(TRUE, TRUE, TRUE) \/ FinishSignal) => UNCHANGED <<bound, choice, shown, charge>>
]_vars
SignalOnlyReportsDelivery == [][
    (fast = "waitSignal" /\ fast' = "idle") => (claim = "delivered" /\ wallet /\ commits = 1)
]_vars
SignalReturns == (fast = "waitSignal") ~> (fast # "waitSignal")
NoLatePriceChange == [][charge > 0 => UNCHANGED <<bound, charge, shown>>]_vars
NoLostClaim == (claim = "pending" /\ ~redisWallet) ~> (claim = "delivered")
RedisClaimResolves == (claim = "pending" /\ redisWallet) ~> (claim \in {"delivered", "expired"})
ExpiredWithoutDeliveryCannotBind == claim = "expired" => redisWallet /\ ~wallet /\ ~bound /\ commits = 0
====
