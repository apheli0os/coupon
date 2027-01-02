---- MODULE CouponBindingGuard ----
EXTENDS TLC

VARIABLES response, order, bound, result, compensation, locked
vars == <<response, order, bound, result, compensation, locked>>

Init ==
  /\ response \in {"valid", "wrongCoupon", "missingCoupon", "wrongPrice", "unverifiedReplay"}
  /\ order = "pending"
  /\ bound = IF response = "unverifiedReplay" THEN "same" ELSE "none"
  /\ result = "waiting"
  /\ compensation = "none"
  /\ locked = TRUE

CanBind == order = "pending" /\ bound = "none"
KnownIdentity == response \in {"valid", "wrongPrice"}
Terminal == order \in {"paid", "cancelled"}
CanRelease ==
  /\ KnownIdentity
  /\ bound # "same"
  /\ bound = "different" \/ Terminal \/ (response = "valid" /\ order = "charged")

ConcurrentBind ==
  /\ CanBind
  /\ bound' \in {"same", "different"}
  /\ UNCHANGED <<response, order, result, compensation, locked>>

CompleteRequest ==
  /\ result = "waiting"
  /\ IF response = "unverifiedReplay"
     THEN /\ result' = "unknown"
          /\ UNCHANGED <<bound, compensation>>
     ELSE IF response = "valid" /\ CanBind
     THEN /\ result' = "applied"
          /\ bound' = "same"
          /\ UNCHANGED compensation
     ELSE /\ result' = IF response = "valid" /\ bound = "same" THEN "replayed" ELSE "rejected"
          /\ compensation' = IF CanRelease THEN "queued" ELSE "none"
          /\ UNCHANGED bound
  /\ UNCHANGED <<response, order, locked>>

DeliverUnlock ==
  /\ compensation = "queued"
  /\ compensation' = "sent"
  /\ locked' = FALSE
  /\ UNCHANGED <<response, order, bound, result>>

ChangeStatus ==
  /\ CASE order = "pending" -> order' \in {"charged", "cancelled", "expired"}
       [] order = "expired" -> order' = "cancelled"
       [] order = "charged" -> order' \in {"paid", "cancelled"}
       [] OTHER -> FALSE
  /\ UNCHANGED <<response, bound, result, compensation, locked>>

Next == ConcurrentBind \/ CompleteRequest \/ DeliverUnlock \/ ChangeStatus
Spec == Init /\ [][Next]_vars /\ WF_vars(CompleteRequest) /\ WF_vars(DeliverUnlock)
NoNewBindingAfterDeadlineOrCharge ==
  [][(bound = "none" /\ bound' # "none") => order = "pending"]_vars
GuardedMissProtectsReservation ==
  [][(order = "expired" /\ result = "waiting" /\ bound = "none" /\ CompleteRequest)
     => (bound' = "none" /\ locked' /\ compensation' = "none")]_vars
SuccessRequiresExactReply == result \in {"applied", "replayed"} => response = "valid" /\ bound = "same"
NeverReleaseForeignReply == ~KnownIdentity => compensation = "none"
NoUnlockBeforeFinalDecision == compensation # "none" => ~CanBind /\ bound # "same"
PreserveSameCoupon == bound = "same" => locked
NoSyntheticReceipt == response = "unverifiedReplay" => result \in {"waiting", "unknown"}
DirectBindMatchesGuardedDecision ==
  (result = "applied") => (response = "valid" /\ bound = "same" /\ locked)
FinishRequest == <> (result # "waiting" /\ compensation # "queued")
====
