---- MODULE CouponExpedite ----
EXTENDS Naturals

CONSTANTS MaxBudget, MaxWaiters

VARIABLES
  issueState,
  recoveryLeased,
  quarantined,
  clockDeferred,
  expediteLeased,
  otherLeaseActive,
  leaseOwned,
  inFlight,
  waiters,
  timedOut,
  budgetUsed,
  wallet,
  evicted,
  credited

vars == <<
  issueState,
  recoveryLeased,
  quarantined,
  clockDeferred,
  expediteLeased,
  otherLeaseActive,
  leaseOwned,
  inFlight,
  waiters,
  timedOut,
  budgetUsed,
  wallet,
  evicted,
  credited
>>

Init ==
  /\ issueState = "PENDING"
  /\ recoveryLeased = FALSE
  /\ quarantined = FALSE
  /\ clockDeferred = FALSE
  /\ expediteLeased = FALSE
  /\ otherLeaseActive = FALSE
  /\ leaseOwned = FALSE
  /\ inFlight = FALSE
  /\ waiters = 0
  /\ timedOut = FALSE
  /\ budgetUsed = 0
  /\ wallet = FALSE
  /\ evicted = FALSE
  /\ credited = 0

RecoveryLease ==
  /\ issueState = "PENDING"
  /\ ~recoveryLeased
  /\ ~expediteLeased
  /\ ~otherLeaseActive
  /\ ~clockDeferred
  /\ ~quarantined
  /\ recoveryLeased' = TRUE
  /\ UNCHANGED <<issueState, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, budgetUsed, wallet, evicted, credited>>

RecoveryExpire ==
  /\ recoveryLeased
  /\ recoveryLeased' = FALSE
  /\ UNCHANGED <<issueState, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, budgetUsed, wallet, evicted, credited>>

RecoveryQuarantine ==
  /\ recoveryLeased
  /\ issueState = "PENDING"
  /\ ~quarantined
  /\ quarantined' = TRUE
  /\ recoveryLeased' = FALSE
  /\ UNCHANGED <<issueState, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, budgetUsed, wallet, evicted, credited>>

OtherInstanceAcquire ==
  /\ issueState = "PENDING"
  /\ ~recoveryLeased
  /\ ~expediteLeased
  /\ ~otherLeaseActive
  /\ ~clockDeferred
  /\ ~quarantined
  /\ otherLeaseActive' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, leaseOwned, inFlight, waiters, timedOut, budgetUsed, wallet, evicted, credited>>

OtherInstanceRelease ==
  /\ otherLeaseActive
  /\ otherLeaseActive' = FALSE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, leaseOwned, inFlight, waiters, timedOut, budgetUsed, wallet, evicted, credited>>

ClockRollback ==
  /\ issueState = "PENDING"
  /\ ~clockDeferred
  /\ clockDeferred' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, budgetUsed, wallet, evicted, credited>>

ClockRecover ==
  /\ clockDeferred
  /\ clockDeferred' = FALSE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, budgetUsed, wallet, evicted, credited>>

ExpediteStart ==
  /\ issueState = "PENDING"
  /\ ~quarantined
  /\ ~clockDeferred
  /\ ~recoveryLeased
  /\ ~expediteLeased
  /\ ~otherLeaseActive
  /\ ~inFlight
  /\ budgetUsed < MaxBudget
  /\ inFlight' = TRUE
  /\ leaseOwned' = FALSE
  /\ waiters' = 1
  /\ budgetUsed' = budgetUsed + 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, timedOut, wallet, evicted, credited>>

ExpediteAcquireLease ==
  /\ inFlight
  /\ ~leaseOwned
  /\ issueState = "PENDING"
  /\ ~quarantined
  /\ ~clockDeferred
  /\ ~recoveryLeased
  /\ ~expediteLeased
  /\ ~otherLeaseActive
  /\ leaseOwned' = TRUE
  /\ expediteLeased' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, otherLeaseActive, inFlight, waiters, timedOut, budgetUsed, wallet, evicted, credited>>

ExpediteAcquireError ==
  /\ inFlight
  /\ ~leaseOwned
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, wallet, evicted, credited>>

ExpediteAcquireBlocked ==
  /\ inFlight
  /\ ~leaseOwned
  /\ (recoveryLeased \/ otherLeaseActive \/ clockDeferred \/ quarantined \/ issueState = "DELIVERED")
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, wallet, evicted, credited>>

ExpediteCoalesce ==
  /\ inFlight
  /\ waiters < MaxWaiters
  /\ waiters' = waiters + 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, timedOut, budgetUsed, wallet, evicted, credited>>

ExpediteReject ==
  /\ issueState = "PENDING"
  /\ budgetUsed = MaxBudget
  /\ UNCHANGED vars

ExpediteTimeout ==
  /\ inFlight
  /\ waiters > 0
  /\ waiters' = waiters - 1
  /\ timedOut' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, budgetUsed, wallet, evicted, credited>>

ExpediteMaterialize ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ issueState = "PENDING"
  /\ ~quarantined
  /\ ~wallet
  /\ wallet' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, budgetUsed, evicted, credited>>

ExpediteEvict ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ issueState = "PENDING"
  /\ ~quarantined
  /\ wallet
  /\ ~evicted
  /\ evicted' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, budgetUsed, wallet, credited>>

ExpediteConfirm ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ issueState = "PENDING"
  /\ ~quarantined
  /\ ~clockDeferred
  /\ wallet
  /\ evicted
  /\ issueState' = "DELIVERED"
  /\ credited' = credited + 1
  /\ expediteLeased' = FALSE
  /\ leaseOwned' = FALSE
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<recoveryLeased, quarantined, clockDeferred, otherLeaseActive, wallet, evicted>>

ExpediteClockDefer ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ clockDeferred
  /\ expediteLeased' = FALSE
  /\ leaseOwned' = FALSE
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, otherLeaseActive, wallet, evicted, credited>>

ExpediteConflict ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ issueState = "PENDING"
  /\ quarantined' = TRUE
  /\ expediteLeased' = FALSE
  /\ leaseOwned' = FALSE
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, clockDeferred, otherLeaseActive, wallet, evicted, credited>>

ExpediteFailRelease ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ expediteLeased' = FALSE
  /\ leaseOwned' = FALSE
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, otherLeaseActive, wallet, evicted, credited>>

ExpediteFailKeepLease ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ leaseOwned' = FALSE
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, wallet, evicted, credited>>

ExpediteLeaseExpire ==
  /\ expediteLeased
  /\ ~inFlight
  /\ expediteLeased' = FALSE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, budgetUsed, wallet, evicted, credited>>

ExpediteFinishAfterExternal ==
  /\ inFlight
  /\ issueState = "DELIVERED"
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ leaseOwned' = FALSE
  /\ expediteLeased' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, otherLeaseActive, wallet, evicted, credited>>

KafkaMaterialize ==
  /\ ~wallet
  /\ wallet' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, budgetUsed, evicted, credited>>

KafkaEvict ==
  /\ wallet
  /\ ~evicted
  /\ evicted' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, budgetUsed, wallet, credited>>

KafkaConfirm ==
  /\ issueState = "PENDING"
  /\ ~clockDeferred
  /\ ~quarantined
  /\ wallet
  /\ evicted
  /\ issueState' = "DELIVERED"
  /\ credited' = credited + 1
  /\ recoveryLeased' = FALSE
  /\ expediteLeased' = FALSE
  /\ otherLeaseActive' = FALSE
  /\ leaseOwned' = FALSE
  /\ UNCHANGED <<quarantined, clockDeferred, inFlight, waiters, timedOut, budgetUsed, wallet, evicted>>

KafkaReplayAfterDelivered ==
  /\ issueState = "DELIVERED"
  /\ wallet
  /\ evicted
  /\ UNCHANGED vars

Next ==
  \/ RecoveryLease
  \/ RecoveryExpire
  \/ RecoveryQuarantine
  \/ OtherInstanceAcquire
  \/ OtherInstanceRelease
  \/ ClockRollback
  \/ ClockRecover
  \/ ExpediteStart
  \/ ExpediteAcquireLease
  \/ ExpediteAcquireError
  \/ ExpediteAcquireBlocked
  \/ ExpediteCoalesce
  \/ ExpediteReject
  \/ ExpediteTimeout
  \/ ExpediteMaterialize
  \/ ExpediteEvict
  \/ ExpediteConfirm
  \/ ExpediteClockDefer
  \/ ExpediteConflict
  \/ ExpediteFailRelease
  \/ ExpediteFailKeepLease
  \/ ExpediteLeaseExpire
  \/ ExpediteFinishAfterExternal
  \/ KafkaMaterialize
  \/ KafkaEvict
  \/ KafkaConfirm
  \/ KafkaReplayAfterDelivered

Spec == Init /\ [][Next]_vars

TypeOk ==
  /\ issueState \in {"PENDING", "DELIVERED"}
  /\ recoveryLeased \in BOOLEAN
  /\ quarantined \in BOOLEAN
  /\ clockDeferred \in BOOLEAN
  /\ expediteLeased \in BOOLEAN
  /\ otherLeaseActive \in BOOLEAN
  /\ leaseOwned \in BOOLEAN
  /\ inFlight \in BOOLEAN
  /\ waiters \in 0..MaxWaiters
  /\ timedOut \in BOOLEAN
  /\ budgetUsed \in 0..MaxBudget
  /\ wallet \in BOOLEAN
  /\ evicted \in BOOLEAN
  /\ credited \in 0..2

DeliveredAtMostOnce == credited <= 1

DeliveredMatchesState == (issueState = "DELIVERED") = (credited = 1)

DeliveredImpliesMaterialized == (issueState = "DELIVERED") => (wallet /\ evicted)

NoLeaseOverlap ==
  /\ ~(recoveryLeased /\ expediteLeased)
  /\ ~(recoveryLeased /\ otherLeaseActive)
  /\ ~(expediteLeased /\ otherLeaseActive)

LeaseOwnedImpliesHeld ==
  leaseOwned => (inFlight /\ expediteLeased /\ ~otherLeaseActive /\ ~recoveryLeased)

TimeoutKeepsInFlight == timedOut => inFlight

BudgetBounded == budgetUsed <= MaxBudget

BudgetMatchesInFlight == budgetUsed = IF inFlight THEN 1 ELSE 0

QuarantineBlocksExpedite == quarantined => ~leaseOwned

QuarantineBlocksActiveLease ==
  quarantined => ~(expediteLeased \/ otherLeaseActive \/ recoveryLeased)

QuarantinePreservedWhilePending == [][(quarantined /\ issueState' = "PENDING") => quarantined']_vars

AcquireErrorNeverReleases ==
  [][((inFlight /\ ~inFlight' /\ ~leaseOwned /\ issueState' = "PENDING")
      => (expediteLeased' = expediteLeased
          /\ otherLeaseActive' = otherLeaseActive
          /\ recoveryLeased' = recoveryLeased))]_vars
====
