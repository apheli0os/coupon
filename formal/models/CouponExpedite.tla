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
  waitDeferred,
  budgetUsed,
  wallet,
  evicted,
  credited,
  lastRejection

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
  waitDeferred,
  budgetUsed,
  wallet,
  evicted,
  credited,
  lastRejection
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
  /\ waitDeferred = FALSE
  /\ budgetUsed = 0
  /\ wallet = FALSE
  /\ evicted = FALSE
  /\ credited = 0
  /\ lastRejection = "NONE"

RecoveryLease ==
  /\ issueState = "PENDING"
  /\ ~recoveryLeased
  /\ ~expediteLeased
  /\ ~otherLeaseActive
  /\ ~clockDeferred
  /\ ~quarantined
  /\ recoveryLeased' = TRUE
  /\ UNCHANGED <<issueState, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

RecoveryExpire ==
  /\ recoveryLeased
  /\ recoveryLeased' = FALSE
  /\ UNCHANGED <<issueState, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

RecoveryQuarantine ==
  /\ recoveryLeased
  /\ issueState = "PENDING"
  /\ ~quarantined
  /\ quarantined' = TRUE
  /\ recoveryLeased' = FALSE
  /\ UNCHANGED <<issueState, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

OtherInstanceAcquire ==
  /\ issueState = "PENDING"
  /\ ~recoveryLeased
  /\ ~expediteLeased
  /\ ~otherLeaseActive
  /\ ~clockDeferred
  /\ ~quarantined
  /\ otherLeaseActive' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

OtherInstanceRelease ==
  /\ otherLeaseActive
  /\ otherLeaseActive' = FALSE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

ClockRollback ==
  /\ issueState = "PENDING"
  /\ ~clockDeferred
  /\ clockDeferred' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

ClockRecover ==
  /\ clockDeferred
  /\ clockDeferred' = FALSE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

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
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, timedOut, waitDeferred, wallet, evicted, credited, lastRejection>>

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
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, otherLeaseActive, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

ExpediteAcquireError ==
  /\ inFlight
  /\ ~leaseOwned
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ waitDeferred' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, wallet, evicted, credited, lastRejection>>

ExpediteAcquireBlocked ==
  /\ inFlight
  /\ ~leaseOwned
  /\ (recoveryLeased \/ otherLeaseActive \/ clockDeferred \/ quarantined \/ issueState = "DELIVERED")
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ waitDeferred' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, wallet, evicted, credited, lastRejection>>

ExpediteCoalesce ==
  /\ inFlight
  /\ waiters < MaxWaiters
  /\ waiters' = waiters + 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

ExpediteRejectEntryPermit ==
  /\ lastRejection' = "ENTRY_PERMIT"
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited>>

ReadOnlyFallback ==
  /\ lastRejection' = IF issueState = "DELIVERED" THEN "READ_HIT" ELSE "READ_PENDING"
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited>>

QueuePending(preferReceipt, enabled, full) ==
  /\ preferReceipt /\ enabled /\ full
  /\ issueState = "PENDING"
  /\ ~quarantined /\ ~clockDeferred /\ ~recoveryLeased /\ ~inFlight
  /\ lastRejection' = "QUEUE_PENDING"
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive,
                 leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited>>

ExpediteRejectWorkerQueue ==
  /\ issueState = "PENDING"
  /\ budgetUsed = MaxBudget
  /\ lastRejection' = "WORKER_QUEUE"
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited>>

ExpediteTimeout ==
  /\ inFlight
  /\ waiters > 0
  /\ waiters' = waiters - 1
  /\ timedOut' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

ExpediteWaitDefer ==
  /\ inFlight
  /\ waiters > 0
  /\ waiters' = waiters - 1
  /\ waitDeferred' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, timedOut, budgetUsed, wallet, evicted, credited, lastRejection>>

ExpediteMaterialize ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ issueState = "PENDING"
  /\ ~quarantined
  /\ ~wallet
  /\ wallet' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, evicted, credited, lastRejection>>

ExpediteEvict ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ issueState = "PENDING"
  /\ ~quarantined
  /\ wallet
  /\ ~evicted
  /\ evicted' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, credited, lastRejection>>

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
  /\ waitDeferred' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<recoveryLeased, quarantined, clockDeferred, otherLeaseActive, wallet, evicted, lastRejection>>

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
  /\ waitDeferred' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, otherLeaseActive, wallet, evicted, credited, lastRejection>>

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
  /\ waitDeferred' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, clockDeferred, otherLeaseActive, wallet, evicted, credited, lastRejection>>

ExpediteFailRelease ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ expediteLeased' = FALSE
  /\ leaseOwned' = FALSE
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ waitDeferred' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, otherLeaseActive, wallet, evicted, credited, lastRejection>>

ExpediteFailKeepLease ==
  /\ inFlight
  /\ leaseOwned
  /\ expediteLeased
  /\ leaseOwned' = FALSE
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ waitDeferred' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, wallet, evicted, credited, lastRejection>>

ExpediteLeaseExpire ==
  /\ expediteLeased
  /\ ~inFlight
  /\ expediteLeased' = FALSE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, credited, lastRejection>>

ExpediteFinishAfterExternal ==
  /\ inFlight
  /\ issueState = "DELIVERED"
  /\ inFlight' = FALSE
  /\ waiters' = 0
  /\ timedOut' = FALSE
  /\ waitDeferred' = FALSE
  /\ leaseOwned' = FALSE
  /\ expediteLeased' = FALSE
  /\ budgetUsed' = budgetUsed - 1
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, otherLeaseActive, wallet, evicted, credited, lastRejection>>

KafkaMaterialize ==
  /\ ~wallet
  /\ wallet' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, evicted, credited, lastRejection>>

KafkaEvict ==
  /\ wallet
  /\ ~evicted
  /\ evicted' = TRUE
  /\ UNCHANGED <<issueState, recoveryLeased, quarantined, clockDeferred, expediteLeased, otherLeaseActive, leaseOwned, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, credited, lastRejection>>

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
  /\ UNCHANGED <<quarantined, clockDeferred, inFlight, waiters, timedOut, waitDeferred, budgetUsed, wallet, evicted, lastRejection>>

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
  \/ ExpediteRejectEntryPermit
  \/ ReadOnlyFallback
  \/ \E prefer, enabled, full \in BOOLEAN : QueuePending(prefer, enabled, full)
  \/ ExpediteRejectWorkerQueue
  \/ ExpediteTimeout
  \/ ExpediteWaitDefer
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
  /\ waitDeferred \in BOOLEAN
  /\ budgetUsed \in 0..MaxBudget
  /\ wallet \in BOOLEAN
  /\ evicted \in BOOLEAN
  /\ credited \in 0..2
  /\ lastRejection \in {"NONE", "ENTRY_PERMIT", "WORKER_QUEUE", "READ_HIT", "READ_PENDING", "QUEUE_PENDING"}

DeliveredAtMostOnce == credited <= 1

DeliveredMatchesState == (issueState = "DELIVERED") = (credited = 1)

DeliveredImpliesMaterialized == (issueState = "DELIVERED") => (wallet /\ evicted)
ReceiptHitRequiresCredit == issueState = "DELIVERED" => (credited = 1 /\ ~ENABLED ExpediteStart)
ReadHitIsCommitted == lastRejection = "READ_HIT" => (credited = 1 /\ wallet /\ evicted)
LookupCannotIssue == [][(ReadOnlyFallback \/ QueuePending(TRUE, TRUE, TRUE)) => UNCHANGED <<wallet, credited, issueState, budgetUsed, inFlight, expediteLeased, recoveryLeased>>]_vars

NoLeaseOverlap ==
  /\ ~(recoveryLeased /\ expediteLeased)
  /\ ~(recoveryLeased /\ otherLeaseActive)
  /\ ~(expediteLeased /\ otherLeaseActive)

LeaseOwnedImpliesHeld ==
  leaseOwned => (inFlight /\ expediteLeased /\ ~otherLeaseActive /\ ~recoveryLeased)

TimeoutKeepsInFlight == timedOut => inFlight

WaitDeferKeepsInFlight == waitDeferred => inFlight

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

RejectionPreservesIssueAndBudget ==
  [][((lastRejection' # lastRejection) /\ (lastRejection' \in {"ENTRY_PERMIT", "WORKER_QUEUE"}))
      => (credited' = credited
          /\ budgetUsed' = budgetUsed
          /\ issueState' = issueState
          /\ inFlight' = inFlight
          /\ leaseOwned' = leaseOwned)]_vars

WaitDeferPreservesWorkAndBudget ==
  [][(waitDeferred' /\ ~waitDeferred)
      => (inFlight'
          /\ budgetUsed' = budgetUsed
          /\ issueState' = issueState
          /\ credited' = credited
          /\ timedOut' = timedOut)]_vars
====
