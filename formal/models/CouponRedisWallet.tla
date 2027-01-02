---- MODULE CouponRedisWallet ----
EXTENDS Naturals, FiniteSets, Sequences

VARIABLES ids, state, remaining, phase, trusted, async, enqueued, ready, handoff
walletVars == <<ids, state, remaining, phase, trusted, async, enqueued, ready>>
vars == <<ids, state, remaining, phase, trusted, async, enqueued, ready, handoff>>

Keys == 1..4
Quota == 3
Limit == 2
Watched == 1
Buyer(k) == IF k < 4 THEN 1 ELSE 2
Funded(sequence) == {k \in Keys : sequence[k] # 0}
Owned(sequence, b) == {k \in Funded(sequence) : Buyer(k) = b}
Queued == {"fresh", "due", "elapsedFresh", "elapsedDue"}
Committed == {"wallet", "used"}

Init ==
  /\ ids = [k \in Keys |-> 0]
  /\ state = [k \in Keys |-> "empty"]
  /\ remaining = Quota /\ phase = "draft" /\ trusted = TRUE
  /\ async \in BOOLEAN /\ enqueued = {}
  /\ ready = ~async
  /\ handoff = "waiting"

Allocate(sequence, k) ==
  IF phase = "open" /\ trusted /\ sequence[k] = 0
      /\ Cardinality(Funded(sequence)) < Quota
      /\ Cardinality(Owned(sequence, Buyer(k))) < Limit
  THEN [sequence EXCEPT ![k] = Cardinality(Funded(sequence)) + 1]
  ELSE sequence

QueueOf(k, hot) == IF hot THEN Buyer(k) % 2 ELSE 0
LaneRaces ==
  \A a,b \in Keys :
    LET first == Allocate(ids, a)
        after == Allocate(first, b)
        added == Funded(after) \ Funded(ids)
    IN /\ Cardinality(added) <= remaining
       /\ (remaining = 1 /\ first # ids => after = first)
       /\ (QueueOf(a, FALSE) # QueueOf(a, TRUE) => Allocate(first, a) = first)
       /\ \A k \in Funded(first) : after[k] = first[k]

Batch(a, b) ==
  LET after == Allocate(Allocate(ids, a), b)
      added == Funded(after) \ Funded(ids)
  IN /\ ids' = after
     /\ state' = [k \in Keys |-> IF k \in added THEN "fresh" ELSE state[k]]
     /\ remaining' = remaining - Cardinality(added)
     /\ UNCHANGED <<phase, trusted>>

Publish ==
  /\ phase = "draft" /\ trusted /\ phase' = "preheated"
  /\ UNCHANGED <<ids, state, remaining, trusted>>

Activate ==
  /\ phase = "preheated" /\ phase' = "open"
  /\ UNCHANGED <<ids, state, remaining, trusted>>

Close ==
  /\ phase' = "closed"
  /\ UNCHANGED <<ids, state, remaining, trusted>>

Move(k, destination) ==
  /\ state' = [state EXCEPT ![k] = destination]
  /\ UNCHANGED <<ids, remaining, phase, trusted>>

Schedule(k) ==
  /\ state[k] \in {"fresh", "elapsedFresh"}
  /\ Move(k, IF state[k] = "fresh" THEN "due" ELSE "elapsedDue")
  /\ UNCHANGED <<async, enqueued, ready>>

ReachDeadline(k) ==
  /\ state[k] \in {"fresh", "due"}
  /\ Move(k, IF state[k] = "fresh" THEN "elapsedFresh" ELSE "elapsedDue")

InsertResult(writes, affected) ==
  IF affected = Cardinality(writes) /\ (\A k \in writes : state[k] \in {"fresh", "due"})
  THEN [k \in Keys |-> IF k \in writes THEN "wallet" ELSE state[k]]
  ELSE state

Persist(S, skipLookup) ==
  LET existing == {k \in (S \ skipLookup) : state[k] \in Committed}
      writes == S \ existing
      missing == {k \in writes : state[k] \in {"fresh", "due"}}
  IN /\ S \subseteq Funded(ids)
     /\ \/ state' = InsertResult(writes, Cardinality(missing))
        \/ /\ missing # writes
           /\ state' = InsertResult(missing, Cardinality(missing))
     /\ UNCHANGED <<ids, remaining, phase, trusted>>

Recover(k) ==
  \/ /\ state[k] = "due" /\ Persist({k}, {})
  \/ /\ state[k] = "elapsedDue" /\ Move(k, "exception")

Expedite(k) == Persist({k}, {k})
Use(k) == /\ state[k] = "wallet" /\ Move(k, "used")

IdentityChange(kept) ==
  /\ trusted /\ kept \subseteq {k \in Keys : state[k] \in Queued}
  /\ trusted' = FALSE
  /\ state' = [k \in Keys |-> IF state[k] \in Queued /\ k \notin kept THEN "lost" ELSE state[k]]
  /\ UNCHANGED <<ids, remaining, phase>>

WalletStep ==
  \/ \E a,b \in Keys : Batch(a,b) \/ (~async /\ (\E direct \in SUBSET {a,b} : Persist({a,b}, direct)))
  \/ \E k \in Keys : Schedule(k) \/ ReachDeadline(k) \/ Expedite(k) \/ Use(k)
  \/ Publish \/ Activate \/ Close
  \/ \E kept \in SUBSET Keys : IdentityChange(kept)

AssignPartitions ==
  /\ ~ready /\ ready' = TRUE
  /\ UNCHANGED <<ids, state, remaining, phase, trusted, async, enqueued>>

Send(k) ==
  /\ async /\ state[k] \in Queued
  /\ (ready \/ state[k] \in {"fresh", "elapsedFresh"})
  /\ enqueued' = enqueued \cup {k}
  /\ UNCHANGED <<ids, state, remaining, phase, trusted, async, ready>>

Deliverable(S) == {k \in S : state[k] \in {"fresh", "due"}}

Consume(S) ==
  /\ async /\ ready /\ S \subseteq enqueued
  /\ Persist(Deliverable(S), S)
  /\ UNCHANGED <<async, enqueued, ready>>

Poll ==
  \/ \E k \in enqueued : Consume({k})
  \/ \E a,b \in enqueued : a < b /\ Consume({a,b})

ResolveDue(k) ==
  /\ ready /\ (~async \/ k \in enqueued)
  /\ Recover(k)
  /\ UNCHANGED <<async, enqueued, ready>>

WalletNext ==
  \/ AssignPartitions
  \/ /\ WalletStep /\ UNCHANGED <<async, enqueued, ready>>
  \/ \E k \in Keys : Send(k) \/ ResolveDue(k)
  \/ Poll

NotifyWaiter ==
  /\ state[Watched] \in Committed
  /\ handoff = "waiting"
  /\ handoff' \in {"notified", "missed"}
  /\ UNCHANGED walletVars

ClearPending ==
  /\ handoff \in {"notified", "missed"}
  /\ handoff' = "cleared"
  /\ UNCHANGED walletVars

ReplayBeforeCleanup ==
  /\ handoff \in {"notified", "missed"}
  /\ Persist({Watched}, {Watched})
  /\ handoff' = "waiting"
  /\ UNCHANGED <<async, enqueued, ready>>

Next ==
  \/ WalletNext /\ UNCHANGED handoff
  \/ NotifyWaiter \/ ClearPending \/ ReplayBeforeCleanup

Spec == Init /\ [][Next]_vars /\ WF_walletVars(AssignPartitions)
        /\ (\A k \in Keys : WF_walletVars(Schedule(k)) /\ WF_walletVars(Send(k)) /\ WF_walletVars(ResolveDue(k)))

Reply(k, buyer) ==
  IF buyer # Buyer(k) THEN [id |-> 0, status |-> "unknown"]
  ELSE CASE state[k] \in Committed -> [id |-> ids[k], status |-> "delivered"]
         [] state[k] = "exception" -> [id |-> ids[k], status |-> "expired"]
         [] state[k] \in Queued -> [id |-> ids[k], status |-> "pending"]
         [] OTHER -> [id |-> 0, status |-> "unknown"]

Accounting ==
  /\ enqueued \subseteq Funded(ids)
  /\ (~async => enqueued = {})
  /\ remaining + Cardinality(Funded(ids)) = Quota
  /\ Cardinality({ids[k] : k \in Funded(ids)}) = Cardinality(Funded(ids))
  /\ \A b \in 1..2 : Cardinality(Owned(ids, b)) <= Limit
  /\ Funded(ids) = {k \in Keys : state[k] # "empty"}

StrictBatch ==
  \A a,b \in Keys :
    LET S == {a,b}
    IN /\ InsertResult(S, Cardinality(S) - 1) = state
       /\ ((state[a] \notin {"fresh", "due"} \/ state[b] \notin {"fresh", "due"})
           => InsertResult(S, Cardinality(S)) = state)

PollBatchIsolation ==
  \A a,b \in enqueued :
    LET writes == Deliverable({a,b})
        committed == InsertResult(writes, Cardinality(writes))
    IN /\ \A k \in writes : committed[k] = "wallet" /\ ids[k] # 0
       /\ \A k \in (Keys \ writes) : committed[k] = state[k]

ReceiptIntegrity ==
  \A k \in Keys, buyer \in 1..2 :
    LET receipt == Reply(k, buyer)
    IN /\ (receipt.status = "delivered" <=> buyer = Buyer(k) /\ state[k] \in Committed)
       /\ (receipt.status = "expired" => buyer = Buyer(k) /\ state[k] = "exception")
       /\ (receipt.id # 0 => buyer = Buyer(k) /\ receipt.id = ids[k])

PostCommitOnly == [][
  handoff' # handoff =>
    /\ UNCHANGED walletVars
    /\ state[Watched] \in Committed
    /\ Reply(Watched, Buyer(Watched)).status = "delivered"
    /\ Reply(Watched, Buyer(Watched)).id = ids[Watched]
    /\ ids[Watched] # 0
    /\ (handoff' = "cleared" => handoff \in {"notified", "missed"})
]_vars

AllocationUsesCurrentQuota == [][
  LET added == Funded(ids') \ Funded(ids)
  IN /\ remaining' + Cardinality(added) = remaining
     /\ \A k \in added :
         /\ phase = "open" /\ trusted /\ remaining > 0
         /\ Cardinality(Owned(ids, Buyer(k))) < Limit
         /\ state[k] = "empty" /\ state'[k] = "fresh"
]_vars

CommitIsPermanent == [][
  /\ \A k \in Funded(ids) : ids'[k] = ids[k]
  /\ \A k \in Keys :
      /\ (state[k] \in Committed => state'[k] \in Committed)
      /\ (state[k] = "used" => state'[k] = "used")
      /\ (state'[k] = "wallet" /\ state[k] # "wallet" => state[k] \in {"fresh", "due"})
      /\ (state[k] = "exception" => state'[k] = "exception")
  /\ ((~trusted \/ phase # "open") => ids' = ids)
]_vars

PartitionHandoff == [][
  enqueued' # enqueued =>
    /\ UNCHANGED <<ids, state, remaining, phase, trusted, ready>>
    /\ (~ready => \A k \in enqueued' \ enqueued : state[k] \notin {"due", "elapsedDue"})
    /\ \A k \in enqueued' \ enqueued : state[k] \in Queued /\ ids[k] # 0
]_vars

RecoveryRespectsTime == [][
  \A k \in Keys : Recover(k) => state[k] \in {"due", "elapsedDue"}
]_vars

WalletConcurrencyPreservesDelivery ==
  \A k \in enqueued : ids[k] # 0 /\ state[k] \in (Queued \cup Committed \cup {"lost", "exception"})

RetainedGrantsRecover ==
  \A k \in Keys : (state[k] \in Queued) ~> (state[k] \in (Committed \cup {"lost", "exception"}))
====
