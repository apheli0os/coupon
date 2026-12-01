---- MODULE SeckillAdmission ----
EXTENDS Naturals, FiniteSets
CONSTANTS Requests, Total
VARIABLES accepted, active, pending, orders, released, receipt, frozen,
          revision, mirror, remaining, mirrorRemaining, candidate, ledgerDraft, staged, lastReply, admitting
ledger == <<accepted, active, pending, orders, released, receipt, frozen,
          revision, mirror, remaining, mirrorRemaining, candidate, ledgerDraft, staged, lastReply>>
vars == <<ledger, admitting>>
Init ==
  /\ admitting \in BOOLEAN /\ accepted = {} /\ active = {} /\ pending = {} /\ orders = {} /\ released = {}
  /\ receipt = [k \in Requests |-> 0] /\ remaining = Total
  /\ revision = 0 /\ mirror = 0 /\ mirrorRemaining = Total
  /\ frozen = FALSE /\ candidate = 0 /\ ledgerDraft = 0 /\ staged = 0 /\ lastReply = 0
Reserve(k) ==
  /\ admitting /\ candidate = 0 /\ ~frozen /\ remaining > 0
  /\ candidate' = k /\ ledgerDraft' \in (IF k \in accepted THEN {0} ELSE {0, k})
  /\ UNCHANGED <<accepted, active, pending, orders, released, receipt, frozen, revision, mirror, remaining, mirrorRemaining, staged, lastReply>>
Project(k) ==
  /\ k = candidate /\ ledgerDraft = k /\ staged = 0
  /\ mirror = revision /\ mirrorRemaining = remaining
  /\ staged' = k /\ mirror' = revision + 1 /\ mirrorRemaining' = remaining - 1
  /\ UNCHANGED <<accepted, active, pending, orders, released, receipt, frozen, revision, remaining, candidate, ledgerDraft, lastReply>>
Commit ==
  /\ staged # 0 /\ accepted' = accepted \cup {staged} /\ active' = active \cup {staged}
  /\ pending' = pending \cup {staged}
  /\ receipt' = [receipt EXCEPT ![staged] = staged]
  /\ remaining' = remaining - 1 /\ revision' = revision + 1 /\ staged' = 0 /\ candidate' = 0 /\ ledgerDraft' = 0
  /\ UNCHANGED <<orders, released, frozen, mirror, mirrorRemaining, lastReply>>
Abort ==
  /\ candidate # 0 /\ staged' = 0 /\ candidate' = 0 /\ ledgerDraft' = 0
  /\ UNCHANGED <<accepted, active, pending, orders, released, receipt, frozen, revision, mirror, remaining, mirrorRemaining, lastReply>>
Promote ==
  /\ mirror' \in 0..mirror /\ mirrorRemaining' \in 0..Total
  /\ UNCHANGED <<accepted, active, pending, orders, released, receipt, frozen, revision, remaining, candidate, ledgerDraft, staged, lastReply>>
Freeze ==
  /\ candidate = 0 /\ (mirror # revision \/ remaining # mirrorRemaining)
  /\ frozen' = TRUE
  /\ UNCHANGED <<accepted, active, pending, orders, released, receipt, revision, mirror, remaining, mirrorRemaining, candidate, ledgerDraft, staged, lastReply>>
Repair ==
  /\ candidate = 0 /\ frozen /\ remaining + Cardinality(active) = Total
  /\ frozen' = FALSE /\ mirror' = revision /\ mirrorRemaining' = remaining
  /\ UNCHANGED <<accepted, active, pending, orders, released, receipt, revision, remaining, candidate, ledgerDraft, staged, lastReply>>
Create(k) ==
  /\ k \in pending /\ orders' = orders \cup {receipt[k]}
  /\ UNCHANGED <<accepted, active, pending, released, receipt, frozen, revision, mirror, remaining, mirrorRemaining, candidate, ledgerDraft, staged, lastReply>>
Confirm(k) ==
  /\ k \in orders /\ pending' = pending \ {k}
  /\ UNCHANGED <<accepted, active, orders, released, receipt, frozen, revision, mirror, remaining, mirrorRemaining, candidate, ledgerDraft, staged, lastReply>>
Release(k) ==
  /\ k \in active \cap orders /\ candidate = 0 /\ active' = active \ {k}
  /\ released' = released \cup {k} /\ pending' = pending \ {k}
  /\ revision' = revision + 1 /\ remaining' = remaining + 1
  /\ IF ~frozen /\ mirror = revision /\ mirrorRemaining = remaining
     THEN /\ mirror' = revision' /\ mirrorRemaining' = remaining' /\ UNCHANGED frozen
     ELSE /\ frozen' = TRUE /\ UNCHANGED <<mirror, mirrorRemaining>>
  /\ UNCHANGED <<accepted, orders, receipt, candidate, ledgerDraft, staged, lastReply>>
Replay(k) ==
  /\ k \in accepted /\ lastReply' = receipt[k]
  /\ IF candidate = k THEN candidate' = 0 ELSE UNCHANGED candidate
  /\ UNCHANGED ledgerDraft
  /\ UNCHANGED <<accepted, active, pending, orders, released, receipt, frozen, revision, mirror, remaining, mirrorRemaining, staged>>
LedgerStep ==
  \/ \E k \in Requests : Reserve(k) \/ Project(k) \/ Replay(k) \/ Create(k) \/ Confirm(k) \/ Release(k)
  \/ Commit \/ Abort \/ Promote \/ Freeze \/ Repair
Next == (LedgerStep /\ UNCHANGED admitting) \/ (admitting' = ~admitting /\ UNCHANGED ledger)
ClosedBackpressure == ~admitting => \A k \in Requests : ~ENABLED Reserve(k)
ClosedReplay == ~admitting => \A k \in accepted : ENABLED Replay(k)
Conservation == remaining + Cardinality(active) = Total /\ remaining \in 0..Total
DurableReceipt == \A k \in accepted : receipt[k] = k
Recoverable == accepted = active \cup released /\ active \cap released = {} /\ accepted \subseteq pending \cup orders
OriginalReply == lastReply = 0 \/ lastReply \in accepted
ExclusiveReservation == (staged = 0 \/ staged = candidate) /\ (candidate = 0 \/ (~frozen /\ remaining > 0))
IsolatedDraft == (ledgerDraft = 0 \/ (ledgerDraft = candidate /\ ledgerDraft \notin accepted)) /\ (staged = 0 \/ staged = ledgerDraft)
====
