---- MODULE ManagedPreheat ----
EXTENDS Naturals
CONSTANT Total
VARIABLES mode, origin, phase, clock, published, marker, stock, sold, free, closed
vars == <<mode, origin, phase, clock, published, marker, stock, sold, free, closed>>
Init ==
  /\ mode \in {"durable", "sharded", "kafka"}
  /\ origin \in {"native", "legacy"} /\ phase = "draft" /\ clock = 0
  /\ published = FALSE /\ marker \in {"missing", "legacy"}
  /\ stock = Total /\ sold = 0 /\ free = 0 /\ closed = FALSE
Publish ==
  /\ phase = "draft" /\ origin = "native" /\ ~published /\ clock < 2 /\ marker = "missing"
  /\ published' = TRUE /\ marker' = "preheated"
  /\ UNCHANGED <<origin, phase, clock, stock, sold, free, closed>>
LoseMarker ==
  /\ marker # "missing" /\ marker' = "missing"
  /\ UNCHANGED <<origin, phase, clock, published, stock, sold, free, closed>>
Contaminate ==
  /\ published /\ phase = "draft" /\ marker' = "legacy"
  /\ UNCHANGED <<origin, phase, clock, published, stock, sold, free, closed>>
Advance ==
  /\ clock < 2 /\ clock' = clock+1
  /\ UNCHANGED <<origin, phase, published, marker, stock, sold, free, closed>>
OpenShardedBeforeCommit ==
  /\ mode \in {"sharded", "kafka"} /\ clock = 1 /\ phase = "draft" /\ published /\ ~closed
  /\ marker = "preheated" /\ stock = Total /\ sold = 0
  /\ marker' = "open"
  /\ UNCHANGED <<origin, phase, clock, published, stock, sold, free, closed>>
Activate ==
  /\ clock = 1 /\ phase = "draft" /\ published /\ ~closed
  /\ (IF mode = "durable" THEN marker \in {"missing", "preheated"} ELSE marker = "open")
  /\ stock = Total /\ sold = 0
  /\ phase' = "active" /\ marker' = "open"
  /\ UNCHANGED <<origin, clock, published, stock, sold, free, closed>>
Buy ==
  /\ phase = "active" /\ clock = 1 /\ marker = "open" /\ stock > 0
  /\ stock' = stock-1 /\ sold' = sold+1
  /\ UNCHANGED <<origin, phase, clock, published, marker, free, closed>>
BeginShardedClose ==
  /\ mode \in {"sharded", "kafka"} /\ clock = 2 /\ published /\ ~closed
  /\ marker' = "closing"
  /\ UNCHANGED <<origin, phase, clock, published, stock, sold, free, closed>>
End ==
  /\ clock = 2 /\ ~closed /\ (published \/ origin = "native")
  /\ (mode \in {"sharded", "kafka"} /\ published => marker = "closing")
  /\ closed' = TRUE /\ free' = free + stock /\ stock' = 0
  /\ phase' = IF published THEN "ended" ELSE "draft"
  /\ marker' = IF mode = "kafka" /\ published THEN "closedEpoch" ELSE marker
  /\ UNCHANGED <<origin, clock, published, sold>>
Next == /\ Publish \/ LoseMarker \/ Contaminate \/ Advance \/ OpenShardedBeforeCommit \/ Activate \/ Buy
           \/ BeginShardedClose \/ End \/ UNCHANGED vars
        /\ UNCHANGED mode
CloseKeepsEpoch == mode = "kafka" /\ phase = "ended" => marker \in {"closedEpoch","missing"}
ProvenActivation == phase = "active" => published /\ origin = "native"
DraftCannotAdmit == phase = "draft" => ~ENABLED Buy
LegacyHeld == origin = "legacy" => ~closed /\ free = 0 /\ sold = 0 /\ phase = "draft"
Conservation == free + stock + sold = Total
ReclaimedExactlyOnce == closed => clock = 2 /\ stock = 0 /\ free = Total - sold
ExpiredQuotaCanClose == clock = 2 /\ ~closed /\ (published \/ origin = "native") =>
  ENABLED (BeginShardedClose \/ End)
MissingPreheatCanOpen == clock = 1 /\ phase = "draft" /\ published /\ marker = "missing" =>
  (ENABLED Activate) <=> mode = "durable"
====
