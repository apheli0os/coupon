---- MODULE TemplateBloomWarmup ----
EXTENDS Naturals, FiniteSets

Ids == {1, 2, 3}
Chunks == <<{1, 2}, {3}>>
NewId == 4
VARIABLES phase, remote, covered, skipped, submitted, update, invalid
vars == <<phase, remote, covered, skipped, submitted, update, invalid>>

Init == /\ phase \in {"deferred", "warming"}
        /\ remote \in SUBSET Ids
        /\ covered = {} /\ skipped = {} /\ submitted = {}
        /\ update = "none" /\ invalid = FALSE
Request == /\ phase = "deferred"
           /\ phase' \in {"warming", "bypass"}
           /\ UNCHANGED <<remote, covered, skipped, submitted, update, invalid>>
Work == IF covered = {} THEN Chunks[1] ELSE Chunks[2]
Warm == /\ phase = "warming" /\ covered # Ids
        /\ IF Work \subseteq remote THEN
              /\ skipped' = skipped \cup Work
              /\ UNCHANGED <<submitted, remote>>
           ELSE
              /\ submitted' = submitted \cup Work
              /\ remote' = remote \cup Work
              /\ UNCHANGED skipped
        /\ covered' = covered \cup Work
        /\ UNCHANGED <<phase, update, invalid>>
Add == /\ update = "none" /\ phase # "bypass"
       /\ update' = "ok" /\ remote' = remote \cup {NewId}
       /\ UNCHANGED <<phase, covered, skipped, submitted, invalid>>
AddFailure == /\ update = "none" /\ phase # "bypass"
              /\ update' = "failed" /\ invalid' = TRUE
              /\ phase' = IF phase = "ready" THEN "bypass" ELSE phase
              /\ UNCHANGED <<remote, covered, skipped, submitted>>
Abort == /\ phase = "warming" /\ phase' = "bypass"
         /\ UNCHANGED <<remote, covered, skipped, submitted, update, invalid>>
Publish == /\ phase = "warming" /\ covered = Ids
           /\ phase' = IF invalid THEN "bypass" ELSE "ready"
           /\ UNCHANGED <<remote, covered, skipped, submitted, update, invalid>>
Evict == /\ phase = "ready" /\ phase' = "bypass" /\ remote' = {}
         /\ UNCHANGED <<covered, skipped, submitted, update, invalid>>
Next == Request \/ Warm \/ Add \/ AddFailure \/ Abort \/ Publish \/ Evict
Spec == Init /\ [][Next]_vars /\ WF_vars(Warm \/ Publish)

Pass(i) == phase # "ready" \/ i \in covered \/ i \in remote
NoPrematurePublication == phase = "ready" => covered = Ids /\ ~invalid
KnownIdsPass == \A i \in Ids : Pass(i)
CompleteBatchesOnly == phase = "warming" => skipped \subseteq remote
BoundedWrites == /\ skipped \cap submitted = {}
                 /\ skipped \cup submitted = covered
                 /\ Cardinality(submitted) <= Cardinality(Ids)
FailedOpen == invalid => phase # "ready"
CommittedAddPreserved == update = "ok" => Pass(NewId)
EventuallyFinishes == phase = "warming" ~> phase # "warming"
DeferredHasNoWarmupWrites == phase = "deferred" => submitted = {} /\ covered = {}
====
