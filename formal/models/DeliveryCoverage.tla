---- MODULE DeliveryCoverage ----
EXTENDS Naturals, FiniteSets

Stages == {"orders", "sales"}
SalesPolicies == {"enforce", "observe"}
Lanes == {"primary", "peer"}
States == {"unknown", "partial", "old", "ready"}
VARIABLES peerEnabled, salesPolicy, evidence, streak, fresh, inserted, contributions, acknowledged,
          soldCount, entryBatches, batchOutcome
vars == <<peerEnabled, salesPolicy, evidence, streak, fresh, inserted, contributions, acknowledged,
          soldCount, entryBatches, batchOutcome>>
Enabled == IF peerEnabled THEN Lanes ELSE {"primary"}
GatedStages == IF salesPolicy = "enforce" THEN Stages ELSE {"orders"}
Healthy(view) == \A stage \in GatedStages : \E lane \in Enabled : view[stage][lane] = "ready"
Covered(view) == \A stage \in GatedStages : \E lane \in Enabled : view[stage][lane] \in {"ready", "old"}
Rank(s) == CASE s = "ready" -> 3 [] s = "old" -> 2 [] s = "partial" -> 1 [] OTHER -> 0
Best(stage) ==
    CHOOSE l \in Enabled : \A k \in Enabled : Rank(evidence[stage][l]) >= Rank(evidence[stage][k])
BestPreservesCoverage ==
    /\ Covered(evidence) = (\A s \in GatedStages : evidence[s][Best(s)] \in {"ready", "old"})
    /\ Healthy(evidence) = (\A s \in GatedStages : evidence[s][Best(s)] = "ready")
MayCheckHardAge == fresh /\ Covered(evidence) /\ ~Healthy(evidence)
NoProbeWithoutCoverage ==
    \A stage \in GatedStages :
        (\A lane \in Enabled : evidence[stage][lane] \in {"unknown", "partial"}) => ~MayCheckHardAge
Allowed == fresh /\ streak = 3
DeadlineFailureClosesGate == ~fresh => ~Allowed /\ ~MayCheckHardAge
MissingStage(s) == \A lane \in Enabled : evidence[s][lane] # "ready"
AdmissionReason ==
    IF ~fresh THEN "stale"
    ELSE IF MissingStage("orders") THEN "orders"
    ELSE IF salesPolicy = "enforce" /\ MissingStage("sales") THEN "sales"
    ELSE IF streak < 3 THEN "recovering"
    ELSE "open"
ReasonMatchesGate ==
    /\ (AdmissionReason = "open") = Allowed
    /\ (AdmissionReason = "recovering" => fresh /\ Healthy(evidence) /\ streak < 3)
    /\ (AdmissionReason = "sales" => salesPolicy = "enforce" /\ ~MissingStage("orders") /\ MissingStage("sales"))
Workers == {<<2, 4>>, <<3, 3>>, <<4, 2>>}
BalancedAssignmentUsesEveryReplica ==
    \A topology \in Workers :
        LET replicas == topology[1]
            concurrency == topology[2]
        IN /\ replicas * concurrency >= 8
           /\ (replicas - 1) * concurrency < 8
CompatibilityPartitions == 0..7
CompatibilityWorkers == {1, 2, 4, 8}
CompatibilityAssigned(workers, member) == {p \in CompatibilityPartitions : p \div (8 \div workers) = member}
CompatibilityUniquePartitionCoverage ==
    \A workers \in CompatibilityWorkers :
        LET members == 0..(workers - 1)
        IN /\ UNION {CompatibilityAssigned(workers, m) : m \in members} = CompatibilityPartitions
           /\ \A p \in CompatibilityPartitions :
                  Cardinality({m \in members : p \in CompatibilityAssigned(workers, m)}) = 1
           /\ \A m \in members : Cardinality(CompatibilityAssigned(workers, m)) * workers = 8
ASSUME CompatibilityUniquePartitionCoverage
Init ==
    /\ peerEnabled \in BOOLEAN
    /\ salesPolicy \in SalesPolicies
    /\ evidence = [s \in Stages |-> [l \in Lanes |-> "unknown"]]
    /\ streak = 0 /\ fresh = FALSE
    /\ inserted = {} /\ contributions = {} /\ acknowledged = FALSE
    /\ soldCount = 0 /\ entryBatches = 0 /\ batchOutcome = "idle"

Observe(stage, lane, state, continuous) ==
    LET next == [evidence EXCEPT ![stage][lane] = state]
    IN /\ lane \in Enabled
       /\ evidence' = next
       /\ IF salesPolicy = "observe" /\ stage = "sales"
          THEN UNCHANGED <<streak, fresh>>
          ELSE /\ fresh' = TRUE
               /\ streak' = IF ~Healthy(next) THEN 0 ELSE IF ~fresh \/ ~continuous THEN 1 ELSE IF streak = 3 THEN 3 ELSE streak + 1
       /\ UNCHANGED <<peerEnabled, salesPolicy, inserted, contributions, acknowledged, soldCount, entryBatches, batchOutcome>>

Expire ==
    /\ fresh /\ fresh' = FALSE
    /\ UNCHANGED <<peerEnabled, salesPolicy, evidence, streak, inserted, contributions, acknowledged, soldCount, entryBatches, batchOutcome>>

Create(lane) ==
    /\ lane \in Enabled /\ evidence["orders"][lane] = "ready"
    /\ inserted' = inserted \cup {"order"}
    /\ UNCHANGED <<peerEnabled, salesPolicy, evidence, streak, fresh, contributions, acknowledged, soldCount, entryBatches, batchOutcome>>

Confirm(lane) ==
    /\ lane \in Enabled /\ evidence["sales"][lane] = "ready"
    /\ "order" \in inserted
    /\ contributions' = contributions \cup {"order"} /\ acknowledged' = TRUE
    /\ soldCount' = IF "order" \in contributions THEN soldCount ELSE soldCount + 1
    /\ entryBatches' = IF entryBatches < 2 THEN entryBatches + 1 ELSE entryBatches
    /\ batchOutcome' = "committed"
    /\ UNCHANGED <<peerEnabled, salesPolicy, evidence, streak, fresh, inserted>>

ConfirmFail(lane) ==
    /\ lane \in Enabled /\ evidence["sales"][lane] = "ready"
    /\ "order" \in inserted
    /\ batchOutcome' = "failed"
    /\ UNCHANGED <<peerEnabled, salesPolicy, evidence, streak, fresh, inserted, contributions, acknowledged, soldCount, entryBatches>>

Next ==
    \/ \E stage \in Stages, lane \in Lanes, state \in States, continuous \in BOOLEAN : Observe(stage, lane, state, continuous)
    \/ Expire
    \/ \E lane \in Lanes : Create(lane) \/ Confirm(lane) \/ ConfirmFail(lane)

Spec == Init /\ [][Next]_vars
SeparateStageEvidence == Allowed => Healthy(evidence)
NoPartialCoverage == \A stage \in GatedStages : (\A lane \in Enabled : evidence[stage][lane] # "ready") => ~Allowed
OrderAlwaysGated == MissingStage("orders") => ~Allowed
SalesObserveNeverBlocks == salesPolicy = "observe" => AdmissionReason # "sales"
SalesObserveIndependent == [][(salesPolicy = "observe" /\ evidence'["sales"] # evidence["sales"]) => UNCHANGED <<streak, fresh>>]_vars
IndependentRecovery == peerEnabled /\ fresh /\ streak = 3 /\ evidence["orders"]["primary"] = "old" =>
                       evidence["orders"]["peer"] = "ready" /\ Allowed
CrossGroupRecovery ==
    (salesPolicy = "enforce" /\ Allowed /\ evidence["orders"]["primary"] # "ready" /\ evidence["sales"]["peer"] # "ready") =>
        peerEnabled /\ evidence["orders"]["peer"] = "ready" /\ evidence["sales"]["primary"] = "ready"
OneBusinessEffect == Cardinality(inserted) <= 1 /\ Cardinality(contributions) <= 1 /\ contributions \subseteq inserted
AckAfterBusinessCommit == acknowledged => contributions = {"order"} /\ inserted = {"order"}
EntryCountMatchesCommit == (entryBatches > 0) = acknowledged /\ soldCount = Cardinality(contributions) /\ soldCount <= 1
FailedBatchNotConfirmed == [][batchOutcome' = "failed" => UNCHANGED <<contributions, acknowledged, soldCount, entryBatches>>]_vars
ReplayPreservesBusinessEffect == [][acknowledged => UNCHANGED <<contributions, acknowledged, soldCount>>]_vars
NoEarlyReopen == [][(~fresh /\ fresh') => streak' <= 1]_vars
OffsetRange == 0..3
Overdue(next, end, freshOffset, noFresh) == next < end /\ (noFresh \/ next < freshOffset)
CaughtUpOffsetSkipPreservesReadiness ==
    \A earliest \in OffsetRange :
        \A end \in earliest..3 :
            \A freshOffset \in earliest..3 :
                \A noFresh \in BOOLEAN :
                    /\ end >= earliest
                    /\ end - end = 0
                    /\ ~Overdue(end, end, freshOffset, noFresh)
DurableConcurrencyCoversAllPartitions ==
    /\ CompatibilityUniquePartitionCoverage
    /\ (Allowed => Covered(evidence))
====
