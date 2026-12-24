---- MODULE DeliveryCoverage ----
EXTENDS Naturals, FiniteSets

Stages == {"orders", "sales"}
Lanes == {"primary", "peer"}
States == {"unknown", "partial", "old", "ready"}
VARIABLES peerEnabled, evidence, streak, fresh, inserted, contributions, acknowledged
vars == <<peerEnabled, evidence, streak, fresh, inserted, contributions, acknowledged>>
Enabled == IF peerEnabled THEN Lanes ELSE {"primary"}
Healthy(view) == \A stage \in Stages : \E lane \in Enabled : view[stage][lane] = "ready"
Covered(view) == \A stage \in Stages : \E lane \in Enabled : view[stage][lane] \in {"ready", "old"}
Rank(s) == CASE s = "ready" -> 3 [] s = "old" -> 2 [] s = "partial" -> 1 [] OTHER -> 0
Best(stage) ==
    CHOOSE l \in Enabled : \A k \in Enabled : Rank(evidence[stage][l]) >= Rank(evidence[stage][k])
BestPreservesCoverage ==
    /\ Covered(evidence) = (\A s \in Stages : evidence[s][Best(s)] \in {"ready", "old"})
    /\ Healthy(evidence) = (\A s \in Stages : evidence[s][Best(s)] = "ready")
MayCheckHardAge == fresh /\ Covered(evidence) /\ ~Healthy(evidence)
NoProbeWithoutCoverage ==
    \A stage \in Stages :
        (\A lane \in Enabled : evidence[stage][lane] \in {"unknown", "partial"}) => ~MayCheckHardAge
Allowed == fresh /\ streak = 3
DeadlineFailureClosesGate == ~fresh => ~Allowed /\ ~MayCheckHardAge
MissingStage(s) == \A lane \in Enabled : evidence[s][lane] # "ready"
AdmissionReason ==
    IF ~fresh THEN "stale"
    ELSE IF MissingStage("orders") THEN "orders"
    ELSE IF MissingStage("sales") THEN "sales"
    ELSE IF streak < 3 THEN "recovering"
    ELSE "open"
ReasonMatchesGate ==
    /\ (AdmissionReason = "open") = Allowed
    /\ (AdmissionReason = "recovering" => fresh /\ Healthy(evidence) /\ streak < 3)
    /\ (AdmissionReason = "sales" => ~MissingStage("orders") /\ MissingStage("sales"))
Workers == {<<2, 4>>, <<3, 3>>, <<4, 2>>}
BalancedAssignmentUsesEveryReplica ==
    \A topology \in Workers :
        LET replicas == topology[1]
            concurrency == topology[2]
        IN /\ replicas * concurrency >= 8
           /\ (replicas - 1) * concurrency < 8
Init ==
    /\ peerEnabled \in BOOLEAN
    /\ evidence = [s \in Stages |-> [l \in Lanes |-> "unknown"]]
    /\ streak = 0 /\ fresh = FALSE
    /\ inserted = {} /\ contributions = {} /\ acknowledged = FALSE

Observe(stage, lane, state, continuous) ==
    LET next == [evidence EXCEPT ![stage][lane] = state]
    IN /\ lane \in Enabled
       /\ evidence' = next /\ fresh' = TRUE
       /\ streak' = IF ~Healthy(next) THEN 0 ELSE IF ~fresh \/ ~continuous THEN 1 ELSE IF streak = 3 THEN 3 ELSE streak + 1
       /\ UNCHANGED <<peerEnabled, inserted, contributions, acknowledged>>

Expire ==
    /\ fresh /\ fresh' = FALSE
    /\ UNCHANGED <<peerEnabled, evidence, streak, inserted, contributions, acknowledged>>

Create(lane) ==
    /\ lane \in Enabled /\ evidence["orders"][lane] = "ready"
    /\ inserted' = inserted \cup {"order"}
    /\ UNCHANGED <<peerEnabled, evidence, streak, fresh, contributions, acknowledged>>

Confirm(lane) ==
    /\ lane \in Enabled /\ evidence["sales"][lane] = "ready"
    /\ "order" \in inserted
    /\ contributions' = contributions \cup {"order"} /\ acknowledged' = TRUE
    /\ UNCHANGED <<peerEnabled, evidence, streak, fresh, inserted>>

Next ==
    \/ \E stage \in Stages, lane \in Lanes, state \in States, continuous \in BOOLEAN : Observe(stage, lane, state, continuous)
    \/ Expire
    \/ \E lane \in Lanes : Create(lane) \/ Confirm(lane)

Spec == Init /\ [][Next]_vars
SeparateStageEvidence == Allowed => Healthy(evidence)
NoPartialCoverage == \A stage \in Stages : (\A lane \in Enabled : evidence[stage][lane] # "ready") => ~Allowed
IndependentRecovery == peerEnabled /\ fresh /\ streak = 3 /\ evidence["orders"]["primary"] = "old" =>
                       evidence["orders"]["peer"] = "ready" /\ Allowed
CrossGroupRecovery ==
    (Allowed /\ evidence["orders"]["primary"] # "ready" /\ evidence["sales"]["peer"] # "ready") =>
        peerEnabled /\ evidence["orders"]["peer"] = "ready" /\ evidence["sales"]["primary"] = "ready"
OneBusinessEffect == Cardinality(inserted) <= 1 /\ Cardinality(contributions) <= 1 /\ contributions \subseteq inserted
AckAfterBusinessCommit == acknowledged => contributions = {"order"} /\ inserted = {"order"}
NoEarlyReopen == [][(~fresh /\ fresh') => streak' <= 1]_vars
====
