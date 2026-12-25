---- MODULE KafkaAdmissionRollout ----
EXTENDS Naturals

VARIABLES stage, previousWidth, orderWidth, saleWidth, desired, streak, accepting,
          resumeRequested, drained, verified
vars == <<stage, previousWidth, orderWidth, saleWidth, desired, streak, accepting,
          resumeRequested, drained, verified>>
Widths == {1, 2, 4, 8}
Init ==
    /\ stage = "stopped"
    /\ previousWidth \in Widths /\ desired \in Widths
    /\ orderWidth = previousWidth /\ saleWidth = previousWidth
    /\ streak = 0 /\ accepting = FALSE /\ verified = FALSE /\ drained = FALSE
    /\ resumeRequested = (previousWidth = desired)
VerifyDrain ==
    /\ stage = "stopped" /\ ~accepting /\ ~drained
    /\ drained' = TRUE
    /\ UNCHANGED <<stage, previousWidth, orderWidth, saleWidth, desired, streak, accepting, resumeRequested, verified>>
StageOrders ==
    /\ stage = "stopped" /\ drained
    /\ stage' = "orders" /\ orderWidth' = desired
    /\ UNCHANGED <<previousWidth, saleWidth, desired, streak, accepting, resumeRequested, drained, verified>>
StageSales ==
    /\ stage = "orders" /\ orderWidth = desired
    /\ stage' = "sales" /\ saleWidth' = desired
    /\ UNCHANGED <<previousWidth, orderWidth, desired, streak, accepting, resumeRequested, drained, verified>>
StageGateway ==
    /\ stage = "sales" /\ saleWidth = orderWidth
    /\ stage' = "probe"
    /\ UNCHANGED <<previousWidth, orderWidth, saleWidth, desired, streak, accepting, resumeRequested, drained, verified>>
RequestResume ==
    /\ stage = "probe" /\ ~resumeRequested
    /\ resumeRequested' = TRUE /\ streak' = 0
    /\ UNCHANGED <<stage, previousWidth, orderWidth, saleWidth, desired, accepting, drained, verified>>
Sample(broker, coverage, source, fresh) ==
    /\ stage \in {"probe", "recheck"}
    /\ IF broker /\ coverage /\ source /\ fresh
        THEN /\ streak' = IF streak = 2 THEN 2 ELSE streak + 1
             /\ UNCHANGED <<stage, accepting, verified>>
        ELSE /\ streak' = 0
             /\ UNCHANGED <<stage, accepting, verified>>
    /\ UNCHANGED <<previousWidth, orderWidth, saleWidth, desired, resumeRequested, drained>>
Resume ==
    /\ stage = "probe" /\ drained /\ resumeRequested /\ streak = 2
    /\ stage' = "recheck" /\ accepting' = TRUE /\ verified' = TRUE /\ streak' = 0
    /\ UNCHANGED <<previousWidth, orderWidth, saleWidth, desired, resumeRequested, drained>>
RecheckFailed ==
    /\ stage = "recheck" /\ streak < 2
    /\ stage' = "rollback"
    /\ UNCHANGED <<previousWidth, orderWidth, saleWidth, desired, streak, accepting, resumeRequested, drained, verified>>
RollBack ==
    /\ stage = "rollback"
    /\ stage' = "stopped" /\ accepting' = FALSE /\ verified' = FALSE /\ resumeRequested' = FALSE /\ drained' = FALSE
    /\ UNCHANGED <<previousWidth, orderWidth, saleWidth, desired, streak>>
Finish ==
    /\ stage = "recheck" /\ streak = 2
    /\ stage' = "serving"
    /\ UNCHANGED <<previousWidth, orderWidth, saleWidth, desired, streak, accepting, resumeRequested, drained, verified>>
Next == VerifyDrain \/ StageOrders \/ StageSales \/ StageGateway \/ RequestResume
        \/ (\E b,c,s,f \in BOOLEAN : Sample(b,c,s,f)) \/ Resume \/ RecheckFailed \/ RollBack \/ Finish
Spec == Init /\ [][Next]_vars /\ WF_vars(RollBack)
NoOpenWithMixedRouting == accepting => drained /\ verified /\ resumeRequested /\ saleWidth = desired /\ orderWidth = desired
NoUnverifiedRollout == stage = "serving" => streak = 2 /\ accepting
NoEarlyResume == [][(~accepting /\ accepting') => streak = 2 /\ stage = "probe"]_vars
RequiresDrainBeforeChange == [][(orderWidth' # orderWidth \/ saleWidth' # saleWidth) => drained /\ ~accepting]_vars
RestoresDrain == (stage = "rollback") ~> ~accepting
====
