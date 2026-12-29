---- MODULE InstanceSelection ----
EXTENDS Naturals
VARIABLES phase, budget, forwards, available, isolate
selection == <<phase, budget, forwards, available>>
vars == <<selection, isolate>>
Unavailable == IF isolate THEN "unselected" ELSE "unavailable"
Terminal == {"cancelled", "unavailable", "unselected", "forwarded", "unknown"}
Init ==
    /\ phase = "selecting" /\ budget \in 0..2
    /\ forwards = 0 /\ available \in BOOLEAN /\ isolate \in BOOLEAN
Check ==
    /\ phase \in {"selecting", "waiting"}
    /\ IF available
       THEN /\ phase' = "forwarded" /\ forwards' = forwards + 1
       ELSE /\ phase' = IF budget > 0 THEN "waiting" ELSE Unavailable
            /\ UNCHANGED forwards
    /\ UNCHANGED <<budget, available>>
Probe ==
    /\ phase = "waiting" /\ budget > 0
    /\ available' \in BOOLEAN
    /\ UNCHANGED <<phase, budget, forwards>>
Tick ==
    /\ phase = "waiting" /\ budget > 0
    /\ budget' = budget - 1
    /\ phase' = IF budget = 1 THEN Unavailable ELSE phase
    /\ UNCHANGED <<forwards, available>>
Cancel ==
    /\ phase \notin Terminal /\ phase' = "cancelled"
    /\ UNCHANGED <<budget, forwards, available>>
LostResponse ==
    /\ phase = "forwarded" /\ phase' = "unknown"
    /\ UNCHANGED <<budget, forwards, available>>
Next == (Check \/ Probe \/ Tick \/ Cancel \/ LostResponse \/ (phase \in Terminal /\ UNCHANGED selection))
        /\ UNCHANGED isolate
Spec == Init /\ [][Next]_vars /\ WF_selection(Tick) /\ WF_selection(Check)
OnlyLive == [][forwards' # forwards => available /\ phase \notin Terminal]_vars
SingleForward == forwards <= 1 /\ (phase \in {"unavailable", "unselected", "cancelled"} => forwards = 0)
OnlyDiscoveryMiss == phase = "unselected" => isolate /\ forwards = 0 /\ budget = 0
DispatchedNeverIgnored == forwards = 1 => phase \in {"forwarded", "unknown"}
NoReplay == [][(phase \in Terminal) => UNCHANGED forwards]_vars
Resolves == <>(phase \in Terminal)
====
