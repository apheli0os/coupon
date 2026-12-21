---- MODULE InstanceSelection ----
EXTENDS Naturals
VARIABLES phase, budget, forwards, available
vars == <<phase, budget, forwards, available>>
Terminal == {"cancelled", "unavailable", "forwarded", "unknown"}
Init ==
    /\ phase = "selecting" /\ budget \in 0..2
    /\ forwards = 0 /\ available \in BOOLEAN
Check ==
    /\ phase \in {"selecting", "waiting"}
    /\ IF available
       THEN /\ phase' = "forwarded" /\ forwards' = forwards + 1
       ELSE /\ phase' = IF budget > 0 THEN "waiting" ELSE "unavailable"
            /\ UNCHANGED forwards
    /\ UNCHANGED <<budget, available>>
Probe ==
    /\ phase = "waiting" /\ budget > 0
    /\ available' \in BOOLEAN
    /\ UNCHANGED <<phase, budget, forwards>>
Tick ==
    /\ phase = "waiting" /\ budget > 0
    /\ budget' = budget - 1
    /\ phase' = IF budget = 1 THEN "unavailable" ELSE phase
    /\ UNCHANGED <<forwards, available>>
Cancel ==
    /\ phase \notin Terminal /\ phase' = "cancelled"
    /\ UNCHANGED <<budget, forwards, available>>
LostResponse ==
    /\ phase = "forwarded" /\ phase' = "unknown"
    /\ UNCHANGED <<budget, forwards, available>>
Next == Check \/ Probe \/ Tick \/ Cancel \/ LostResponse \/ (phase \in Terminal /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Check)
OnlyLive == [][forwards' # forwards => available /\ phase \notin Terminal]_vars
SingleForward == forwards <= 1 /\ (phase \in {"unavailable", "cancelled"} => forwards = 0)
NoReplay == [][(phase \in Terminal) => UNCHANGED forwards]_vars
Resolves == <>(phase \in Terminal)
====
