---- MODULE OrderShardCutover ----
EXTENDS Naturals
VARIABLES phase, original, expanded, rollback, committed
vars == <<phase, original, expanded, rollback, committed>>

Init == /\ phase = "v1" /\ original = {1} /\ expanded = {} /\ rollback = {} /\ committed = {1}
Write == /\ phase \in {"v1", "v2", "restored"} /\ committed # 1..4
         /\ \E id \in (1..4 \ committed):
             /\ committed' = committed \cup {id}
             /\ IF phase = "v2" THEN /\ expanded' = expanded \cup {id} /\ UNCHANGED original
                                  ELSE /\ original' = original \cup {id} /\ UNCHANGED expanded
         /\ UNCHANGED <<phase, rollback>>
Freeze == /\ phase \in {"v1", "v2"} /\ phase' = IF phase = "v1" THEN "copy" ELSE "reverse"
          /\ UNCHANGED <<original, expanded, rollback, committed>>
Copy == /\ phase = "copy" /\ \E id \in (original \ expanded): expanded' = expanded \cup {id}
        /\ UNCHANGED <<phase, original, rollback, committed>>
Cut == /\ phase = "copy" /\ expanded = original /\ phase' = "v2"
       /\ UNCHANGED <<original, expanded, rollback, committed>>
Reverse == /\ phase = "reverse" /\ \E id \in (expanded \ rollback): rollback' = rollback \cup {id}
           /\ UNCHANGED <<phase, original, expanded, committed>>
Restore == /\ phase = "reverse" /\ rollback = expanded /\ original' = rollback /\ phase' = "restored"
           /\ UNCHANGED <<expanded, rollback, committed>>
Next == Write \/ Freeze \/ Copy \/ Cut \/ Reverse \/ Restore
Spec == Init /\ [][Next]_vars
Visible == /\ (phase \in {"v1", "copy", "restored"} => original = committed)
           /\ (phase \in {"v2", "reverse"} => expanded = committed)
====
