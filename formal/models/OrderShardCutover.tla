---- MODULE OrderShardCutover ----
EXTENDS Naturals
VARIABLES phase, original, expanded, rollback, committed
VARIABLE writers
vars == <<phase, original, expanded, rollback, committed, writers>>

Init == /\ phase = "v1" /\ original = {1} /\ expanded = {} /\ rollback = {} /\ committed = {1}
        /\ writers = {<<1,5>>}
Owner(id) == IF id % 2 = 0 THEN 1 ELSE 5
WriteFor(user) == /\ phase \in {"v1", "v2", "restored"} /\ committed # 1..4
         /\ \E id \in (1..4 \ committed):
             /\ user = Owner(id)
             /\ writers' = writers \cup {<<id,user>>}
             /\ committed' = committed \cup {id}
             /\ IF phase = "v2" THEN /\ expanded' = expanded \cup {id} /\ UNCHANGED original
                                  ELSE /\ original' = original \cup {id} /\ UNCHANGED expanded
         /\ UNCHANGED <<phase, rollback>>
Write == \E user \in {1,5} : WriteFor(user)
RejectForeign(id, user) == /\ user # Owner(id) /\ UNCHANGED vars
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
Next == Write \/ ((Freeze \/ Copy \/ Cut \/ Reverse \/ Restore) /\ UNCHANGED writers)
        \/ (\E id \in 1..4, u \in {1,5} : RejectForeign(id,u))
LedgerOwnersOnly == writers = {<<id,Owner(id)>> : id \in committed}
Spec == Init /\ [][Next]_vars
Visible == /\ (phase \in {"v1", "copy", "restored"} => original = committed)
           /\ (phase \in {"v2", "reverse"} => expanded = committed)
====
