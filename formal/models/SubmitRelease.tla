---- MODULE SubmitRelease ----
EXTENDS Naturals
VARIABLES owner, debit, result, reply, worker
vars == <<owner, debit, result, reply, worker>>
Init == /\ owner = 1 /\ debit = 0 /\ result = "unknown" /\ reply = "waiting" /\ worker = "idle"
Finish ==
    /\ result = "unknown" /\ result' \in {"paid","failure"}
    /\ debit' = IF result' = "paid" THEN 1 ELSE 0
    /\ worker' \in {"pending","rejected"}
    /\ UNCHANGED <<owner,reply>>
ExpireAndRetry ==
    /\ owner = 1 /\ owner' = 2
    /\ UNCHANGED <<debit,result,reply,worker>>
Unlock ==
    /\ worker = "pending" /\ worker' \in {"done","failed"}
    /\ owner' = IF owner = 1 /\ worker' = "done" THEN 0 ELSE owner
    /\ UNCHANGED <<debit,result,reply>>
Respond ==
    /\ result # "unknown" /\ reply = "waiting"
    /\ reply' = result
    /\ UNCHANGED <<owner,debit,result,worker>>
Next == Finish \/ ExpireAndRetry \/ Unlock \/ Respond
Spec == Init /\ [][Next]_vars /\ WF_vars(Finish) /\ WF_vars(Respond)
Truthful == (reply = "waiting" \/ reply = result) /\ ((debit = 1) <=> (result = "paid"))
SuccessorSafe == [][owner = 2 => owner' = 2]_vars
BoundedDependency == <>(reply # "waiting")
====
