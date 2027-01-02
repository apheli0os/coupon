---- MODULE SubmitRelease ----
EXTENDS Naturals
VARIABLES owner, debit, result, reply, worker, local, peer, publications
vars == <<owner, debit, result, reply, worker, local, peer, publications>>
Init == /\ owner = 1 /\ debit = 0 /\ result = "unknown" /\ reply = "waiting" /\ worker = "idle"
        /\ local \in BOOLEAN /\ peer = "idle" /\ publications = 0
Capture ==
    /\ debit' = IF debit = 0 THEN debit + 1 ELSE debit
    /\ publications' = IF debit = 0 THEN publications + 1 ELSE publications
PeerRetry ==
    /\ (local \/ owner = 2) /\ peer = "idle"
    /\ peer' = IF debit = 0 THEN "new" ELSE "replay"
    /\ Capture
    /\ UNCHANGED <<owner, result, reply, worker, local>>
Finish ==
    /\ result = "unknown" /\ result' \in {"paid","failure"}
    /\ IF result' = "paid" THEN Capture ELSE UNCHANGED <<debit, publications>>
    /\ IF local THEN owner' = 0 /\ worker' = "idle"
       ELSE UNCHANGED owner /\ worker' \in {"pending","rejected"}
    /\ UNCHANGED <<reply,local,peer>>
ExpireAndRetry ==
    /\ ~local /\ owner = 1 /\ owner' = 2
    /\ UNCHANGED <<debit,result,reply,worker,local,peer,publications>>
Unlock ==
    /\ worker = "pending" /\ worker' \in {"done","failed"}
    /\ owner' = IF owner = 1 /\ worker' = "done" THEN 0 ELSE owner
    /\ UNCHANGED <<debit,result,reply,local,peer,publications>>
Respond ==
    /\ result # "unknown" /\ reply = "waiting"
    /\ reply' = result
    /\ UNCHANGED <<owner,debit,result,worker,local,peer,publications>>
Next == Finish \/ ExpireAndRetry \/ Unlock \/ Respond \/ PeerRetry
Spec == Init /\ [][Next]_vars /\ WF_vars(Finish) /\ WF_vars(Respond)
Truthful == (reply = "waiting" \/ reply = result) /\ ((debit = 1) <=> (result = "paid" \/ peer # "idle"))
SingleCommit == debit \in 0..1 /\ publications = debit
LocalCleanup == local => worker = "idle" /\ ((result = "unknown") <=> (owner = 1))
ScopedLocalSafe == local => (debit \in 0..1 /\ publications = debit /\ worker = "idle")
SuccessorSafe == [][owner = 2 => owner' = 2]_vars
BoundedDependency == <>(reply # "waiting")
====
