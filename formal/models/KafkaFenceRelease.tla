---- MODULE KafkaFenceRelease ----
EXTENDS Naturals

VARIABLES candidate, snapshot, checking, released, reply, otherBuyer, drift
vars == <<candidate, snapshot, checking, released, reply, otherBuyer, drift>>

Init ==
    /\ candidate \in {"absent", "present"} /\ snapshot = "none"
    /\ checking = FALSE /\ released = FALSE /\ otherBuyer = FALSE /\ drift = FALSE /\ reply = "none"

Start ==
    /\ ~checking /\ reply \in {"none", "unknown"}
    /\ checking' = TRUE /\ snapshot' = candidate /\ reply' = "none"
    /\ UNCHANGED <<candidate, released, otherBuyer, drift>>

Append ==
    /\ candidate = "absent" /\ candidate' = "present"
    /\ UNCHANGED <<snapshot, checking, released, reply, otherBuyer, drift>>

Drift ==
    /\ ~drift /\ drift' = TRUE
    /\ UNCHANGED <<candidate, snapshot, checking, released, reply, otherBuyer>>

Other ==
    /\ ~otherBuyer /\ otherBuyer' = TRUE
    /\ UNCHANGED <<candidate, snapshot, checking, released, reply, drift>>

Finish ==
    /\ checking /\ checking' = FALSE
    /\ released' \in BOOLEAN /\ (released => released')
    /\ reply' = IF drift \/ candidate # snapshot \/ ~released' THEN "unknown"
                ELSE IF snapshot = "present" THEN "winner" ELSE "missing"
    /\ UNCHANGED <<candidate, snapshot, otherBuyer, drift>>

Next == Start \/ Append \/ Other \/ Drift \/ Finish
Spec == Init /\ [][Next]_vars
IndependentProgress == checking /\ ~otherBuyer => ENABLED Other
ReleaseRequired == reply \in {"winner", "missing"} => released
RecheckAfterLookup == [][checking /\ ~checking' /\ (drift \/ snapshot # candidate) => reply' = "unknown"]_vars
NoDuplicatePublish == [][reply' = "missing" /\ checking => candidate = "absent"]_vars
====
