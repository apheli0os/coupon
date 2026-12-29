---- MODULE PostingReadSignal ----
EXTENDS Naturals

VARIABLES ledger, owner, tracked, permit, phase, value, released
vars == <<ledger, owner, tracked, permit, phase, value, released>>
Init ==
    /\ ledger = "pending" /\ owner \in BOOLEAN /\ tracked \in BOOLEAN
    /\ permit = FALSE /\ phase = "new" /\ value = "unset" /\ released = FALSE
RejectCredential ==
    /\ phase = "new" /\ phase' = "rejected"
    /\ released' = TRUE
    /\ UNCHANGED <<ledger, owner, tracked, permit, value>>
Attach(local, spare) ==
    /\ phase = "new"
    /\ permit' = (owner /\ local /\ tracked /\ spare)
    /\ phase' = IF permit' THEN "waiting" ELSE "query"
    /\ released' = TRUE
    /\ UNCHANGED <<ledger, owner, tracked, value>>
Post(signal) ==
    /\ ledger = "pending" /\ ledger' = "paid"
    /\ phase' = IF signal /\ phase = "waiting" /\ tracked THEN "query" ELSE phase
    /\ tracked' = FALSE
    /\ UNCHANGED <<permit, owner, value, released>>
Cancel ==
    /\ phase \in {"waiting", "query"}
    /\ phase' = "cancelled" /\ permit' = FALSE
    /\ UNCHANGED <<ledger, owner, tracked, value, released>>
Expire ==
    /\ tracked /\ tracked' = FALSE
    /\ UNCHANGED <<ledger, owner, permit, phase, value, released>>
Timeout ==
    /\ phase = "waiting" /\ phase' = "query"
    /\ UNCHANGED <<ledger, owner, tracked, permit, value, released>>
Query ==
    /\ phase = "query" /\ phase' = "done" /\ permit' = FALSE
    /\ value' = IF owner THEN ledger ELSE "forbidden"
    /\ UNCHANGED <<ledger, owner, tracked, released>>
Next == RejectCredential \/ (\E a,b \in BOOLEAN : Attach(a,b)) \/ Post(TRUE) \/ Post(FALSE) \/ Cancel \/ Expire \/ Timeout \/ Query
Spec == Init /\ [][Next]_vars /\ WF_vars(Timeout) /\ WF_vars(Query)
RequestThreadReleased == phase # "new" => released
RejectedBeforeAttach ==
    phase = "rejected" =>
        /\ ~permit /\ released /\ value = "unset"
        /\ ~ENABLED Query
        /\ \A local, spare \in BOOLEAN : ~ENABLED Attach(local, spare)
ReadPermission == permit => owner /\ phase \in {"waiting", "query"}
FirstConfirmation(eligible, match) ==
    IF owner /\ phase = "done" /\ value = "paid" /\ eligible /\ match
    THEN "embedded" ELSE "read"
ConfirmationRequiresEvidence ==
    \A current, valid \in BOOLEAN :
        FirstConfirmation(current, valid) = "embedded" =>
            current /\ valid /\ ledger = "paid" /\ owner /\ released /\ ~permit
EvidenceOnly == value = "paid" => owner /\ phase = "done" /\ ledger = "paid"
UnknownOwnerNeverReads == ~owner => value \in {"unset", "forbidden"}
SignalCannotDecide == [][(Post(TRUE) \/ Post(FALSE) \/ Expire \/ Timeout) => UNCHANGED value]_vars
NoLeakedWait == permit ~> ~permit
CompletesWithoutNotification == (phase = "waiting") ~> (phase \in {"done", "cancelled"})
====
