---- MODULE KafkaOrderShardRecovery ----
EXTENDS Naturals

VARIABLES allocation, order, replay, released, isolated, confirmed, published, effects
vars == <<allocation, order, replay, released, isolated, confirmed, published, effects>>

Init ==
    /\ allocation \in {"created","released","absent"}
    /\ order \in {"missing","owned","foreign"}
    /\ replay \in {"origin","other"}
    /\ released \in BOOLEAN /\ isolated \in BOOLEAN
    /\ confirmed = FALSE /\ published = FALSE /\ effects = 0

Receipt == IF allocation = "created" /\ order = "missing" THEN "pending" ELSE allocation
Eligible == /\ allocation = "created" /\ order = "missing" /\ replay = "origin"
            /\ ~released /\ ~isolated

Restore ==
    /\ Eligible
    /\ order' = "owned" /\ effects' = effects + 1
    /\ UNCHANGED <<allocation, replay, released, isolated, confirmed, published>>

Verify ==
    /\ allocation = "created" /\ order = "owned" /\ ~released /\ ~isolated
    /\ confirmed' = TRUE
    /\ UNCHANGED <<allocation, order, replay, released, isolated, published, effects>>

Publish ==
    /\ confirmed /\ published' = TRUE
    /\ UNCHANGED <<allocation, order, replay, released, isolated, confirmed, effects>>

Stop ==
    /\ ~confirmed /\ ~published
    /\ released' = TRUE
    /\ allocation' = "released"
    /\ UNCHANGED <<order, replay, isolated, confirmed, published, effects>>

Quarantine ==
    /\ ~confirmed /\ ~published
    /\ isolated' = TRUE
    /\ UNCHANGED <<allocation, order, replay, released, confirmed, published, effects>>

Next == Restore \/ Verify \/ Publish \/ Stop \/ Quarantine \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars /\ WF_vars(Restore) /\ WF_vars(Verify) /\ WF_vars(Publish)

Safe ==
    /\ effects <= 1
    /\ (order = "missing" /\ allocation = "created" => Receipt = "pending")
    /\ (published => confirmed)
    /\ (confirmed => order = "owned" /\ allocation = "created" /\ ~released /\ ~isolated)

RepairRequiresProof == [][effects' > effects => Eligible /\ order' = "owned"]_vars
NoLostReplyDuplicate == [][order = "owned" => UNCHANGED <<order, effects>>]_vars
Recovery == Eligible ~> (published \/ released \/ isolated)
====
