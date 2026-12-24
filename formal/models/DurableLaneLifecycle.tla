---- MODULE DurableLaneLifecycle ----
EXTENDS Naturals, FiniteSets
Lanes == {0,1}
VARIABLES phase, epoch, live, empty, returned, stopped, configured
vars == <<phase, epoch, live, empty, returned, stopped, configured>>
Init ==
    /\ phase = "preheat" /\ epoch = 1 /\ live = {} /\ empty = {}
    /\ returned = {} /\ stopped = FALSE /\ configured \in {1,2}

Configure ==
    /\ configured' = 3 - configured
    /\ UNCHANGED <<phase,epoch,live,empty,returned,stopped>>

Activate ==
    /\ configured = 2 /\ phase = "preheat"
    /\ phase' = "active"
    /\ UNCHANGED <<epoch,live,empty,returned,stopped,configured>>

Reserve(l) ==
    /\ configured = 2 /\ phase = "active"
    /\ l \notin live /\ l \notin empty
    /\ live' = live \cup {l}
    /\ UNCHANGED <<phase,epoch,empty,returned,stopped,configured>>

SoldOut(l) ==
    /\ phase = "active" /\ l \in live
    /\ empty' = empty \cup {l}
    /\ UNCHANGED <<phase,epoch,live,returned,stopped,configured>>

Close ==
    /\ phase \in {"preheat","active"} /\ phase' = "closed"
    /\ empty' = {}
    /\ UNCHANGED <<epoch,live,returned,stopped,configured>>

FinishExpiry ==
    /\ phase = "closed" /\ ~stopped /\ stopped' = TRUE
    /\ UNCHANGED <<phase,epoch,live,empty,returned,configured>>

Release(l) ==
    /\ configured = 2 /\ l \in live /\ epoch = 1
    /\ live' = live \ {l}
    /\ empty' = empty \ {l}
    /\ returned' = IF phase = "closed" THEN returned \cup {l} ELSE returned
    /\ UNCHANGED <<phase,epoch,stopped,configured>>

Next == Configure \/ Activate \/ Close \/ FinishExpiry
        \/ \E l \in Lanes : Reserve(l) \/ SoldOut(l) \/ Release(l)
Spec == Init /\ [][Next]_vars
Independent == empty \subseteq live /\ (phase = "active" /\ configured = 2 =>
    \A l \in Lanes \ live : ENABLED Reserve(l))
SafeExpiry == (stopped => phase = "closed" /\ epoch = 1)
    /\ returned \cap live = {} /\ (returned # {} => phase = "closed")
    /\ (phase = "closed" /\ configured = 2 => \A l \in live : ENABLED Release(l))
MismatchDoesNotWrite == [][configured # 2 => UNCHANGED <<live, returned>>]_vars
====
