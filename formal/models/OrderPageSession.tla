---- MODULE OrderPageSession ----
EXTENDS Naturals

VARIABLES owner, stored, expired, stage, sentAs, displayed, attempts
vars == <<owner, stored, expired, stage, sentAs, displayed, attempts>>
Sessions == {"first", "renewed", "other"}
None == "none"
Current == ~expired /\ stored = owner

Init ==
  /\ owner \in Sessions
  /\ stored = owner
  /\ expired = FALSE
  /\ stage = "pending"
  /\ sentAs = None
  /\ displayed = None
  /\ attempts = 0

StorageChange ==
  /\ stored = owner
  /\ ~expired
  /\ stored' \in (Sessions \ {owner}) \cup {None}
  /\ UNCHANGED <<owner, expired, stage, sentAs, displayed, attempts>>

Expire ==
  /\ ~expired
  /\ expired' = TRUE
  /\ stage' = "closed"
  /\ displayed' = None
  /\ UNCHANGED <<owner, stored, sentAs, attempts>>

Dispatch ==
  /\ stage = "pending"
  /\ IF Current
     THEN /\ stage' = "sent"
          /\ sentAs' = owner
          /\ attempts' = attempts + 1
          /\ UNCHANGED <<owner, stored, expired, displayed>>
     ELSE Expire

Receive ==
  /\ stage = "sent"
  /\ IF Current
     THEN /\ stage' = "done"
          /\ displayed' = sentAs
          /\ UNCHANGED <<owner, stored, expired, sentAs, attempts>>
     ELSE Expire

Next == StorageChange \/ Expire \/ Dispatch \/ Receive \/ (expired /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
SessionBound == sentAs \in {None, owner} /\ displayed \in {None, owner}
UseFirstPosting(buyer, settled, verified) ==
    stage = "done" /\ Current /\ displayed = buyer /\ verified /\ settled
NoPostingAcrossSessions ==
    \A buyer \in Sessions, settled \in BOOLEAN, verified \in BOOLEAN :
       UseFirstPosting(buyer, settled, verified)
         => buyer = owner /\ buyer = stored /\ ~expired /\ verified /\ settled
NoResubmission == attempts \in 0..1
ClosedPageHidden == expired => (stage = "closed" /\ displayed = None)
DispatchWhileCurrent == [][attempts' # attempts => Current /\ sentAs' = owner]_vars
DisplayWhileCurrent == [][displayed' # displayed /\ displayed' # None => Current]_vars
NoReopen == [][expired => UNCHANGED vars]_vars
====
