---- MODULE OrderPageSession ----
EXTENDS Naturals

VARIABLES owner, stored, expired, stage, sentAs, displayed, attempts, observation
vars == <<owner, stored, expired, stage, sentAs, displayed, attempts, observation>>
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
  /\ observation = None

StorageChange ==
  /\ stored = owner
  /\ ~expired
  /\ stored' \in (Sessions \ {owner}) \cup {None}
  /\ UNCHANGED <<owner, expired, stage, sentAs, displayed, attempts, observation>>

Expire ==
  /\ ~expired
  /\ expired' = TRUE
  /\ stage' = "closed"
  /\ displayed' = None
  /\ observation' = None
  /\ UNCHANGED <<owner, stored, sentAs, attempts>>

Dispatch ==
  /\ stage = "pending"
  /\ IF Current
     THEN /\ stage' = "sent"
          /\ sentAs' = owner
          /\ attempts' = attempts + 1
          /\ UNCHANGED <<owner, stored, expired, displayed, observation>>
     ELSE Expire

Receive ==
  /\ stage = "sent"
  /\ IF Current
     THEN /\ stage' = "done"
          /\ displayed' = sentAs
          /\ UNCHANGED <<owner, stored, expired, sentAs, attempts, observation>>
     ELSE Expire

Observations == {"unknown", "captured", "paid", "refunding", "refunded", "review"}

ObserveReceipt(buyer, matches, proof) ==
  /\ stage = "done" /\ Current /\ sentAs = buyer /\ displayed = buyer
  /\ observation' = IF ~matches THEN "review"
                    ELSE IF observation = "refunded" THEN observation
                    ELSE IF observation = "review" /\ proof = "unknown" THEN observation
                    ELSE IF observation = "refunding" /\ proof \notin {"refunded","review"} THEN observation
                    ELSE IF observation = "paid" /\ proof \in {"captured", "unknown"} THEN observation
                    ELSE IF observation = "captured" /\ proof = "unknown" THEN observation
                    ELSE proof
  /\ UNCHANGED <<owner, stored, expired, stage, sentAs, displayed, attempts>>

ReceiptStep == \E buyer \in Sessions, matches \in BOOLEAN, proof \in Observations :
    ObserveReceipt(buyer, matches, proof)

Next == ReceiptStep \/ StorageChange \/ Expire \/ Dispatch \/ Receive \/ (expired /\ UNCHANGED vars)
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
ReceiptIsReadOnly == [][ReceiptStep => UNCHANGED <<attempts, sentAs, displayed>>]_vars
ReceiptIsLocal == [][(observation' # observation /\ observation' # None) =>
    (Current /\ displayed = owner /\ stage = "done")]_vars
KnownChargeNeverBecomesUnknown == [][(observation \in {"captured","paid","refunding","refunded","review"} /\ ReceiptStep)
    => observation' \notin {None, "unknown"}]_vars
ReviewCanObserveRefund ==
    (stage = "done" /\ observation = "review" /\ Current)
        => ENABLED (ObserveReceipt(owner, TRUE, "refunded") /\ observation' = "refunded")
NoReopen == [][expired => UNCHANGED vars]_vars
====
