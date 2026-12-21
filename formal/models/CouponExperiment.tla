---- MODULE CouponExperiment ----
EXTENDS Integers, FiniteSets
CONSTANTS Users, Treatment
ASSUME Treatment \subseteq Users
NoUser == 0
NoRequest == <<>>
VARIABLES enrolled, exposed, claimed, paid, refunded, open, session, view, inFlight
vars == <<enrolled, exposed, claimed, paid, refunded, open, session, view, inFlight>>

Init == /\ enrolled = {}
        /\ exposed = {}
        /\ claimed = {}
        /\ paid = {}
        /\ refunded = {}
        /\ open = TRUE
        /\ session \in Users
        /\ view = NoUser /\ inFlight = NoRequest

Enroll(u) == /\ open /\ u = session
             /\ enrolled' = enrolled \cup {u}
             /\ UNCHANGED <<exposed, claimed, paid, refunded, open, session, view, inFlight>>
Switch(u) == /\ session' = u
             /\ UNCHANGED <<enrolled, exposed, claimed, paid, refunded, open, view, inFlight>>
Show == /\ session \in enrolled /\ view' = session
        /\ UNCHANGED <<enrolled, exposed, claimed, paid, refunded, open, session, inFlight>>
Hide == /\ view' = NoUser
        /\ UNCHANGED <<enrolled, exposed, claimed, paid, refunded, open, session, inFlight>>
Send(kind) == /\ view \in enrolled /\ session \in Users /\ view = session /\ inFlight = NoRequest
              /\ kind = "expose" \/ (kind = "claim" /\ view \in Treatment)
              /\ inFlight' = <<kind, view, session>>
              /\ UNCHANGED <<enrolled, exposed, claimed, paid, refunded, open, session, view>>
Deliver == /\ inFlight # NoRequest
           /\ exposed' = IF inFlight[1] = "expose" /\ open THEN exposed \cup {inFlight[3]} ELSE exposed
           /\ claimed' = IF inFlight[1] = "claim" THEN claimed \cup {inFlight[3]} ELSE claimed
           /\ inFlight' = NoRequest
           /\ UNCHANGED <<enrolled, paid, refunded, open, session, view>>
Drop == /\ inFlight # NoRequest /\ inFlight' = NoRequest
        /\ UNCHANGED <<enrolled, exposed, claimed, paid, refunded, open, session, view>>
Pay(u) == /\ u \in enrolled
          /\ paid' = paid \cup {u}
          /\ UNCHANGED <<enrolled, exposed, claimed, refunded, open, session, view, inFlight>>
Refund(u) == /\ u \in paid
             /\ refunded' = refunded \cup {u}
             /\ UNCHANGED <<enrolled, exposed, claimed, paid, open, session, view, inFlight>>
Close == /\ open /\ open' = FALSE
         /\ UNCHANGED <<enrolled, exposed, claimed, paid, refunded, session, view, inFlight>>
Next == Close \/ Show \/ Hide \/ Deliver \/ Drop
        \/ (\E kind \in {"expose", "claim"} : Send(kind))
        \/ (\E u \in Users \cup {NoUser} : Switch(u))
        \/ (\E u \in Users : Enroll(u) \/ Pay(u) \/ Refund(u))
Spec == Init /\ [][Next]_vars
Denominators == /\ exposed \subseteq enrolled
                /\ paid \subseteq enrolled
                /\ refunded \subseteq paid
                /\ enrolled \subseteq Users
                /\ claimed \subseteq (enrolled \intersect Treatment)
SameAccount == inFlight # NoRequest => inFlight[2] = inFlight[3]
ClaimButtonRequiresCurrentOffer ==
    ENABLED Send("claim") => view = session /\ session \in Treatment /\ inFlight = NoRequest
====
