---- MODULE CouponIssuerHandoff ----
EXTENDS Naturals, FiniteSets
VARIABLES phase, visible, pending, issued, wallet, credits, failures, grace
vars == <<phase, visible, pending, issued, wallet, credits, failures, grace>>
Buyers == 1..3
Init == /\ phase = "serving" /\ visible = TRUE /\ grace = FALSE
        /\ pending = {} /\ issued = {} /\ wallet = {} /\ credits = 0 /\ failures = {}
Begin == /\ phase = "serving"
         /\ phase' = "refusing" /\ grace' = TRUE
         /\ UNCHANGED <<visible, pending, issued, wallet, credits, failures>>
Propagate == /\ phase # "serving" /\ visible /\ visible' = FALSE
             /\ UNCHANGED <<phase, pending, issued, wallet, credits, failures, grace>>
Close == /\ phase = "refusing" /\ grace
         /\ phase' = "leaving" /\ grace' = FALSE
         /\ UNCHANGED <<visible, pending, issued, wallet, credits, failures>>
Heartbeat == /\ phase \in {"leaving", "joining"}
             /\ phase' = IF phase = "leaving" THEN "survivor" ELSE "balanced"
             /\ UNCHANGED <<visible, pending, issued, wallet, credits, failures, grace>>
ReadinessCheck == /\ phase = "survivor" /\ ~visible
                  /\ phase' = "verified"
                  /\ UNCHANGED <<visible, pending, issued, wallet, credits, failures, grace>>
Rejoin == /\ phase = "verified" /\ ~visible /\ phase' = "joining"
          /\ UNCHANGED <<visible, pending, issued, wallet, credits, failures, grace>>
Accept(id) == /\ id \in Buyers
              /\ issued' = issued \cup {id}
              /\ pending' = IF id \in issued THEN pending ELSE pending \cup {id}
              /\ UNCHANGED <<phase, visible, wallet, credits, failures, grace>>
Miss(id) == /\ visible /\ phase \in {"leaving", "survivor"}
            /\ failures' = failures \cup {id}
            /\ UNCHANGED <<phase, visible, pending, issued, wallet, credits, grace>>
Deliver(id) == /\ id \in pending /\ phase \notin {"leaving", "joining"}
               /\ pending' = pending \ {id} /\ wallet' = wallet \cup {id}
               /\ credits' = credits + 1
               /\ UNCHANGED <<phase, visible, issued, failures, grace>>
Next == Begin \/ Propagate \/ Close \/ Heartbeat \/ ReadinessCheck \/ Rejoin
        \/ \E id \in Buyers : Accept(id) \/ Miss(id) \/ Deliver(id)
Spec == Init /\ [][Next]_vars /\ WF_vars(Propagate) /\ WF_vars(Close)
             /\ WF_vars(Heartbeat) /\ WF_vars(ReadinessCheck) /\ WF_vars(Rejoin) /\ (\A id \in Buyers : WF_vars(Deliver(id)))
NoLostReceipt == /\ issued = pending \cup wallet /\ pending \cap wallet = {}
                 /\ issued \subseteq Buyers /\ credits = Cardinality(wallet)
NoFailureDuringGrace == grace => (phase = "refusing" /\ failures = {})
StaleRouteOnly == [][(failures' # failures) => (visible /\ phase \in {"leaving", "survivor"})]_vars
NoCreditDuringTransfer == [][(phase \in {"leaving", "joining"} => credits' = credits)]_vars
AllAcceptedCredited == \A id \in Buyers : (id \in issued) ~> (id \in wallet)
CheckIsReadOnly == [][ReadinessCheck => UNCHANGED <<pending, issued, wallet, credits>>]_vars
VerifyBeforeRejoin == [][(phase # "joining" /\ phase' = "joining") => phase = "verified"]_vars
EventuallyBalanced == phase = "refusing" ~> phase = "balanced"
====
