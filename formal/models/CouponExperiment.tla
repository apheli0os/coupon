---- MODULE CouponExperiment ----
EXTENDS Integers, FiniteSets
CONSTANT Users
VARIABLES enrolled, exposed, paid, refunded, open
vars == <<enrolled, exposed, paid, refunded, open>>

Init == /\ enrolled = {}
        /\ exposed = {}
        /\ paid = {}
        /\ refunded = {}
        /\ open = TRUE

Enroll(u) == /\ open
             /\ enrolled' = enrolled \cup {u}
             /\ UNCHANGED <<exposed, paid, refunded, open>>
Expose(u) == /\ open /\ u \in enrolled
             /\ exposed' = exposed \cup {u}
             /\ UNCHANGED <<enrolled, paid, refunded, open>>
Pay(u) == /\ u \in enrolled
          /\ paid' = paid \cup {u}
          /\ UNCHANGED <<enrolled, exposed, refunded, open>>
Refund(u) == /\ u \in paid
             /\ refunded' = refunded \cup {u}
             /\ UNCHANGED <<enrolled, exposed, paid, open>>
Close == /\ open /\ open' = FALSE
         /\ UNCHANGED <<enrolled, exposed, paid, refunded>>
Next == Close \/ \E u \in Users : Enroll(u) \/ Expose(u) \/ Pay(u) \/ Refund(u)
Spec == Init /\ [][Next]_vars
Denominators == /\ exposed \subseteq enrolled
                /\ paid \subseteq enrolled
                /\ refunded \subseteq paid
                /\ enrolled \subseteq Users
====
