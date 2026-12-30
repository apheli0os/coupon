---- MODULE CouponCreditProjection ----
EXTENDS Naturals, FiniteSets

Claims == 1..3
Owner(id) == IF id = 1 THEN 1 ELSE 2
VARIABLES wallet, committed, sent, inbox, attempts, consumes
vars == <<wallet, committed, sent, inbox, attempts, consumes>>

Init ==
    /\ wallet = {} /\ committed = {} /\ sent = {} /\ inbox = {}
    /\ attempts = {} /\ consumes = [i \in Claims |-> 0]

Credit(id) ==
    /\ id \notin wallet
    /\ wallet' = wallet \cup {id}
    /\ UNCHANGED <<committed, sent, inbox, attempts, consumes>>

Confirm(id) ==
    /\ id \in wallet \ committed
    /\ committed' = committed \cup {id}
    /\ UNCHANGED <<wallet, sent, inbox, attempts, consumes>>

Send(id) ==
    /\ id \in committed \ sent
    /\ sent' = sent \cup {id}
    /\ UNCHANGED <<wallet, committed, inbox, attempts, consumes>>

Receive(id) ==
    /\ id \in sent \ attempts
    /\ attempts' = attempts \cup {id}
    /\ UNCHANGED <<wallet, committed, sent, inbox, consumes>>

Apply(id) ==
    /\ id \in attempts
    /\ id \in committed \cap wallet
    /\ attempts' = attempts \ {id}
    /\ inbox' = inbox \cup {<<Owner(id), id>>}
    /\ consumes' = IF <<Owner(id), id>> \in inbox THEN consumes ELSE [consumes EXCEPT ![id] = @ + 1]
    /\ UNCHANGED <<wallet, committed, sent>>

Rejected == UNCHANGED vars
Next ==
    \/ Rejected
    \/ \E id \in Claims : Credit(id) \/ Confirm(id) \/ Send(id) \/ Receive(id) \/ Apply(id)

Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A id \in Claims : WF_vars(Send(id)) /\ WF_vars(Receive(id)) /\ WF_vars(Apply(id))

OnlyVerified ==
    /\ sent \subseteq committed /\ committed \subseteq wallet
    /\ inbox \subseteq {<<Owner(id), id>> : id \in sent}
    /\ \A id \in Claims : consumes[id] = (IF <<Owner(id), id>> \in inbox THEN 1 ELSE 0)

CountMatchesNotices ==
    Cardinality(inbox) = Cardinality({i \in Claims : consumes[i] = 1})

EventuallyVisible ==
    \A id \in Claims : (id \in committed) ~> (<<Owner(id), id>> \in inbox)
====
