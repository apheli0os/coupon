---- MODULE CouponDeliverySignals ----
EXTENDS Naturals, FiniteSets
CONSTANT Deadlines
Items == {1, 2}
Keys == {<<1, 1, 1>>, <<1, 1, 2>>, <<1, 2, 1>>, <<2, 1, 1>>}
Owner(id) == <<1, 1, id>>
VARIABLES deadline, wallet, confirmed, waiting, sent, response, call, admission, budget
vars == <<deadline, wallet, confirmed, waiting, sent, response, call, admission, budget>>
WaitBudget(spent) == IF spent < deadline - 100 THEN deadline - spent ELSE 100
Init ==
  /\ deadline \in Deadlines
  /\ wallet = {} /\ confirmed = {} /\ waiting = {} /\ sent = {}
  /\ response \in {"none", "scheduled"} /\ call \in Keys /\ budget = 0 /\ admission \in {0,75,149,150,249,250,300,450}

AdmissionComplete ==
  /\ response = "scheduled"
  /\ response' \in {"none", "refused"}
  /\ UNCHANGED <<deadline, wallet, confirmed, waiting, sent, call, admission, budget>>

ObserveConfirmed ==
  /\ response = "none" /\ call \in sent
  /\ response' = "delivered" /\ waiting' = {} /\ budget' = 0
  /\ UNCHANGED <<deadline, wallet, confirmed, sent, call, admission>>

Observe ==
  /\ response = "none"
  /\ waiting' = {call} /\ response' = "pending"
  /\ budget' \in {100, WaitBudget(admission)} /\ UNCHANGED admission
  /\ UNCHANGED <<deadline, wallet, confirmed, sent, call>>

Materialize(id) ==
  /\ wallet' = wallet \cup {id}
  /\ UNCHANGED <<deadline, waiting, confirmed, sent, response, call, admission, budget>>

Commit(batch, changed) ==
  /\ batch \subseteq wallet /\ changed \subseteq batch \ confirmed
  /\ confirmed' = confirmed \cup changed
  /\ sent' = IF Cardinality(changed) = Cardinality(batch)
             THEN sent \cup {Owner(id) : id \in batch} ELSE sent
  /\ UNCHANGED <<deadline, wallet, waiting, response, call, admission, budget>>

Notify ==
  /\ call \in waiting \cap sent
  /\ response' = "delivered" /\ waiting' = {}
  /\ budget' = 0 /\ UNCHANGED <<deadline, wallet, confirmed, sent, call, admission>>

Timeout ==
  /\ call \in waiting
  /\ waiting' = {} /\ response' = "lookup"
  /\ budget' = 0 /\ UNCHANGED <<deadline, wallet, confirmed, sent, call, admission>>

LoseNotification ==
  /\ sent' = {}
  /\ UNCHANGED <<deadline, wallet, confirmed, response, waiting, call, admission, budget>>

Next ==
  \/ AdmissionComplete \/ ObserveConfirmed \/ Observe \/ LoseNotification \/ Notify \/ Timeout
  \/ \E id \in Items : Materialize(id)
  \/ \E batch \in SUBSET Items : \E credited \in SUBSET batch : Commit(batch, credited)

Spec == Init /\ [][Next]_vars /\ WF_vars(Timeout)
AfterCommitOnly ==
  /\ confirmed \subseteq wallet
  /\ sent \subseteq {Owner(id) : id \in confirmed}
  /\ (response = "delivered" => call \in {Owner(id) : id \in confirmed})
ObserveAfterAdmission == [][response # "pending" /\ response' = "pending" => response = "none"]_vars
CommittedWakeOnly == [][
  response # "delivered" /\ response' = "delivered" =>
     /\ response \in {"none", "pending"}
     /\ call \in sent
     /\ call \in {Owner(id) : id \in confirmed}
     /\ waiting' = {} /\ budget' = 0
]_vars
RefusalIsTerminal == [][response = "refused" => response' = "refused"]_vars
Bounded == waiting \subseteq {call} /\ (response = "pending") = (call \in waiting)
GraceBound ==
  /\ ((waiting = {}) = (budget = 0))
  /\ (waiting # {} => budget \in 100..deadline)
  /\ (budget > 100 => admission + budget <= deadline)
DefaultUnchanged == deadline = 250 => budget <= 250
NoExtraAfterDeadline == admission >= deadline - 100 => budget <= 100
FallBackIsTerminal == [][response = "lookup" => response' = "lookup"]_vars
EventuallyReleased == [](response = "pending" => <>(waiting = {}))
====
