---- MODULE CouponDeliverySignals ----
EXTENDS Naturals, FiniteSets
Items == {1, 2}
Keys == {<<1, 1, 1>>, <<1, 1, 2>>, <<1, 2, 1>>, <<2, 1, 1>>}
Owner(id) == <<1, 1, id>>
VARIABLES wallet, confirmed, waiting, sent, response, call
vars == <<wallet, confirmed, waiting, sent, response, call>>
Init ==
  /\ wallet = {} /\ confirmed = {} /\ waiting = {} /\ sent = {}
  /\ response = "none" /\ call \in Keys

Observe ==
  /\ response = "none"
  /\ waiting' = {call} /\ response' = "pending"
  /\ UNCHANGED <<wallet, confirmed, sent, call>>

Materialize(id) ==
  /\ wallet' = wallet \cup {id}
  /\ UNCHANGED <<waiting, confirmed, sent, response, call>>

Commit(batch, changed) ==
  /\ batch \subseteq wallet /\ changed \subseteq batch \ confirmed
  /\ confirmed' = confirmed \cup changed
  /\ sent' = IF Cardinality(changed) = Cardinality(batch)
             THEN sent \cup {Owner(id) : id \in batch} ELSE sent
  /\ UNCHANGED <<wallet, waiting, response, call>>

Notify ==
  /\ call \in waiting \cap sent
  /\ response' = "delivered" /\ waiting' = {}
  /\ UNCHANGED <<wallet, confirmed, sent, call>>

Timeout ==
  /\ call \in waiting
  /\ waiting' = {} /\ response' = "lookup"
  /\ UNCHANGED <<wallet, confirmed, sent, call>>

LoseNotification ==
  /\ sent' = {}
  /\ UNCHANGED <<wallet, confirmed, response, waiting, call>>

Next ==
  \/ Observe \/ LoseNotification \/ Notify \/ Timeout
  \/ \E id \in Items : Materialize(id)
  \/ \E batch \in SUBSET Items : \E credited \in SUBSET batch : Commit(batch, credited)

Spec == Init /\ [][Next]_vars /\ WF_vars(Timeout)
AfterCommitOnly ==
  /\ confirmed \subseteq wallet
  /\ sent \subseteq {Owner(id) : id \in confirmed}
  /\ (response = "delivered" => call \in {Owner(id) : id \in confirmed})
Bounded == waiting \subseteq {call} /\ (response = "pending") = (call \in waiting)
FallBackIsTerminal == [][response = "lookup" => response' = "lookup"]_vars
EventuallyReleased == [](response = "pending" => <>(waiting = {}))
====
