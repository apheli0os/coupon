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
  /\ response \in {"none", "scheduled", "readPending"} /\ call \in Keys
  /\ budget = 0 /\ admission \in {0,75,119,120,149,150,249,250,300,450}

AdmissionComplete ==
  /\ response = "scheduled"
  /\ response' \in {"none", "refused"}
  /\ UNCHANGED <<deadline, wallet, confirmed, waiting, sent, call, admission, budget>>

ReadyWithoutGrant == {"refused", "unknown", "expiredUndelivered"}
InlineDecision ==
  /\ response = "none"
  /\ response' \in ReadyWithoutGrant
  /\ UNCHANGED <<deadline, wallet, confirmed, waiting, sent, call, admission, budget>>

InlineReceipt ==
  /\ response = "none"
  /\ call \in {Owner(id) : id \in confirmed}
  /\ response' = "inline"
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

ObserveSignal(available) ==
  /\ response = "readPending"
  /\ IF available /\ admission < 120
     THEN /\ waiting' = {call} /\ response' = "signal"
          /\ budget' = 120 - admission
     ELSE /\ waiting' = {} /\ response' = "lookup" /\ budget' = 0
  /\ UNCHANGED <<deadline, wallet, confirmed, sent, call, admission>>

SignalDeadline ==
  /\ response = "signal"
  /\ response' = "signalExpired" /\ budget' = 0
  /\ UNCHANGED <<deadline, wallet, confirmed, sent, call, admission, waiting>>

Materialize(id) ==
  /\ wallet' = wallet \cup {id}
  /\ UNCHANGED <<deadline, waiting, confirmed, sent, response, call, admission, budget>>

Commit(batch, changed) ==
  /\ batch \subseteq wallet /\ changed \subseteq batch \ confirmed
  /\ confirmed' = confirmed \cup changed
  /\ sent' = IF Cardinality(changed) = Cardinality(batch)
             THEN sent \cup {Owner(id) : id \in batch} ELSE sent
  /\ UNCHANGED <<deadline, wallet, waiting, response, call, admission, budget>>

ConfirmWallet(id) ==
  /\ id \in wallet
  /\ confirmed' = confirmed \cup {id}
  /\ sent' = sent \cup {Owner(id)}
  /\ UNCHANGED <<deadline, wallet, waiting, response, call, admission, budget>>

Notify ==
  /\ response \in {"pending", "signal"}
  /\ call \in waiting \cap sent
  /\ response' = "delivered" /\ waiting' = {}
  /\ budget' = 0 /\ UNCHANGED <<deadline, wallet, confirmed, sent, call, admission>>

Timeout ==
  /\ call \in waiting
  /\ waiting' = {} /\ response' = IF response = "pending" THEN "writing" ELSE "lookup"
  /\ budget' = 0 /\ UNCHANGED <<deadline, wallet, confirmed, sent, call, admission>>

NoSlot ==
  /\ response = "none"
  /\ response' = "writing"
  /\ UNCHANGED <<deadline, wallet, confirmed, waiting, sent, call, admission, budget>>

OriginalRequest(id) == IF id = 1 THEN "A" ELSE "B"
RecentReceipt(owner, request) ==
  {id \in Items : Owner(id) = owner /\ owner \in sent /\ OriginalRequest(id) = request}
AtWrite(buyer, request, valid) ==
  IF valid /\ buyer = call /\ RecentReceipt(buyer, request) # {} THEN "refreshed" ELSE "lookup"

WritePending ==
  /\ response = "writing"
  /\ \E buyer \in Keys, request \in {"A", "B", "unseen"}, valid \in BOOLEAN :
       response' = AtWrite(buyer, request, valid)
  /\ UNCHANGED <<deadline, wallet, confirmed, waiting, sent, call, admission, budget>>

LoseNotification ==
  /\ sent' = {}
  /\ UNCHANGED <<deadline, wallet, confirmed, response, waiting, call, admission, budget>>

Next ==
  \/ AdmissionComplete \/ InlineDecision \/ InlineReceipt \/ ObserveConfirmed \/ Observe \/ LoseNotification \/ Notify \/ Timeout
  \/ NoSlot \/ WritePending
  \/ \E available \in BOOLEAN : ObserveSignal(available)
  \/ SignalDeadline
  \/ \E id \in Items : Materialize(id) \/ ConfirmWallet(id)
  \/ \E batch \in SUBSET Items : \E credited \in SUBSET batch : Commit(batch, credited)

Spec == Init /\ [][Next]_vars /\ WF_vars(Timeout) /\ WF_vars(WritePending)
RefreshSafety ==
  /\ (response = "refreshed" => call \in {Owner(id) : id \in confirmed \cap wallet})
  /\ \A buyer \in Keys, request \in {"A", "B", "unseen"}, valid \in BOOLEAN :
       AtWrite(buyer, request, valid) = "refreshed" =>
         /\ valid /\ buyer = call /\ call \in sent
         /\ \E id \in confirmed \cap wallet : Owner(id) = call /\ OriginalRequest(id) = request
RefreshOnce == [][
  /\ (response # "refreshed" /\ response' = "refreshed" =>
        /\ response = "writing" /\ call \in sent
        /\ UNCHANGED <<wallet, confirmed, waiting, sent, call, admission, budget>>)
  /\ (response = "refreshed" => response' = "refreshed")
]_vars
PendingWritten == [](response = "writing" => <>(response \in {"lookup","refreshed"}))
RecentReceiptSafety ==
  \A owner \in Keys, request \in {"A", "B", "unseen"} :
    LET hit == RecentReceipt(owner, request)
    IN /\ Cardinality(hit) <= 1
       /\ hit \subseteq (wallet \cap confirmed)
       /\ \A id \in hit : owner = Owner(id) /\ request = OriginalRequest(id)
AfterCommitOnly ==
  /\ confirmed \subseteq wallet
  /\ sent \subseteq {Owner(id) : id \in confirmed}
  /\ (response = "delivered" => call \in {Owner(id) : id \in confirmed})
InlineReceiptSafety ==
  response = "inline" =>
    /\ waiting = {} /\ budget = 0
    /\ call \in {Owner(id) : id \in confirmed \cap wallet}
InlineDoesNotWake == [][
  /\ (response # "inline" /\ response' = "inline" =>
        /\ response = "none"
        /\ UNCHANGED <<wallet, confirmed, waiting, sent, call, admission, budget>>)
  /\ (response = "inline" => response' = "inline")
]_vars
ObserveAfterAdmission == [][
  /\ (response # "pending" /\ response' = "pending" => response = "none")
  /\ (response # "signal" /\ response' = "signal" => response = "readPending" /\ admission < 120)
]_vars
CommittedWakeOnly == [][
  response # "delivered" /\ response' = "delivered" =>
     /\ response \in {"none", "pending", "signal"}
     /\ call \in sent
     /\ call \in {Owner(id) : id \in confirmed}
     /\ waiting' = {} /\ budget' = 0
]_vars
RefusalIsTerminal == [][response = "refused" => response' = "refused"]_vars
InlineDecisionIsFinal == [][
  /\ (response \in ReadyWithoutGrant => response' = response)
  /\ (response' \in ReadyWithoutGrant => waiting' = {} /\ budget' = 0)
]_vars
Bounded == waiting \subseteq {call} /\ (response \in {"pending", "signal", "signalExpired"}) = (call \in waiting)
GraceBound ==
  /\ ((waiting = {} \/ response = "signalExpired") = (budget = 0))
  /\ (response = "pending" => budget \in 100..deadline)
  /\ (budget > 100 => admission + budget <= deadline)
SignalBound == response = "signal" => (budget \in 1..120 /\ admission + budget = 120)
DefaultUnchanged == deadline = 250 => budget <= 250
NoExtraAfterDeadline == admission >= deadline - 100 => budget <= 100
FallBackIsTerminal == [][response = "lookup" => response' = "lookup"]_vars
EventuallyReleased == [](waiting # {} => <>(waiting = {}))
====
