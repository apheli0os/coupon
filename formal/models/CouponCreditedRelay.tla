---- MODULE CouponCreditedRelay ----
EXTENDS Naturals, FiniteSets

CONSTANTS ClaimId, MaxLeases

VARIABLES status, enqueueOnCommit, phase, due, leaseToken, lastToken, tickets, messages, completedBy

vars == <<status, enqueueOnCommit, phase, due, leaseToken, lastToken, tickets, messages, completedBy>>
Tokens == 1..MaxLeases

Init ==
    /\ status \in {"unconfirmed", "historical"}
    /\ enqueueOnCommit \in BOOLEAN
    /\ phase = "none"
    /\ due = FALSE
    /\ leaseToken = 0
    /\ lastToken = 0
    /\ tickets = [token \in Tokens |-> "unused"]
    /\ messages = {}
    /\ completedBy = 0

BeginConfirm ==
    /\ status = "unconfirmed"
    /\ status' = "confirming"
    /\ UNCHANGED <<enqueueOnCommit, phase, due, leaseToken, lastToken, tickets, messages, completedBy>>

RollbackConfirm ==
    /\ status = "confirming"
    /\ status' = "unconfirmed"
    /\ UNCHANGED <<enqueueOnCommit, phase, due, leaseToken, lastToken, tickets, messages, completedBy>>

CommitConfirm ==
    /\ status = "confirming"
    /\ status' = "delivered"
    /\ phase' = IF enqueueOnCommit THEN "ready" ELSE "none"
    /\ due' = enqueueOnCommit
    /\ UNCHANGED <<enqueueOnCommit, leaseToken, lastToken, tickets, messages, completedBy>>

Acquire ==
    /\ due
    /\ phase \in {"ready", "leased", "retry"}
    /\ lastToken < MaxLeases
    /\ phase' = "leased"
    /\ due' = FALSE
    /\ leaseToken' = lastToken + 1
    /\ lastToken' = lastToken + 1
    /\ tickets' = [tickets EXCEPT ![lastToken + 1] = "open"]
    /\ UNCHANGED <<status, enqueueOnCommit, messages, completedBy>>

BrokerAccept(token) ==
    /\ tickets[token] = "open"
    /\ <<token, ClaimId>> \notin messages
    /\ messages' = messages \cup {<<token, ClaimId>>}
    /\ UNCHANGED <<status, enqueueOnCommit, phase, due, leaseToken, lastToken, tickets, completedBy>>

BrokerAck(token) ==
    /\ tickets[token] = "open"
    /\ <<token, ClaimId>> \in messages
    /\ tickets' = [tickets EXCEPT ![token] = "ack"]
    /\ UNCHANGED <<status, enqueueOnCommit, phase, due, leaseToken, lastToken, messages, completedBy>>

ReportFailure(token) ==
    /\ tickets[token] = "open"
    /\ tickets' = [tickets EXCEPT ![token] = "failed"]
    /\ UNCHANGED <<status, enqueueOnCommit, phase, due, leaseToken, lastToken, messages, completedBy>>

Crash(token) ==
    /\ tickets[token] \in {"open", "ack", "failed"}
    /\ tickets' = [tickets EXCEPT ![token] = "crashed"]
    /\ UNCHANGED <<status, enqueueOnCommit, phase, due, leaseToken, lastToken, messages, completedBy>>

Finish(token) ==
    /\ tickets[token] \in {"ack", "failed"}
    /\ tickets' = [tickets EXCEPT ![token] = IF @ = "ack" THEN "recorded" ELSE "released"]
    /\ IF token = leaseToken
       THEN /\ phase' = IF tickets[token] = "ack" THEN "sent" ELSE "retry"
            /\ due' = FALSE
            /\ leaseToken' = 0
            /\ completedBy' = IF tickets[token] = "ack" THEN token ELSE 0
       ELSE UNCHANGED <<phase, due, leaseToken, completedBy>>
    /\ UNCHANGED <<status, enqueueOnCommit, lastToken, messages>>

AdvanceClock ==
    /\ phase \in {"leased", "retry"}
    /\ ~due
    /\ due' = TRUE
    /\ UNCHANGED <<status, enqueueOnCommit, phase, leaseToken, lastToken, tickets, messages, completedBy>>

Next ==
    \/ BeginConfirm \/ RollbackConfirm \/ CommitConfirm
    \/ Acquire \/ AdvanceClock
    \/ \E token \in Tokens:
           BrokerAccept(token) \/ BrokerAck(token) \/ ReportFailure(token) \/ Crash(token) \/ Finish(token)

Spec == Init /\ [][Next]_vars

OnlyCommittedDelivery ==
    /\ ((phase # "none" \/ messages # {}) => (status = "delivered" /\ enqueueOnCommit))
    /\ ((status = "delivered" /\ enqueueOnCommit) => phase # "none")

SentOnlyAfterAck ==
    phase = "sent" => /\ completedBy = lastToken
                      /\ <<completedBy, ClaimId>> \in messages
                      /\ tickets[completedBy] = "recorded"
                      /\ leaseToken = 0
                      /\ ~due

StableEventId == \A message \in messages : message[2] = ClaimId

IssuedWorkIsRecoverable ==
    /\ (phase = "leased" /\ ~due) => ENABLED AdvanceClock
    /\ (phase = "retry" /\ ~due) => ENABLED AdvanceClock

DueWorkIsClaimable == (due /\ lastToken < MaxLeases) => ENABLED Acquire

FencedCompletion ==
    [][(\A token \in Tokens : (Finish(token) /\ token # leaseToken) =>
           UNCHANGED <<phase, due, leaseToken, completedBy>>)]_vars

====
