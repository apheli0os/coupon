---- MODULE CouponClaimClient ----
EXTENDS Naturals, Sequences

CONSTANT MaxPolls
Tabs == {1, 2}
VARIABLES kind, sameSession, saved, viewed, posts, accepted, completed, delayed, polls, earlyKey, recheckKey, expedited
vars == <<kind, sameSession, saved, viewed, posts, accepted, completed, delayed, polls, earlyKey, recheckKey, expedited>>
Done == IF kind = "claim" THEN "DELIVERED" ELSE "APPLIED"
Amounts == IF kind = "claim" THEN {0} ELSE {1, 2}
Intent(key, amount, round, state) == [key |-> key, amount |-> amount, round |-> round, state |-> state]
Empty == Intent(0, 0, 0, "EMPTY")
Unresolved == saved.state \in {"UNKNOWN", "PENDING"}
CanStart == saved.state \in {"EMPTY", "REFUSED", Done}
ServerState == IF saved.key \in completed THEN Done
               ELSE IF saved.key \in accepted THEN "PENDING" ELSE "UNKNOWN"

Init ==
    /\ earlyKey = 0 /\ recheckKey = 0
    /\ kind \in {"claim", "increase"} /\ sameSession = TRUE
    /\ saved = Empty /\ viewed = [tab \in Tabs |-> Empty] /\ posts = <<>>
    /\ accepted = {} /\ completed = {} /\ delayed = Empty /\ polls = 0 /\ expedited = {}

SaveAndPost(tab, next) ==
    /\ sameSession /\ viewed[tab] = saved
    /\ saved' = next /\ viewed' = [viewed EXCEPT ![tab] = next]
    /\ posts' = Append(posts, <<next.key, next.amount>>)
    /\ polls' = 0 /\ earlyKey' = 0 /\ recheckKey' = 0
    /\ UNCHANGED <<kind, sameSession, accepted, completed, delayed, expedited>>

NewAction(tab, amount) ==
    /\ CanStart /\ saved.key < 2
    /\ SaveAndPost(tab, Intent(saved.key + 1, amount, 1, "UNKNOWN"))

ManualRetry(tab, amount) ==
    /\ Unresolved /\ saved.round = 1 /\ amount = saved.amount
    /\ kind = "increase" \/ saved.state = "UNKNOWN"
    /\ SaveAndPost(tab, [saved EXCEPT !.round = 2])

ServerAccept ==
    /\ Unresolved /\ saved.key \notin accepted
    /\ accepted' = accepted \cup {saved.key}
    /\ UNCHANGED <<kind, sameSession, saved, viewed, posts, completed, delayed, polls, earlyKey, recheckKey, expedited>>

ServerComplete ==
    /\ saved.key \in accepted \ completed
    /\ saved.state # "EXPIRED_UNDELIVERED"
    /\ completed' = completed \cup {saved.key}
    /\ UNCHANGED <<kind, sameSession, saved, viewed, posts, accepted, delayed, polls, earlyKey, recheckKey, expedited>>

Observe(tab, next) ==
    /\ sameSession
    /\ saved' = next /\ viewed' = [viewed EXCEPT ![tab] = next]
    /\ UNCHANGED <<kind, sameSession, posts, accepted, completed>>

Poll(tab) ==
    /\ kind = "claim" /\ Unresolved /\ polls < MaxPolls
    /\ Observe(tab, [saved EXCEPT !.state = ServerState])
    /\ IF polls = 0 /\ earlyKey = saved.key /\ saved.state = "PENDING" /\ ServerState = "PENDING"
       THEN recheckKey' \in {0, earlyKey} ELSE UNCHANGED recheckKey
    /\ polls' = polls + 1 /\ UNCHANGED <<delayed, earlyKey, expedited>>

Expedite(tab) ==
    /\ kind = "claim" /\ saved.state = "PENDING" /\ saved.key \in accepted
    /\ viewed[tab] = saved
    /\ Observe(tab, [saved EXCEPT !.state = ServerState])
    /\ expedited' = IF saved.key \in completed THEN expedited ELSE expedited \cup {saved.key}
    /\ UNCHANGED <<delayed, polls, earlyKey, recheckKey>>

FirstDeliveryReply ==
    /\ kind = "claim" /\ sameSession /\ saved.round = 1 /\ saved.state = "UNKNOWN"
    /\ saved.key \in accepted /\ polls = 0 /\ delayed = Empty
    /\ delayed' = [saved EXCEPT !.state = "PENDING"]
    /\ UNCHANGED <<kind, sameSession, saved, viewed, posts, accepted, completed, polls, earlyKey, recheckKey, expedited>>

CaptureReply ==
    /\ sameSession /\ Unresolved /\ delayed = Empty /\ saved.key \in accepted
    /\ delayed' = [saved EXCEPT !.state = ServerState]
    /\ UNCHANGED <<kind, sameSession, saved, viewed, posts, accepted, completed, polls, earlyKey, recheckKey, expedited>>

Receive(tab) ==
    /\ delayed # Empty
    /\ IF kind = "claim" /\ saved.key = delayed.key /\ saved.round = 1 /\ polls = 0
          /\ saved.state = "UNKNOWN" /\ delayed.state = "PENDING"
       THEN earlyKey' \in {0, saved.key} ELSE UNCHANGED earlyKey
    /\ Observe(tab, IF saved.key = delayed.key /\ Unresolved
                    THEN [saved EXCEPT !.state = delayed.state] ELSE saved)
    /\ delayed' = Empty /\ UNCHANGED <<polls, recheckKey, expedited>>

Reject(tab) ==
    /\ Unresolved /\ (saved.key \notin accepted \/ saved.round = 2)
    /\ Observe(tab, IF saved.round = 1 THEN [saved EXCEPT !.state = "REFUSED"] ELSE saved)
    /\ UNCHANGED <<delayed, polls, earlyKey, recheckKey, expedited>>

RedisTerminalRefusal(tab) ==
    /\ kind = "claim" /\ saved.state = "UNKNOWN" /\ saved.round = 2 /\ saved.key \notin accepted
    /\ Observe(tab, [saved EXCEPT !.state = "REFUSED"])
    /\ UNCHANGED <<delayed, polls, earlyKey, recheckKey, expedited>>

RedisUndeliveredExpiry(tab) ==
    /\ kind = "claim" /\ Unresolved /\ saved.key \in accepted \ completed
    /\ Observe(tab, [saved EXCEPT !.state = "EXPIRED_UNDELIVERED"])
    /\ UNCHANGED <<delayed, polls, earlyKey, recheckKey, expedited>>

Throttled(tab) ==
    /\ kind = "claim" /\ Unresolved
    /\ Observe(tab, saved)
    /\ UNCHANGED <<delayed, polls, earlyKey, recheckKey, expedited>>

Conflict(tab) ==
    /\ Unresolved /\ Observe(tab, [saved EXCEPT !.state = "CONFLICT"])
    /\ UNCHANGED <<delayed, polls, earlyKey, recheckKey, expedited>>

ReplaceSession ==
    /\ sameSession' = ~sameSession /\ delayed' = Empty /\ earlyKey' = 0 /\ recheckKey' = 0
    /\ UNCHANGED <<kind, saved, viewed, posts, accepted, completed, polls, expedited>>

Reload(tab) ==
    /\ sameSession /\ viewed' = [viewed EXCEPT ![tab] = saved]
    /\ polls' = 0 /\ delayed' = Empty /\ earlyKey' = 0 /\ recheckKey' = 0
    /\ UNCHANGED <<kind, sameSession, saved, posts, accepted, completed, expedited>>

Next ==
    \/ ServerAccept \/ ServerComplete \/ FirstDeliveryReply \/ CaptureReply \/ ReplaceSession
    \/ \E tab \in Tabs : Poll(tab) \/ Expedite(tab) \/ Receive(tab) \/ Reject(tab) \/ Conflict(tab) \/ Reload(tab) \/ Throttled(tab)
    \/ \E tab \in Tabs : RedisTerminalRefusal(tab) \/ RedisUndeliveredExpiry(tab)
    \/ \E tab \in Tabs, amount \in Amounts : NewAction(tab, amount) \/ ManualRetry(tab, amount)
Spec == Init /\ [][Next]_vars

StableAmount ==
    \A i, j \in 1..Len(posts) : posts[i][1] = posts[j][1] => posts[i][2] = posts[j][2]
StableKey == saved.key # 0 => posts[Len(posts)] = <<saved.key, saved.amount>>
NoFalseSuccess == saved.state = Done => saved.key \in completed
NoFalseRefusal == saved.state = "REFUSED" => (saved.round = 1 \/ kind = "claim") /\ saved.key \notin accepted
RepeatRefusalNeedsFinalDecision == [][
    (saved.state # "REFUSED" /\ saved'.state = "REFUSED" /\ saved'.round = 2) =>
        (\E tab \in Tabs : RedisTerminalRefusal(tab))
]_vars
BoundedReads == polls \in 0..MaxPolls
EarlyOnlyAfterAcceptance ==
    earlyKey # 0 => kind = "claim" /\ sameSession /\ saved.key = earlyKey /\ saved.round = 1 /\ earlyKey \in accepted
EarlyReadIsNotAnotherPost ==
    [][(earlyKey # 0 /\ polls' > polls) => UNCHANGED <<posts, accepted, completed>>]_vars
FirstDelay == IF earlyKey = 0 THEN 800 ELSE 400
SecondDelay == IF earlyKey = 0 THEN 1600 ELSE IF recheckKey = 0 THEN 2000 ELSE 800
ThirdDelay == IF recheckKey = 0 THEN 3200 ELSE 4400
PreservedRetryBudget ==
    /\ FirstDelay + SecondDelay + ThirdDelay = 5600
    /\ (FirstDelay = 400 => earlyKey # 0)
    /\ (recheckKey = 0 => FirstDelay + SecondDelay = 2400)
    /\ (recheckKey # 0 => polls > 0 /\ recheckKey = earlyKey /\ recheckKey = saved.key /\ sameSession)
AdvanceRequiresConfirmedPending ==
    [][recheckKey' # 0 /\ recheckKey = 0 =>
        /\ polls = 0 /\ polls' = 1 /\ ServerState = "PENDING" /\ saved.state = "PENDING"
        /\ saved'.state = "PENDING" /\ earlyKey = saved.key /\ UNCHANGED posts]_vars
ReadRecovery == sameSession /\ kind = "claim" /\ Unresolved /\ polls < MaxPolls => ENABLED Poll(1)
StaleTabCannotSubmit ==
    \A tab \in Tabs, amount \in Amounts :
        viewed[tab] # saved => ~ENABLED (NewAction(tab, amount) \/ ManualRetry(tab, amount))
BoundSession == [][(saved' # saved \/ posts' # posts) => sameSession]_vars
NoRotationWhileUncertain == [][~CanStart => saved'.key = saved.key]_vars
ThrottleKeepsReceipt == [][(\E tab \in Tabs : Throttled(tab)) => UNCHANGED <<saved, posts, accepted, completed>>]_vars
TerminalCannotRegress == [][(saved.state = Done /\ saved'.key = saved.key) => saved'.state = Done]_vars
UndeliveredExpiryCannotRegress == [][saved.state = "EXPIRED_UNDELIVERED" => saved' = saved]_vars
DeliveredResponseRequiresCommit ==
    delayed.state = "DELIVERED" => delayed.key \in completed
FirstReplyPreservesIntent ==
    [][FirstDeliveryReply => UNCHANGED <<saved, posts, accepted, completed, polls>>]_vars
ExplicitOnly == [][posts' # posts =>
    (\E tab \in Tabs, amount \in Amounts : NewAction(tab, amount) \/ ManualRetry(tab, amount))]_vars
ExpediteOnlyAccepted == \A k \in expedited : k \in accepted
DeliveredReadOnly == [][(\E tab \in Tabs : Expedite(tab)) /\ saved.key \in completed =>
    saved'.state = Done /\ UNCHANGED <<expedited, posts, polls, accepted, completed>>]_vars
ExpediteNeverPosts == [][(\E tab \in Tabs : Expedite(tab)) => UNCHANGED <<posts, accepted, completed>>]_vars
====
