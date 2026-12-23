---- MODULE CouponStockIncrease ----
EXTENDS Integers, FiniteSets
CONSTANT Initial
ASSUME Initial > 0
Keys == 1..2
Operators == {1, 2}
Deltas == {1, 2}
Live == {"prepared", "active"}
Entry(user, amount, previous) == [user |-> user, amount |-> amount, prior |-> previous, result |-> previous + amount]
Empty == Entry(0, 0, 0)
Reply(k, user, amount, status, value) ==
    [key |-> k, user |-> user, amount |-> amount, status |-> status, value |-> value]
VARIABLES total, ledger, pending, phase, marker, stock, held, issued, reply
vars == <<total, ledger, pending, phase, marker, stock, held, issued, reply>>
Registered == {k \in Keys : ledger[k] # Empty}
Init ==
    /\ total = Initial /\ ledger = [k \in Keys |-> Empty] /\ pending = {}
    /\ phase \in {"draft", "legacy", "active"}
    /\ marker = IF phase = "active" THEN Initial ELSE 0
    /\ stock = IF phase = "draft" THEN -1 ELSE Initial
    /\ held = 0 /\ issued = 0 /\ reply = Reply(0, 0, 0, "none", 0)

BindInterrupted ==
    /\ phase = "legacy" /\ Registered = {} /\ marker = 0
    /\ phase' \in {"legacy", "active"} /\ marker' = IF phase' = "active" THEN total ELSE 0
    /\ reply' = Reply(0, 0, 0, "bindFailed", 0)
    /\ UNCHANGED <<total, ledger, pending, stock, held, issued>>
BindLegacy ==
    /\ phase = "legacy" /\ Registered = {} /\ marker = 0
    /\ phase' = "active" /\ marker' = total
    /\ UNCHANGED <<total, ledger, pending, stock, held, issued, reply>>
Register(k, user, amount) ==
    /\ user \in Operators /\ k \notin Registered /\ phase \notin {"legacy", "ended"}
    /\ ledger' = [ledger EXCEPT ![k] = Entry(user, amount, total)]
    /\ pending' = pending \cup {k} /\ total' = total + amount
    /\ reply' = Reply(k, user, amount, "registered", total')
    /\ UNCHANGED <<phase, marker, stock, held, issued>>
Lookup(k, user, amount) ==
    /\ (user = 0 \/ k \in Registered)
    /\ reply' = IF user = 0 THEN Reply(k, user, amount, "forbidden", 0)
                ELSE IF user = ledger[k].user /\ amount = ledger[k].amount
                     THEN Reply(k, user, amount, "replayed", ledger[k].result)
                     ELSE Reply(k, user, amount, "conflict", 0)
    /\ UNCHANGED <<total, ledger, pending, phase, marker, stock, held, issued>>

Prepare ==
    /\ phase = "draft" /\ phase' = "prepared"
    /\ marker' = total /\ stock' = total
    /\ UNCHANGED <<total, ledger, pending, held, issued, reply>>
Activate ==
    /\ phase = "prepared" /\ phase' = "active"
    /\ UNCHANGED <<total, ledger, pending, marker, stock, held, issued, reply>>
Project(k) ==
    /\ k \in pending /\ phase \in Live /\ marker = ledger[k].prior
    /\ stock' = stock + ledger[k].amount /\ marker' = ledger[k].result
    /\ UNCHANGED <<total, ledger, pending, phase, held, issued, reply>>
Confirm(k) ==
    /\ k \in pending
    /\ (phase \in {"draft", "ended"} \/ (phase \in Live /\ marker >= ledger[k].result))
    /\ pending' = pending \ {k}
    /\ UNCHANGED <<total, ledger, phase, marker, stock, held, issued, reply>>
Progress == \E k \in Keys : Project(k) \/ Confirm(k)
Reserve ==
    /\ phase \in {"active", "legacy"} /\ stock > 0 /\ held = 0
    /\ stock' = stock - 1 /\ held' = 1
    /\ UNCHANGED <<total, ledger, pending, phase, marker, issued, reply>>
Persist ==
    /\ held = 1 /\ held' = 0 /\ issued' = issued + 1
    /\ UNCHANGED <<total, ledger, pending, phase, marker, stock, reply>>
Release ==
    /\ held = 1 /\ held' = 0 /\ stock' = IF stock = -1 THEN -1 ELSE stock + 1
    /\ UNCHANGED <<total, ledger, pending, phase, marker, issued, reply>>
Loss ==
    /\ phase \in Live \cup {"legacy"} /\ phase' = "frozen"
    /\ marker' = 0 /\ stock' \in {-1, stock}
    /\ UNCHANGED <<total, ledger, pending, held, issued, reply>>
Reconcile ==
    /\ phase \in Live /\ held = 0 /\ marker < total
    /\ marker' = total /\ stock' = total - issued
    /\ UNCHANGED <<total, ledger, pending, phase, held, issued, reply>>
ReviewedRecovery ==
    /\ phase = "frozen" /\ held = 0
    /\ phase' = "prepared" /\ marker' = total /\ stock' = total - issued
    /\ UNCHANGED <<total, ledger, pending, held, issued, reply>>
End ==
    /\ phase # "ended" /\ phase' = "ended"
    /\ UNCHANGED <<total, ledger, pending, marker, stock, held, issued, reply>>
Next ==
    \/ \E k \in Keys, user \in Operators \cup {0}, amount \in Deltas : Register(k, user, amount) \/ Lookup(k, user, amount)
    \/ BindInterrupted \/ BindLegacy \/ Prepare \/ Activate \/ Progress \/ Reserve \/ Persist \/ Release \/ Loss \/ Reconcile \/ ReviewedRecovery \/ End
Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)
TotalOnce == total = Initial + ledger[1].amount + ledger[2].amount /\ pending \subseteq Registered
DistinctIncrements ==
    \A a, b \in Registered : a # b => ledger[a].result <= ledger[b].prior \/ ledger[b].result <= ledger[a].prior
ExactReceipt ==
    reply.status \in {"registered", "replayed"} =>
        /\ reply.key \in Registered /\ reply.user \in Operators
        /\ reply.value = ledger[reply.key].result /\ reply.amount = ledger[reply.key].amount
        /\ reply.user = ledger[reply.key].user
PrivateConflict == reply.status \in {"forbidden", "conflict"} => reply.value = 0
StockConserved ==
    /\ held \in 0..1 /\ issued + held <= total /\ marker <= total
    /\ (phase \in Live => stock >= 0 /\ stock + held + issued = marker)
    /\ (phase = "legacy" => stock + held + issued = total)
    /\ (phase \in Live /\ pending = {} => marker = total)
BaselineBeforeRegistration == (phase = "legacy" \/ reply.status = "bindFailed") => Registered = {}
RecoveryEnabled == (pending # {} /\ phase # "frozen") => ENABLED Progress
OutOfOrderDefers ==
    \A k \in pending : (phase \in Live /\ marker < ledger[k].prior) => ~ENABLED (Project(k) \/ Confirm(k))
ImmutableReceipts == [][\A k \in Registered : ledger'[k] = ledger[k]]_vars
OnlyReviewedRecovery == [][(phase = "frozen" /\ phase' \in Live) => ReviewedRecovery]_vars
StableProjectionCompletes == (<>[](phase # "frozen")) => (<>[](pending = {}))
BucketDistributionSafe == total >= Initial /\ issued + held <= total
====
