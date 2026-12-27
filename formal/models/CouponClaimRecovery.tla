---- MODULE CouponClaimRecovery ----
EXTENDS Naturals, FiniteSets

CONSTANTS Ids, Users, Owner, Capacity, UserLimit
VARIABLES phase, stock, claims, due, messages, coupons, acknowledged, credits
vars == <<phase, stock, claims, due, messages, coupons, acknowledged, credits>>

Init ==
    /\ phase = [i \in Ids |-> "new"]
    /\ stock = Capacity
    /\ claims = [u \in Users |-> 0]
    /\ due = {}
    /\ messages = {}
    /\ coupons = {}
    /\ credits = {}
    /\ acknowledged = {}

Reserve(i) ==
    /\ phase[i] = "new" /\ stock > 0 /\ claims[Owner[i]] < UserLimit
    /\ phase' = [phase EXCEPT ![i] = "pending"]
    /\ stock' = stock - 1
    /\ claims' = [claims EXCEPT ![Owner[i]] = @ + 1]
    /\ due' = due \cup {i}
    /\ UNCHANGED <<messages, coupons, acknowledged>>

BeginDispatch(i) ==
    /\ phase[i] = "pending"
    /\ phase' = [phase EXCEPT ![i] = "dispatching"]
    /\ UNCHANGED <<stock, claims, due, messages, coupons, acknowledged>>

Dispatch(i) ==
    /\ phase[i] \in {"dispatching", "processing", "complete"} /\ i \notin messages
    /\ messages' = messages \cup {i}
    /\ UNCHANGED <<phase, stock, claims, due, coupons, acknowledged>>

Ack(i) ==
    /\ i \in messages /\ phase[i] \in {"dispatching", "processing", "complete"}
    /\ acknowledged' = acknowledged \cup {i}
    /\ UNCHANGED <<phase, stock, claims, due, messages, coupons>>

Claim(i) ==
    /\ phase[i] = "dispatching" /\ i \in due
    /\ phase' = [phase EXCEPT ![i] = "processing"]
    /\ UNCHANGED <<stock, claims, due, messages, coupons, acknowledged>>

Release(i) ==
    /\ i \in due
    /\ phase' = [phase EXCEPT ![i] = "released"]
    /\ due' = due \ {i}
    /\ stock' = stock + 1
    /\ claims' = [claims EXCEPT ![Owner[i]] = @ - 1]
    /\ UNCHANGED <<messages, coupons, acknowledged>>

ExpireUnstarted(i) == phase[i] = "pending" /\ Release(i)
RejectSend(i) == phase[i] = "dispatching" /\ i \notin acknowledged /\ Release(i)

Persist(i) ==
    /\ phase[i] = "processing" /\ i \in due /\ i \notin coupons
    /\ coupons' = coupons \cup {i}
    /\ UNCHANGED <<phase, stock, claims, due, messages, acknowledged>>

Finish(i) ==
    /\ phase[i] = "processing" /\ i \in credits
    /\ phase' = [phase EXCEPT ![i] = "complete"]
    /\ due' = due \ {i}
    /\ UNCHANGED <<stock, claims, messages, coupons, acknowledged>>

ClaimPage(page) ==
    /\ phase' = [i \in Ids |-> IF i \in page \cap due /\ phase[i] \in {"dispatching", "processing"}
                                  THEN "processing" ELSE phase[i]]
    /\ UNCHANGED <<stock, claims, due, messages, coupons, acknowledged>>
PersistPage(page) ==
    /\ coupons' = coupons \cup {i \in page \cap due : phase[i] = "processing"}
    /\ UNCHANGED <<phase, stock, claims, due, messages, acknowledged>>
CompletePage(page) ==
    /\ LET done == {i \in page \cap credits : phase[i] = "processing"} IN
         /\ phase' = [i \in Ids |-> IF i \in done THEN "complete" ELSE phase[i]]
         /\ due' = due \ done
    /\ UNCHANGED <<stock, claims, messages, coupons, acknowledged>>
ClaimNext ==
        \/ \E i \in Ids : Reserve(i) \/ BeginDispatch(i) \/ Dispatch(i) \/ Ack(i) \/ Claim(i)
                             \/ ExpireUnstarted(i) \/ RejectSend(i) \/ Persist(i) \/ Finish(i)
        \/ \E page \in SUBSET Ids : ClaimPage(page) \/ PersistPage(page) \/ CompletePage(page)
Credit(i) ==
    /\ i \in coupons /\ i \notin credits
    /\ credits' = credits \cup {i}
    /\ UNCHANGED <<phase, stock, claims, due, messages, coupons, acknowledged>>
Next == (ClaimNext /\ UNCHANGED credits) \/ \E i \in Ids : Credit(i)
Settlement(i) == ((ExpireUnstarted(i) \/ Claim(i) \/ Persist(i) \/ Finish(i)) /\ UNCHANGED credits) \/ Credit(i)
Spec == Init /\ [][Next]_vars /\ (\A i \in Ids : WF_vars(Settlement(i)))
Charged == {i \in Ids : phase[i] \in {"pending", "dispatching", "processing", "complete"}}
Recoverable == due = {i \in Ids : phase[i] \in {"pending", "dispatching", "processing"}}
Inventory == stock + Cardinality(Charged) = Capacity
PerUser == \A u \in Users : claims[u] = Cardinality({i \in Charged : Owner[i] = u}) /\ claims[u] <= UserLimit
NoGrantAfterRelease == \A i \in coupons : phase[i] \in {"processing", "complete"}
CreditsRequireWallet == credits \subseteq coupons
AcknowledgedEventuallyCredited == \A i \in Ids : (i \in acknowledged) ~> (i \in credits)
CompletedClaimsCredited == \A i \in Ids : phase[i] = "complete" => i \in credits
CompletedClaimsPersisted == \A i \in Ids : phase[i] = "complete" => i \in coupons
NoOrphans == \A i \in Ids : (i \in due) ~> (i \notin due)
ConsumerHandoffPreservesEvidence ==
    [][coupons \subseteq coupons' /\ credits \subseteq credits' /\
       (acknowledged \ credits') \subseteq due']_vars
AcknowledgedNeverReleased == acknowledged \subseteq Charged
AcknowledgedEventuallyGranted == \A i \in Ids : (i \in acknowledged) ~> (i \in coupons)
TestOwners == [i \in 1..3 |-> IF i = 3 THEN 2 ELSE 1]
====
