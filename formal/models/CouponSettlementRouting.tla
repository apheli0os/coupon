---- MODULE CouponSettlementRouting ----
EXTENDS Naturals, FiniteSets

Users == 0..15
Shard(user) == <<(user \div 4) % 2, user % 4>>
Keys == 1..2
KeysFor(user) == {<<user, k>> : k \in Keys}

VARIABLES buyer, booked, request, expired, result
vars == <<buyer, booked, request, expired, result>>

Init ==
    /\ buyer \in Users
    /\ booked \in {0,1,2}
    /\ request \in Keys
    /\ expired \in BOOLEAN
    /\ result = "none"

WalletRoutes == {Shard(buyer)}
JoinedRoutes == {<<w, s>> \in WalletRoutes \X {Shard(buyer)} : w = s}
VisibleSettlement ==
    {key \in KeysFor(buyer) : key[2] = booked /\ <<Shard(buyer),Shard(key[1])>> \in JoinedRoutes}

Lookup ==
    /\ result = "none"
    /\ result' = IF <<buyer,request>> \in VisibleSettlement THEN "replay"
                 ELSE IF expired THEN "expired"
                 ELSE IF booked # 0 THEN "busy" ELSE "new"
    /\ UNCHANGED <<buyer, booked, request, expired>>

Next == Lookup \/ (result # "none" /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Lookup)

SinglePair == Cardinality(JoinedRoutes) = 1 /\ \A route \in JoinedRoutes : route[1] = route[2]
SameRequestAlwaysReplays == result # "none" /\ request = booked => result = "replay"
NoUnrelatedReplay == result = "replay" => booked = request
NoSecondLock == result = "new" => booked = 0 /\ ~expired
EventuallyDecides == <>(result # "none")
====
