---- MODULE VerifiedRouteQuota ----
EXTENDS Naturals

Buyers == {1, 2}
Routes == {"order", "coupon"}
Keys == Buyers \X Routes
NoKey == <<0, "none">>
Requests == {1, 2}
Responses == {"active", "revoked", "unavailable"}
VARIABLES left, issued, forwarded, outcome, trace
vars == <<left, issued, forwarded, outcome, trace>>
Init ==
    /\ left = [key \in Keys |-> 1]
    /\ issued = [r \in Requests |-> NoKey]
    /\ forwarded = [r \in Requests |-> NoKey]
    /\ outcome = [r \in Requests |-> "new"]
    /\ trace \in [Requests -> {0, 1, 2}]
    /\ \A r \in Requests : trace[r] \in {0, r}

Check(r, key, reply) ==
    /\ outcome[r] = "new"
    /\ LET allowed == reply = "active" /\ left[key] > 0
       IN /\ outcome' = [outcome EXCEPT ![r] = IF allowed THEN "charged"
                                             ELSE IF reply = "active" THEN "denied" ELSE reply]
          /\ issued' = IF allowed THEN [issued EXCEPT ![r] = key] ELSE issued
          /\ left' = IF allowed THEN [left EXCEPT ![key] = @ - 1] ELSE left
          /\ UNCHANGED forwarded
          /\ UNCHANGED trace

Redeem(r, key, fresh) ==
    /\ outcome[r] = "charged"
    /\ IF fresh /\ key = issued[r]
       THEN /\ outcome' = [outcome EXCEPT ![r] = "allowed"]
            /\ forwarded' = [forwarded EXCEPT ![r] = key]
            /\ trace' = [trace EXCEPT ![r] = IF @ = 0 THEN r ELSE @]
       ELSE /\ outcome' = [outcome EXCEPT ![r] = "stopped"]
            /\ UNCHANGED <<forwarded, trace>>
    /\ UNCHANGED <<left, issued>>

Next ==
    \/ \E r \in Requests, key \in Keys, reply \in Responses : Check(r, key, reply)
    \/ \E r \in Requests, key \in Keys, fresh \in BOOLEAN : Redeem(r, key, fresh)
    \/ UNCHANGED vars

AuthorizedOnly ==
    \A r \in Requests :
        /\ (forwarded[r] # NoKey => trace[r] = r)
        /\ (forwarded[r] # NoKey => issued[r] = forwarded[r] /\ outcome[r] = "allowed")
        /\ (outcome[r] \in {"denied", "revoked", "unavailable"} => issued[r] = NoKey)
Conserved ==
    \A k \in Keys :
        left[k] + (IF issued[1] = k THEN 1 ELSE 0) + (IF issued[2] = k THEN 1 ELSE 0) = 1
OnceOnly == [][\A r \in Requests : forwarded[r] # NoKey => forwarded'[r] = forwarded[r]]_vars
NoSecondDebit == [][(\E r \in Requests, k \in Keys, f \in BOOLEAN : Redeem(r,k,f)) => UNCHANGED left]_vars
NoDebitOnRevokedOrUnavailable ==
    [][(\E r \in Requests, k \in Keys, rep \in {"revoked", "unavailable"} : Check(r, k, rep)) => UNCHANGED left]_vars
====
