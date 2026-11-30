---- MODULE GatewayRouteQuota ----
EXTENDS Naturals

Gateways == {"g1", "g2"}
Routes == {"buy", "query"}
Principals == {<<"user", "1">>, <<"user", "2">>, <<"ip", "1">>}
Wallets == Routes \X Principals
Key(route, principal) == <<route, principal>>
Burst(route) == IF route = "buy" THEN 1 ELSE 2

VARIABLES tokens, outstanding, last
vars == <<tokens, outstanding, last>>
Init ==
  /\ tokens = [w \in Wallets |-> Burst(w[1])]
  /\ outstanding = [w \in Wallets |-> 0]
  /\ last = [gateway |-> "none", route |-> "none", principal |-> <<"ip", "1">>, outcome |-> "init"]

Request(g, r, p) ==
  LET key == Key(r, p)
      allow == IF r \in Routes THEN tokens[key] > 0 ELSE FALSE
  IN /\ last' = [gateway |-> g, route |-> r, principal |-> p, outcome |-> IF allow THEN "admit" ELSE "deny"]
     /\ IF allow
        THEN /\ tokens' = [tokens EXCEPT ![key] = @ - 1]
             /\ outstanding' = [outstanding EXCEPT ![<<r, p>>] = @ + 1]
        ELSE UNCHANGED <<tokens, outstanding>>

Refill(r, p) ==
  LET key == Key(r, p)
  IN /\ tokens[key] < Burst(r)
     /\ tokens' = [tokens EXCEPT ![key] = @ + 1]
     /\ outstanding' = [outstanding EXCEPT ![<<r, p>>] = @ - 1]
     /\ last' = [gateway |-> "none", route |-> r, principal |-> p, outcome |-> "refill"]

Next ==
  \/ \E g \in Gateways, r \in Routes \cup {"unmatched"}, p \in Principals : Request(g, r, p)
  \/ \E r \in Routes, p \in Principals : Refill(r, p)
Spec == Init /\ [][Next]_vars

SharedBudget ==
  \A w \in Wallets :
    /\ tokens[w] \in 0..Burst(w[1])
    /\ outstanding[w] \in 0..Burst(w[1])
    /\ tokens[w] + outstanding[w] = Burst(w[1])

NoUnmatchedAdmission == last.route = "unmatched" => last.outcome = "deny"

OtherWalletsUnaffected ==
  [][\A w \in Wallets : w # <<last'.route, last'.principal>> => tokens'[w] = tokens[w]]_vars

RejectionDoesNotSpend ==
  [][last'.outcome = "deny" => UNCHANGED <<tokens, outstanding>>]_vars
====
