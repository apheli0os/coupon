---- MODULE GatewayRouteQuota ----
EXTENDS Naturals

Gateways == {"g1", "g2"}
Routes == {"buy", "query"}
Principals == {<<"user", "1">>, <<"user", "2">>, <<"ip", "1">>}
ExpediteBuyer == <<"user", "1">>
Wallets == (Routes \X Principals) \cup {<<"expedite", ExpediteBuyer>>}
Key(route, principal) == <<route, principal>>
Burst(route) == CASE route = "buy" -> 1 [] route = "expedite" -> 6 [] OTHER -> 2
RefillSize(route) == IF route = "expedite" THEN 3 ELSE 1

VARIABLES tokens, outstanding, last
vars == <<tokens, outstanding, last>>
Init ==
  /\ tokens = [w \in Wallets |-> Burst(w[1])]
  /\ outstanding = [w \in Wallets |-> 0]
  /\ last = [gateway |-> "none", route |-> "none", principal |-> <<"ip", "1">>, outcome |-> "init"]

Request(g, r, p) ==
  LET key == Key(r, p)
      allow == IF key \in Wallets THEN tokens[key] > 0 ELSE FALSE
  IN /\ last' = [gateway |-> g, route |-> r, principal |-> p, outcome |-> IF allow THEN "admit" ELSE "deny"]
     /\ IF allow
        THEN /\ tokens' = [tokens EXCEPT ![key] = @ - 1]
             /\ outstanding' = [outstanding EXCEPT ![<<r, p>>] = @ + 1]
        ELSE UNCHANGED <<tokens, outstanding>>

Refill(r, p) ==
  LET key == Key(r, p)
      missing == Burst(r) - tokens[key]
      added == IF missing < RefillSize(r) THEN missing ELSE RefillSize(r)
  IN /\ tokens[key] < Burst(r)
     /\ tokens' = [tokens EXCEPT ![key] = @ + added]
     /\ outstanding' = [outstanding EXCEPT ![<<r, p>>] = @ - added]
     /\ last' = [gateway |-> "none", route |-> r, principal |-> p, outcome |-> "refill"]

UnavailableOrRevoked(g, r, p) ==
  /\ last' = [gateway |-> g, route |-> r, principal |-> p, outcome |-> "deny"]
  /\ UNCHANGED <<tokens, outstanding>>

Next ==
  \/ \E g \in Gateways, r \in Routes, p \in Principals : UnavailableOrRevoked(g, r, p)
  \/ \E g \in Gateways, r \in Routes \cup {"unmatched"}, p \in Principals : Request(g, r, p)
  \/ \E r \in Routes, p \in Principals : Refill(r, p)
  \/ \E g \in Gateways : Request(g, "expedite", ExpediteBuyer)
  \/ Refill("expedite", ExpediteBuyer)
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
