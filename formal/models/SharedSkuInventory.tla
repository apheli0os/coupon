---- MODULE SharedSkuInventory ----
EXTENDS Naturals, FiniteSets
CONSTANTS Total, Campaigns, Customers
VARIABLES free, open, closed, assigned, sales, ordinary, returned
vars == <<free, open, closed, assigned, sales, ordinary, returned>>
Init ==
  /\ free = Total /\ open = {} /\ closed = {}
  /\ assigned = [c \in Campaigns |-> 0] /\ sales = {} /\ ordinary = {} /\ returned = {}
Allocate(c,q) ==
  /\ c \notin open \cup closed /\ q \in 1..free
  /\ open' = open \cup {c} /\ assigned' = [assigned EXCEPT ![c] = q]
  /\ free' = free - q /\ UNCHANGED <<closed,sales,ordinary,returned>>
Buy(c,u) ==
  /\ c \in open /\ assigned[c] > 0 /\ <<c,u>> \notin sales \cup returned
  /\ sales' = sales \cup {<<c,u>>} /\ assigned' = [assigned EXCEPT ![c] = @ - 1]
  /\ UNCHANGED <<free,open,closed,ordinary,returned>>
OrdinaryBuy(u) ==
  /\ free > 0 /\ u \notin ordinary /\ <<0,u>> \notin returned
  /\ ordinary' = ordinary \cup {u} /\ free' = free - 1
  /\ UNCHANGED <<open,closed,assigned,sales,returned>>
CancelOrdinary(u) ==
  /\ u \in ordinary /\ ordinary' = ordinary \ {u}
  /\ returned' = returned \cup {<<0,u>>} /\ free' = free + 1
  /\ UNCHANGED <<open,closed,assigned,sales>>
Close(c) ==
  /\ c \in open /\ free' = free + assigned[c] /\ assigned' = [assigned EXCEPT ![c] = 0]
  /\ open' = open \ {c} /\ closed' = closed \cup {c}
  /\ UNCHANGED <<sales,ordinary,returned>>
Cancel(c,u) ==
  /\ <<c,u>> \in sales /\ sales' = sales \ {<<c,u>>}
  /\ returned' = returned \cup {<<c,u>>}
  /\ IF c \in closed THEN /\ free' = free + 1 /\ UNCHANGED assigned
     ELSE /\ assigned' = [assigned EXCEPT ![c] = @ + 1] /\ UNCHANGED free
  /\ UNCHANGED <<open,closed,ordinary>>
Next ==
  \/ \E c \in Campaigns, q \in 1..Total : Allocate(c,q)
  \/ \E c \in Campaigns, u \in Customers : Buy(c,u) \/ Cancel(c,u)
  \/ \E c \in Campaigns : Close(c)
  \/ \E u \in Customers : OrdinaryBuy(u) \/ CancelOrdinary(u)
  \/ UNCHANGED vars
QuotaUnits == {p \in Campaigns \X (1..Total) : p[2] <= assigned[p[1]]}
Conserved == free + Cardinality(QuotaUnits) + Cardinality(sales) + Cardinality(ordinary) = Total
NoResurrection == sales \cap returned = {} /\ \A u \in ordinary : <<0,u>> \notin returned
====
