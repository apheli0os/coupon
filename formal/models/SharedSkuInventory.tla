---- MODULE SharedSkuInventory ----
EXTENDS Naturals, FiniteSets
CONSTANTS Total, Campaigns, Customers
VARIABLES free, open, closing, closed, assigned, pending, sales, ordinary, returned, lateReturns
vars == <<free, open, closing, closed, assigned, pending, sales, ordinary, returned, lateReturns>>
Init ==
  /\ free = Total /\ open = {} /\ closing = {} /\ closed = {}
  /\ assigned = [c \in Campaigns |-> 0] /\ sales = {} /\ ordinary = {} /\ returned = {}
  /\ pending = {} /\ lateReturns = {}
Allocate(c,q) ==
  /\ c \notin open \cup closed /\ q \in 1..free
  /\ open' = open \cup {c} /\ assigned' = [assigned EXCEPT ![c] = q]
  /\ free' = free - q /\ UNCHANGED <<closing,closed,pending,sales,ordinary,returned,lateReturns>>
Reserve(c,u) ==
  /\ c \in open \ closing /\ assigned[c] > 0 /\ <<c,u>> \notin pending \cup sales \cup returned
  /\ pending' = pending \cup {<<c,u>>} /\ assigned' = [assigned EXCEPT ![c] = @ - 1]
  /\ UNCHANGED <<free,open,closing,closed,sales,ordinary,returned,lateReturns>>
Commit(c,u) ==
  /\ <<c,u>> \in pending
  /\ pending' = pending \ {<<c,u>>} /\ sales' = sales \cup {<<c,u>>}
  /\ UNCHANGED <<free,open,closing,closed,assigned,ordinary,returned,lateReturns>>
Release(c,u) ==
  /\ <<c,u>> \in pending
  /\ pending' = pending \ {<<c,u>>} /\ assigned' = [assigned EXCEPT ![c] = @ + 1]
  /\ UNCHANGED <<free,open,closing,closed,sales,ordinary,returned,lateReturns>>
OrdinaryBuy(u) ==
  /\ free > 0 /\ u \notin ordinary /\ <<0,u>> \notin returned
  /\ ordinary' = ordinary \cup {u} /\ free' = free - 1
  /\ UNCHANGED <<open,closing,closed,assigned,pending,sales,returned,lateReturns>>
CancelOrdinary(u) ==
  /\ u \in ordinary /\ ordinary' = ordinary \ {u}
  /\ returned' = returned \cup {<<0,u>>} /\ free' = free + 1
  /\ UNCHANGED <<open,closing,closed,assigned,pending,sales,lateReturns>>
StopAdmission(c) ==
  /\ c \in open \ closing
  /\ closing' = closing \cup {c}
  /\ UNCHANGED <<free,open,closed,assigned,pending,sales,ordinary,returned,lateReturns>>
Outstanding(c) == Cardinality(sales \cap ({c} \X Customers))
CloseSnapshot(c, count, firstRead, finalRead) ==
  /\ count = Outstanding(c)
  /\ firstRead = finalRead
  /\ finalRead + count = assigned[c] + Outstanding(c)
Close(c) ==
  /\ c \in closing /\ \A u \in Customers : <<c,u>> \notin pending
  /\ \E remaining \in 0..Total :
       /\ CloseSnapshot(c, Outstanding(c), remaining, assigned[c])
       /\ free' = free + remaining
  /\ assigned' = [assigned EXCEPT ![c] = 0]
  /\ open' = open \ {c} /\ closing' = closing \ {c} /\ closed' = closed \cup {c}
  /\ UNCHANGED <<pending,sales,ordinary,returned,lateReturns>>
Cancel(c,u) ==
  /\ <<c,u>> \in sales /\ sales' = sales \ {<<c,u>>}
  /\ returned' = returned \cup {<<c,u>>}
  /\ IF c \in closed THEN /\ lateReturns' = lateReturns \cup {<<c,u>>} /\ UNCHANGED assigned
     ELSE /\ assigned' = [assigned EXCEPT ![c] = @ + 1] /\ UNCHANGED lateReturns
  /\ UNCHANGED <<free,open,closing,closed,pending,ordinary>>
CancelBatch(c,users) ==
  /\ LET matched == sales \cap ({c} \X users) IN
       /\ matched # {}
       /\ sales' = sales \ matched /\ returned' = returned \cup matched
       /\ IF c \in closed
             THEN /\ free' = free + Cardinality(matched) /\ UNCHANGED assigned
             ELSE /\ assigned' = [assigned EXCEPT ![c] = @ + Cardinality(matched)] /\ UNCHANGED free
  /\ UNCHANGED <<open,closing,closed,pending,ordinary,lateReturns>>
CreditLate(c,u) ==
  /\ <<c,u>> \in lateReturns
  /\ lateReturns' = lateReturns \ {<<c,u>>} /\ free' = free + 1
  /\ UNCHANGED <<open,closing,closed,assigned,pending,sales,ordinary,returned>>
Next ==
  \/ \E c \in Campaigns, q \in 1..Total : Allocate(c,q)
  \/ \E c \in Campaigns, u \in Customers : Reserve(c,u) \/ Commit(c,u) \/ Release(c,u) \/ Cancel(c,u) \/ CreditLate(c,u)
  \/ \E c \in Campaigns : StopAdmission(c) \/ Close(c)
  \/ \E c \in Campaigns, users \in SUBSET Customers : CancelBatch(c,users)
  \/ \E u \in Customers : OrdinaryBuy(u) \/ CancelOrdinary(u)
  \/ UNCHANGED vars
QuotaUnits == {p \in Campaigns \X (1..Total) : p[2] <= assigned[p[1]]}
Conserved == free + Cardinality(QuotaUnits) + Cardinality(pending) + Cardinality(sales)
                + Cardinality(ordinary) + Cardinality(lateReturns) = Total
NoResurrection == sales \cap returned = {} /\ \A u \in ordinary : <<0,u>> \notin returned
ClosedHasNoPending == \A c \in closed : \A u \in Customers : <<c,u>> \notin pending
StaleCloseRejected ==
  \A c \in closing, a,b \in 0..Total :
    (a # b \/ b # assigned[c]) => ~CloseSnapshot(c, Outstanding(c), a, b)
ClosingRetainsQuota == closing \subseteq open /\ closing \cap closed = {}
====
