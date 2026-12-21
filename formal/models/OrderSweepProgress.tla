---- MODULE OrderSweepProgress ----
EXTENDS Naturals, FiniteSets
VARIABLES pending, blocked, after, through, visited, pages, inserted, catchUp
vars == <<pending, blocked, after, through, visited, pages, inserted, catchUp>>
Ids == 1..6
First == 1..5
PageSize == 2
Budget == 2
MaxOf(S) == IF S = {} THEN 0 ELSE CHOOSE n \in S : \A m \in S : m <= n
Init ==
  /\ pending = First /\ blocked = {1,2} /\ after = 0 /\ through = 0
  /\ visited = {} /\ pages = 0 /\ inserted = FALSE /\ catchUp = FALSE
Ceiling == IF through = 0 THEN MaxOf(pending) ELSE through
Candidates == {n \in pending : n > after /\ n <= Ceiling}
Page == {n \in Candidates : Cardinality({m \in Candidates : m < n}) < PageSize}
More == Cardinality(Page) = PageSize /\ MaxOf(Page) < Ceiling
Read ==
  /\ pages < Budget
  /\ pending' = pending \ (Page \ blocked)
  /\ pages' = IF More THEN pages + 1 ELSE 0
  /\ after' = IF More THEN MaxOf(Page) ELSE 0
  /\ through' = IF More THEN Ceiling ELSE 0
  /\ visited' = IF More THEN visited \cup Page ELSE {}
  /\ catchUp' = IF More THEN pages + 1 = Budget ELSE MaxOf(pending) > Ceiling
  /\ UNCHANGED <<inserted, blocked>>
Resume ==
  /\ pages = Budget /\ pages' = 0
  /\ UNCHANGED <<pending, blocked, after, through, visited, inserted, catchUp>>
LateArrival ==
  /\ ~inserted /\ inserted' = TRUE /\ pending' = pending \cup {6}
  /\ UNCHANGED <<after, through, visited, pages, blocked, catchUp>>
Repair ==
  /\ blocked # {} /\ blocked' = {}
  /\ UNCHANGED <<pending, after, through, visited, pages, inserted, catchUp>>
Spec == Init /\ [][Read \/ Resume \/ LateArrival \/ Repair]_vars /\ WF_vars(Read) /\ WF_vars(Resume)
OncePerPass == Page \cap visited = {}
RetainFailures == blocked \subseteq pending
Bounded == pages \in 0..Budget /\ after <= through /\ through \in 0..6
HealthyProgress == <> (pending \cap {3,4,5} = {})
NextPassProgress == inserted ~> (6 \notin pending)
Recovery == blocked = {} ~> (pending = {})
NewTailTriggersCatchup == [][(Read /\ ~More /\ MaxOf(pending) > Ceiling) => catchUp']_vars
NoBusyLoopOnFailedHead == [][(Read /\ ~More /\ MaxOf(pending) <= Ceiling) => ~catchUp']_vars
====
