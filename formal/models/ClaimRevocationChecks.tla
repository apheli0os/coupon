---- MODULE ClaimRevocationChecks ----
EXTENDS Naturals, Sequences, FiniteSets
Requests == 1..3
Tokens == {1,2}
Key(i) == IF i = 3 THEN 1 ELSE i
SegmentClasses == {"public", "internal", "encoded", "unicode", "matrix"}
NeedsFullCheck(s) == s \in {"internal", "encoded", "unicode", "matrix"}
RouteAllowed(s, internal, authenticated) ==
  IF NeedsFullCheck(s) /\ internal THEN authenticated ELSE TRUE
InternalScanConservative ==
  \A s \in SegmentClasses \ {"public"} :
    /\ ~RouteAllowed(s, TRUE, FALSE)
    /\ RouteAllowed(s, TRUE, TRUE)
    /\ RouteAllowed(s, FALSE, FALSE)
ASSUME InternalScanConservative
RevocationSource(requested, registered) ==
  IF requested = registered THEN [shared |-> TRUE, client |-> registered]
  ELSE [shared |-> FALSE, client |-> requested]
RevocationSourceIsolation ==
  \A requested \in {"primary", "alternate"}, registered \in {"primary", "alternate", "absent"} :
    LET source == RevocationSource(requested, registered)
        revokedByClient == [primary |-> {1}, alternate |-> {2}]
    IN /\ source.shared = (requested = registered)
       /\ revokedByClient[source.client] = revokedByClient[requested]
ASSUME RevocationSourceIsolation
VARIABLES revoked, waiting, reading, checked, allowed, denied, arrivals
vars == <<revoked, waiting, reading, checked, allowed, denied, arrivals>>
Done == allowed \cup denied
Members(q) == {q[i] : i \in DOMAIN q}
Active == Members(waiting) \cup Members(reading)
Init ==
  /\ revoked = {} /\ waiting = <<>> /\ reading = <<>>
  /\ checked = {} /\ allowed = {} /\ denied = {} /\ arrivals = {}
Revoke(k) ==
  /\ k \notin revoked /\ revoked' = revoked \cup {k}
  /\ UNCHANGED <<waiting, reading, checked, allowed, denied, arrivals>>
Join(i) ==
  /\ i \notin Active \cup Done /\ Len(waiting) < 2
  /\ waiting' = Append(waiting, i)
  /\ arrivals' = IF Key(i) \in revoked THEN arrivals \cup {i} ELSE arrivals
  /\ UNCHANGED <<revoked, reading, checked, allowed, denied>>
Detach ==
  /\ reading = <<>> /\ waiting # <<>>
  /\ reading' = waiting /\ waiting' = <<>>
  /\ UNCHANGED <<revoked, checked, allowed, denied, arrivals>>
Finish(valid) ==
  /\ reading # <<>>
  /\ LET reply == [i \in DOMAIN reading |-> Key(reading[i]) \in revoked]
         passed == {reading[i] : i \in {p \in DOMAIN reading : ~reply[p]}}
         admitted == IF valid THEN passed ELSE {}
     IN /\ allowed' = allowed \cup admitted
        /\ denied' = denied \cup (Members(reading) \ admitted)
        /\ checked' = IF valid THEN checked \cup Members(reading) ELSE checked
  /\ reading' = <<>>
  /\ UNCHANGED <<revoked, waiting, arrivals>>
Next == Detach \/ (\E k \in Tokens : Revoke(k)) \/ (\E i \in Requests : Join(i)) \/ (\E ok \in BOOLEAN : Finish(ok))
Spec == Init /\ [][Next]_vars /\ WF_vars(Detach) /\ WF_vars(\E ok \in BOOLEAN : Finish(ok))
NoUnchecked == allowed \subseteq checked /\ arrivals \cap allowed = {} /\ denied \cap allowed = {}
Unique == /\ Active \cap Done = {} /\ Len(waiting) + Len(reading) = Cardinality(Active)
          /\ Len(waiting) <= 2 /\ Len(reading) <= 2
BoundToRead == [][
  allowed' # allowed =>
     /\ (allowed' \ allowed) \subseteq Members(reading)
     /\ \A i \in allowed' \ allowed : Key(i) \notin revoked
]_vars
EventuallyDecided == \A i \in Requests : (i \in Active) ~> (i \in Done)
====
