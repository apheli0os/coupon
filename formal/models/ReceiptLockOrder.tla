---- MODULE ReceiptLockOrder ----
EXTENDS Naturals
Workers == {"expired", "created", "retry"}
Targets(w) ==
    CASE w = "expired" -> {1,3}
      [] w = "created" -> {2,4}
      [] w = "retry" -> {1,2}
VARIABLES primary, dispatch, finished, pending, scanned, indexLocks, leased, sweepDone
scan == <<scanned, indexLocks, leased, sweepDone>>
vars == <<primary, dispatch, finished, pending, scan>>
Init ==
    /\ primary = [w \in Workers |-> {}]
    /\ dispatch = primary
    /\ finished = {}
    /\ pending = {2,4}
    /\ scanned = {} /\ indexLocks = {} /\ leased = {} /\ sweepDone = FALSE
NextId(w) == LET remaining == Targets(w) \ primary[w] IN
    CHOOSE id \in remaining : \A other \in remaining : id <= other
AcquirePrimary(w) ==
    /\ w \notin finished /\ primary[w] = dispatch[w] /\ primary[w] # Targets(w)
    /\ \A other \in Workers : NextId(w) \notin primary[other]
    /\ NextId(w) \notin leased
    /\ primary' = [primary EXCEPT ![w] = @ \cup {NextId(w)}]
    /\ UNCHANGED <<dispatch, finished, pending>>
UpdateIndex(w) ==
    /\ w \notin finished /\ primary[w] # dispatch[w]
    /\ \A other \in Workers \ {w} : primary[w] \cap dispatch[other] = {}
    /\ primary[w] \cap indexLocks = {}
    /\ dispatch' = [dispatch EXCEPT ![w] = primary[w]]
    /\ UNCHANGED <<primary, finished, pending>>
Commit(w) ==
    /\ w \notin finished /\ dispatch[w] = Targets(w)
    /\ primary' = [primary EXCEPT ![w] = {}]
    /\ dispatch' = [dispatch EXCEPT ![w] = {}]
    /\ pending' = IF w = "retry" THEN pending ELSE pending \ Targets(w)
    /\ finished' = finished \cup {w}
ScanDue(id) ==
    /\ id \in {2,4} \ scanned
    /\ scanned' = scanned \cup {id}
    /\ LET free == id \in pending /\ (\A w \in Workers : id \notin dispatch[w])
       IN /\ indexLocks' = IF free THEN indexLocks \cup {id} ELSE indexLocks
          /\ leased' = IF free /\ (\A w \in Workers : id \notin primary[w])
                       THEN leased \cup {id} ELSE leased
    /\ UNCHANGED <<primary, dispatch, finished, pending, sweepDone>>
CommitLease ==
    /\ scanned = {2,4} /\ ~sweepDone
    /\ indexLocks' = {} /\ leased' = {} /\ sweepDone' = TRUE
    /\ UNCHANGED <<primary, dispatch, finished, pending, scanned>>
Next ==
    \/ (\E w \in Workers : AcquirePrimary(w) \/ UpdateIndex(w) \/ Commit(w)) /\ UNCHANGED scan
    \/ (\E id \in {2,4} : ScanDue(id)) \/ CommitLease
Spec == Init /\ [][Next \/ (finished = Workers /\ sweepDone /\ UNCHANGED vars)]_vars /\ WF_vars(Next)
TargetedAccess == \A w \in Workers : dispatch[w] \subseteq primary[w] /\ primary[w] \subseteq Targets(w)
NoCrossActivityLock == \A w,u \in Workers : w # u => primary[w] \cap primary[u] = {}
NoResurrection == "created" \in finished => pending = {}
SkipLocked == leased \subseteq indexLocks \cap pending /\ (\A w \in Workers : leased \cap primary[w] = {})
AllComplete == <> (finished = Workers /\ pending = {} /\ sweepDone)
====
