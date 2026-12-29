---- MODULE CouponWalletGrouping ----
EXTENDS Naturals, FiniteSets
Claims == 1..4
Database(i) == IF i < 3 THEN 0 ELSE 1
Template(i) == i % 2
InDb(db) == {i \in Claims : Database(i) = db}
InTemplate(t) == {i \in Claims : Template(i) = t}
VARIABLES wallet, written, ready, confirmed, totals
vars == <<wallet, written, ready, confirmed, totals>>
Init ==
  /\ wallet = {} /\ written = {} /\ ready = {} /\ confirmed = {}
  /\ totals = [t \in 0..1 |-> 0]
Write(group, matched, reply) ==
  /\ group # {} /\ Cardinality({Database(i) : i \in group}) = 1
  /\ wallet' = IF matched THEN wallet \cup group ELSE wallet
  /\ written' = IF matched /\ reply THEN written \cup (group \ (confirmed \cup ready)) ELSE written
  /\ UNCHANGED <<ready, confirmed, totals>>
Evict(group) ==
  /\ group # {} /\ group \subseteq written
  /\ Cardinality({Database(i) : i \in group}) = 1
  /\ written' = written \ group
  /\ ready' = ready \cup group
  /\ UNCHANGED <<wallet, confirmed, totals>>
Credit(t, group) ==
  /\ group # {} /\ group \subseteq ready \cap InTemplate(t)
  /\ confirmed' = confirmed \cup group
  /\ totals' = [totals EXCEPT ![t] = @ + Cardinality(group)]
  /\ ready' = ready \ group
  /\ UNCHANGED <<wallet, written>>
LoseReply ==
  /\ ready' = {} /\ written' = {}
  /\ UNCHANGED <<wallet, confirmed, totals>>
Next ==
  \/ \E db \in 0..1 : \E group \in SUBSET InDb(db) :
        \E matched, reply \in BOOLEAN : Write(group, matched, reply)
  \/ \E t \in 0..1 : \E group \in SUBSET InTemplate(t) : Credit(t, group)
  \/ \E group \in SUBSET written : Evict(group)
  \/ LoseReply
Spec == Init /\ [][Next]_vars
NoPhantom == confirmed \cup ready \subseteq wallet /\ confirmed \cap ready = {}
BeforeEviction == written \subseteq wallet /\ written \cap (ready \cup confirmed) = {}
Counts == \A t \in 0..1 : totals[t] = Cardinality(confirmed \cap InTemplate(t))
OneDb == [][wallet' # wallet =>
   /\ wallet \subseteq wallet'
   /\ Cardinality({Database(i) : i \in wallet' \ wallet}) = 1
   /\ UNCHANGED <<confirmed, totals>>]_vars
OneTemplate == [][confirmed' # confirmed =>
   /\ confirmed \subseteq confirmed'
   /\ (confirmed' \ confirmed) \subseteq ready
   /\ Cardinality({Template(i) : i \in confirmed' \ confirmed}) = 1]_vars
====
