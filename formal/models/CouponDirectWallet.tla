---- MODULE CouponDirectWallet ----
EXTENDS Naturals, FiniteSets, Sequences

VARIABLES rows, used, received, open, replies
vars == <<rows, used, received, open, replies>>
Keys == 1..4
Buyer(k) == IF k <= 3 THEN 1 ELSE 2
Owned(state, buyer) == {k \in Keys : state[k] # 0 /\ Buyer(k) = buyer}
Granted(state) == {k \in Keys : state[k] # 0}
Quota == 3
PerBuyer == 2

Init ==
  /\ rows = [k \in Keys |-> 0]
  /\ received = 0 /\ open = TRUE /\ used = {} /\ replies = {}

Allocate(state, k) ==
    IF open /\ state[k] = 0 /\ Cardinality(Granted(state)) < Quota
            /\ Cardinality(Owned(state, Buyer(k))) < PerBuyer
    THEN [state EXCEPT ![k] = 1 + Cardinality(Granted(state))]
    ELSE state

Commit(a,b,affected) ==
  LET next == Allocate(Allocate(rows,a),b)
      newKeys == Granted(next) \ Granted(rows)
  IN IF affected = Cardinality(newKeys)
     THEN /\ rows' = next
          /\ received' = received + affected
          /\ UNCHANGED <<used, open, replies>>
     ELSE UNCHANGED vars
Reply(k) ==
  /\ rows[k] # 0 /\ replies' = replies \cup {<<k, rows[k]>>}
  /\ UNCHANGED <<rows, received, open, used>>
Use(k) ==
  /\ rows[k] # 0 /\ used' = used \cup {k}
  /\ UNCHANGED <<rows, received, open, replies>>
Close == /\ open /\ open' = FALSE /\ UNCHANGED <<rows, received, used, replies>>
Next ==
  \/ \E a,b \in Keys, affected \in 0..2 : Commit(a,b,affected)
  \/ \E k \in Keys : Reply(k) \/ Use(k)
  \/ Close
Spec == Init /\ [][Next]_vars
Accounting ==
  /\ received = Cardinality(Granted(rows))
  /\ received <= Quota
  /\ Cardinality({rows[k] : k \in Granted(rows)}) = received
  /\ \A b \in 1..2 : Cardinality(Owned(rows,b)) <= PerBuyer
ReceiptIntegrity ==
  /\ used \subseteq Granted(rows)
  /\ \A reply \in replies : rows[reply[1]] = reply[2] /\ reply[2] # 0
  /\ \A k \in Granted(rows) : Allocate(rows,k) = rows
Permanent == [][(\A k \in Granted(rows) : rows'[k] = rows[k]) /\ (~open => rows' = rows)]_vars
WalletWritesMatchStockDebit == [][
  /\ ((rows' = rows) <=> (received' = received))
  /\ received' = received + Cardinality(Granted(rows') \ Granted(rows))
]_vars
====
