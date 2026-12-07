---- MODULE SeckillReservationRecovery ----
EXTENDS Naturals, FiniteSets, TLC

CONSTANT MaxAttempts

Workers == {"worker1", "worker2"}
NoWorker == "none"
Activities == {"hot", "small"}
Orders == {"hot1", "hot2", "small1"}
Activity(o) == IF o = "small1" THEN "small" ELSE "hot"
Capacity(a) == Cardinality({o \in Orders : Activity(o) = a})
Corrupt == {"hot2"}
States == {"pending", "processing", "committed", "expired", "archived", "quarantined"}
Recoverable == {"pending", "processing", "expired"}

VARIABLES state, due, ready, eligible, lease, claims, resolving, attempts, restored, stock, receipts, failures
vars == <<state, due, ready, eligible, lease, claims, resolving, attempts, restored, stock, receipts, failures>>

Init ==
    /\ state = [o \in Orders |-> "pending"]
    /\ due = Orders
    /\ ready = {}
    /\ eligible = Orders
    /\ lease = [o \in Orders |-> NoWorker]
    /\ claims = [w \in Workers |-> {}]
    /\ resolving = {}
    /\ attempts = [o \in Orders |-> 0]
    /\ restored = [o \in Orders |-> 0]
    /\ stock = [a \in Activities |-> 0]
    /\ receipts = {}
    /\ failures = {}

ConsumerClaim(o) ==
    /\ o \in eligible \ Corrupt
    /\ state' = [state EXCEPT ![o] = "processing"]
    /\ eligible' = eligible \ {o}
    /\ UNCHANGED <<due, ready, lease, claims, resolving, attempts, restored, stock, receipts, failures>>

ClearLease(B) ==
    /\ lease' = [o \in Orders |-> IF o \in B THEN NoWorker ELSE lease[o]]
    /\ claims' = [w \in Workers |-> claims[w] \ B]

ConsumerCommit(o) ==
    /\ state[o] = "processing"
    /\ state' = [state EXCEPT ![o] = "committed"]
    /\ due' = due \ {o}
    /\ ready' = ready \ {o}
    /\ resolving' = resolving \ {o}
    /\ ClearLease({o})
    /\ UNCHANGED <<eligible, attempts, restored, stock, receipts, failures>>

BecomeDue(o) ==
    /\ o \in due \ ready
    /\ lease[o] = NoWorker
    /\ ready' = ready \cup {o}
    /\ eligible' = eligible \ {o}
    /\ UNCHANGED <<state, due, lease, claims, resolving, attempts, restored, stock, receipts, failures>>

ClaimBatch(w, a, B) ==
    /\ B # {}
    /\ B \subseteq {o \in ready : Activity(o) = a}
    /\ ready' = ready \ B
    /\ lease' = [o \in Orders |-> IF o \in B THEN w ELSE lease[o]]
    /\ claims' = [claims EXCEPT ![w] = @ \cup B]
    /\ UNCHANGED <<state, due, eligible, resolving, attempts, restored, stock, receipts, failures>>

ResolveBatch(w, B) ==
    /\ B # {}
    /\ B \subseteq claims[w] \ resolving
    /\ Cardinality({Activity(o) : o \in B}) = 1
    /\ LET poison == {o \in B : o \in Corrupt \/ attempts[o] = MaxAttempts}
           live == B \ poison
           released == {o \in live : state[o] = "pending"}
       IN /\ state' = [o \in Orders |-> CASE o \in poison -> "quarantined"
                                          [] o \in released -> "expired"
                                          [] OTHER -> state[o]]
          /\ due' = due \ poison
          /\ resolving' = resolving \cup live
          /\ attempts' = [o \in Orders |-> IF o \in B \ Corrupt THEN attempts[o] + 1 ELSE attempts[o]]
          /\ restored' = [o \in Orders |-> IF o \in released THEN restored[o] + 1 ELSE restored[o]]
          /\ stock' = [a \in Activities |-> stock[a] + Cardinality({o \in released : Activity(o) = a})]
          /\ ClearLease(poison)
    /\ UNCHANGED <<ready, eligible, receipts, failures>>

ConfirmRelease(o) ==
    /\ state[o] = "pending"
    /\ o \notin Corrupt
    /\ state' = [state EXCEPT ![o] = "expired"]
    /\ restored' = [restored EXCEPT ![o] = @ + 1]
    /\ stock' = [stock EXCEPT ![Activity(o)] = @ + 1]
    /\ ready' = ready \cup {o}
    /\ eligible' = eligible \ {o}
    /\ ClearLease({o})
    /\ UNCHANGED <<due, resolving, attempts, receipts, failures>>

QuarantineMessage(w, o) ==
    /\ lease[o] = w
    /\ o \in resolving
    /\ state[o] = "processing"
    /\ state' = [state EXCEPT ![o] = "quarantined"]
    /\ due' = due \ {o}
    /\ resolving' = resolving \ {o}
    /\ ClearLease({o})
    /\ UNCHANGED <<ready, eligible, attempts, restored, stock, receipts, failures>>

ArchiveFailure(w, o) ==
    /\ lease[o] = w
    /\ o \in resolving \ failures
    /\ state[o] = "expired"
    /\ failures' = failures \cup {o}
    /\ UNCHANGED <<state, due, ready, eligible, lease, claims, resolving, attempts, restored, stock, receipts>>

ArchiveWrite(w, o) ==
    /\ lease[o] = w
    /\ o \in resolving \ failures
    /\ state[o] = "expired"
    /\ o \notin receipts
    /\ receipts' = receipts \cup {o}
    /\ UNCHANGED <<state, due, ready, eligible, lease, claims, resolving, attempts, restored, stock, failures>>

ArchiveAck(o) ==
    /\ o \in receipts
    /\ state[o] = "expired"
    /\ state' = [state EXCEPT ![o] = "archived"]
    /\ due' = due \ {o}
    /\ ready' = ready \ {o}
    /\ resolving' = resolving \ {o}
    /\ failures' = failures \ {o}
    /\ ClearLease({o})
    /\ UNCHANGED <<eligible, attempts, restored, stock, receipts>>

LeaseTimeout(o) ==
    /\ lease[o] \in Workers
    /\ ClearLease({o})
    /\ ready' = ready \cup {o}
    /\ resolving' = resolving \ {o}
    /\ failures' = failures \ {o}
    /\ UNCHANGED <<state, due, eligible, attempts, restored, stock, receipts>>

Next ==
    \/ \E w \in Workers, a \in Activities, B \in SUBSET Orders : ClaimBatch(w, a, B)
    \/ \E w \in Workers, B \in SUBSET Orders : ResolveBatch(w, B)
    \/ \E w \in Workers, o \in Orders : ArchiveWrite(w, o) \/ ArchiveFailure(w, o) \/ QuarantineMessage(w, o)
    \/ \E o \in Orders : ConsumerClaim(o) \/ ConsumerCommit(o) \/ BecomeDue(o)
                         \/ ConfirmRelease(o) \/ ArchiveAck(o) \/ LeaseTimeout(o)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ state \in [Orders -> States]
    /\ due = {o \in Orders : state[o] \in Recoverable}
    /\ ready \subseteq due
    /\ eligible \subseteq {o \in due \ ready : state[o] = "pending" /\ lease[o] = NoWorker}
    /\ lease \in [Orders -> Workers \cup {NoWorker}]
    /\ claims \in [Workers -> SUBSET due]
    /\ resolving \subseteq (UNION {claims[w] : w \in Workers})
    /\ attempts \in [Orders -> 0..(MaxAttempts + 1)]
    /\ restored \in [Orders -> Nat]
    /\ stock \in [Activities -> 0..Cardinality(Orders)]
    /\ receipts \subseteq {o \in Orders : state[o] \in {"expired", "archived", "quarantined"}}
    /\ failures \subseteq {o \in resolving : state[o] = "expired"}

NoDoubleStockRestore == \A o \in Orders : restored[o] <= 1

DisjointActiveLeases ==
    /\ \A w \in Workers : claims[w] = {o \in Orders : lease[o] = w}
    /\ \A w1, w2 \in Workers : w1 # w2 => claims[w1] \cap claims[w2] = {}
    /\ \A o \in ready : lease[o] = NoWorker

QuarantinedNotDue == \A o \in Orders : state[o] = "quarantined" => o \notin due

CommittedNotRestored == \A o \in Orders : state[o] = "committed" => restored[o] = 0

StockConservedWithReservations ==
    \A a \in Activities :
        stock[a] + Cardinality({o \in Orders : Activity(o) = a /\ restored[o] = 0}) = Capacity(a)
====
