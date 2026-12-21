---- MODULE LegacyBatchReturn ----
EXTENDS Naturals, FiniteSets
Orders == 1..3
VARIABLES paid, cancelled, owner, refunded, reported, marked, replacement, stock, imported, invalid, partial
vars == <<paid,cancelled,owner,refunded,reported,marked,replacement,stock,imported,invalid,partial>>
Init ==
    /\ paid \in SUBSET Orders /\ cancelled = {}
    /\ owner = Orders /\ refunded = {} /\ reported = {} /\ marked = {}
    /\ replacement = {} /\ stock = 0 /\ imported = FALSE
    /\ invalid \in SUBSET Orders /\ partial = {}
Cancel ==
    /\ cancelled # Orders \ paid /\ cancelled' = Orders \ paid
    /\ UNCHANGED <<paid,owner,refunded,reported,marked,replacement,stock,imported>>
Restore(keys,success) ==
    /\ keys \subseteq cancelled \ marked /\ success \subseteq keys \ (invalid \cup partial)
    /\ LET newlyReturned == success \cap owner IN
       /\ owner' = owner \ newlyReturned
       /\ stock' = stock + Cardinality(newlyReturned)
       /\ refunded' = refunded \cup newlyReturned
    /\ reported' = success
    /\ UNCHANGED <<paid,cancelled,marked,replacement,imported>>
CommitAcknowledged ==
    /\ reported # {} /\ marked' = marked \cup reported /\ reported' = {}
    /\ UNCHANGED <<paid,cancelled,owner,refunded,replacement,stock,imported>>
LoseReply ==
    /\ reported' = {}
    /\ UNCHANGED <<paid,cancelled,owner,refunded,marked,replacement,stock,imported>>
Rebuy(order) ==
    /\ order \in refunded \ replacement /\ stock > 0
    /\ replacement' = replacement \cup {order} /\ stock' = stock - 1
    /\ UNCHANGED <<paid,cancelled,owner,refunded,reported,marked,imported>>
Cutover ==
    /\ ~imported /\ imported' = TRUE /\ cancelled = marked
    /\ UNCHANGED <<paid,cancelled,owner,refunded,reported,marked,replacement,stock>>
CreditInterrupted(order) ==
    /\ ~imported /\ order \in (cancelled \cap owner) \ invalid
    /\ partial' = partial \cup {order}
    /\ owner' = owner \ {order} /\ refunded' = refunded \cup {order} /\ stock' = stock + 1
    /\ UNCHANGED <<paid,cancelled,reported,marked,replacement,imported,invalid>>
CorrectInput(order) ==
    /\ order \in invalid /\ invalid' = invalid \ {order}
    /\ UNCHANGED <<paid,cancelled,owner,refunded,reported,marked,replacement,stock,imported,partial>>
VerifyCredit(order) ==
    /\ order \in partial \cap refunded /\ partial' = partial \ {order}
    /\ UNCHANGED <<paid,cancelled,owner,refunded,reported,marked,replacement,stock,imported,invalid>>
Normal == Cancel \/ CommitAcknowledged \/ LoseReply \/ Cutover
          \/ (\E keys \in SUBSET Orders, success \in SUBSET Orders : Restore(keys,success))
          \/ (\E order \in Orders : Rebuy(order))
Next == (Normal /\ UNCHANGED <<invalid,partial>>)
        \/ (\E order \in Orders : CreditInterrupted(order) \/ CorrectInput(order) \/ VerifyCredit(order))
Spec == Init /\ [][Next]_vars
OnlyCancelled == refunded \subseteq cancelled /\ paid \subseteq owner
NoDoubleCredit == stock + Cardinality(owner) + Cardinality(replacement) = Cardinality(Orders)
OnlyConfirmed == marked \subseteq refunded /\ reported \subseteq refunded
Retryable == \A order \in cancelled \ (marked \cup invalid \cup partial) : ENABLED Restore({order},{order})
NoPartialAck == (invalid \cup partial) \cap (reported \cup marked) = {}
PartialCannotCreditTwice == partial \subseteq (refunded \ owner)
RetainReplacement == [][replacement \subseteq replacement']_vars
====
