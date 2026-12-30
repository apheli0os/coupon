---- MODULE CouponLocalDispatch ----
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS Capacity, BatchSize
Claims == 1..3
Workers == 1..2
Bucket(c) == IF c = 3 THEN 1 ELSE 0
Worker(templateOffset, b) == 1 + ((templateOffset + b) % Cardinality(Workers))
Lane(c) == Worker(0, Bucket(c))
ASSUME \A t \in 0..1 : {Worker(t, b) : b \in 0..1} = Workers
Members(s) == {s[i] : i \in DOMAIN s}
VARIABLES capacity, mode, accepted, handoff, queue, active, kafka, recovery, wallet, confirmed, credits
vars == <<capacity, mode, accepted, handoff, queue, active, kafka, recovery, wallet, confirmed, credits>>
Local == UNION {Members(queue[w]) \cup active[w] : w \in Workers}

Init ==
    /\ capacity \in 1..Capacity
    /\ mode \in {"running", "off"}
    /\ accepted = {} /\ handoff = {} /\ kafka = {} /\ recovery = {}
    /\ wallet = {} /\ confirmed = {}
    /\ queue = [w \in Workers |-> <<>>]
    /\ active = [w \in Workers |-> {}]
    /\ credits = [c \in Claims |-> 0]

Accept(c) ==
    /\ mode # "crashed" /\ c \notin accepted
    /\ accepted' = accepted \cup {c}
    /\ handoff' = handoff \cup {c}
    /\ UNCHANGED <<capacity, mode, queue, active, kafka, recovery, wallet, confirmed, credits>>

Dispatch(c) ==
    /\ c \in handoff
    /\ handoff' = handoff \ {c}
    /\ LET w == Lane(c)
       IN IF mode = "running" /\ Len(queue[w]) < capacity
          THEN /\ queue' = [queue EXCEPT ![w] = Append(@, c)]
               /\ UNCHANGED kafka
          ELSE /\ kafka' \in {kafka, kafka \cup {c}}
               /\ UNCHANGED queue
    /\ UNCHANGED <<capacity, mode, accepted, active, recovery, wallet, confirmed, credits>>

TakeBatch(w) ==
    /\ active[w] = {} /\ Len(queue[w]) > 0
    /\ LET size == IF Len(queue[w]) <= BatchSize THEN Len(queue[w]) ELSE BatchSize
       IN /\ active' = [active EXCEPT ![w] = Members(SubSeq(queue[w], 1, size))]
          /\ queue' = [queue EXCEPT ![w] = SubSeq(@, size + 1, Len(@))]
    /\ UNCHANGED <<capacity, mode, accepted, handoff, kafka, recovery, wallet, confirmed, credits>>

FinishLocal(c) ==
    /\ c \in active[Lane(c)]
    /\ active' = [active EXCEPT ![Lane(c)] = @ \ {c}]
    /\ IF mode = "stopping"
       THEN kafka' \in {kafka, kafka \cup {c}}
       ELSE UNCHANGED kafka
    /\ UNCHANGED <<capacity, mode, accepted, handoff, queue, recovery, wallet, confirmed, credits>>

Stop ==
    /\ mode = "running"
    /\ mode' = "stopping"
    /\ UNCHANGED <<capacity, accepted, handoff, queue, active, kafka, recovery, wallet, confirmed, credits>>

Crash ==
    /\ mode # "crashed"
    /\ mode' = "crashed"
    /\ handoff' = {}
    /\ queue' = [w \in Workers |-> <<>>]
    /\ active' = [w \in Workers |-> {}]
    /\ UNCHANGED <<capacity, accepted, kafka, recovery, wallet, confirmed, credits>>

Recover(c) ==
    /\ c \in accepted \ (recovery \cup confirmed)
    /\ recovery' = recovery \cup {c}
    /\ UNCHANGED <<capacity, mode, accepted, handoff, queue, active, kafka, wallet, confirmed, credits>>

InDelivery(c) == c \in (active[Lane(c)] \cup kafka \cup recovery)

Materialize(c) ==
    /\ InDelivery(c) /\ c \notin wallet
    /\ wallet' = wallet \cup {c}
    /\ UNCHANGED <<capacity, mode, accepted, handoff, queue, active, kafka, recovery, confirmed, credits>>

Confirm(c) ==
    /\ InDelivery(c) /\ c \in wallet
    /\ confirmed' = confirmed \cup {c}
    /\ credits' = IF c \in confirmed THEN credits ELSE [credits EXCEPT ![c] = @ + 1]
    /\ UNCHANGED <<capacity, mode, accepted, handoff, queue, active, kafka, recovery, wallet>>

AckKafka(c) ==
    /\ c \in (confirmed \cap kafka)
    /\ kafka' = kafka \ {c}
    /\ UNCHANGED <<capacity, mode, accepted, handoff, queue, active, recovery, wallet, confirmed, credits>>

Next ==
    \/ Stop \/ Crash
    \/ \E w \in Workers : TakeBatch(w)
    \/ \E c \in Claims :
         \/ Accept(c) \/ Dispatch(c) \/ FinishLocal(c)
         \/ Recover(c) \/ Materialize(c) \/ Confirm(c) \/ AckKafka(c)

Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A c \in Claims : WF_vars(Recover(c)) /\ WF_vars(Materialize(c)) /\ WF_vars(Confirm(c))

QueueBound ==
    \A w \in Workers :
       /\ Len(queue[w]) <= capacity /\ Cardinality(active[w]) <= BatchSize
       /\ Len(queue[w]) = Cardinality(Members(queue[w]))
       /\ Members(queue[w]) \cap active[w] = {}
       /\ \A c \in Members(queue[w]) \cup active[w] : Lane(c) = w

FixedIdentity ==
    /\ confirmed \subseteq wallet /\ wallet \subseteq accepted
    /\ handoff \cap (Local \cup kafka) = {}
    /\ (handoff \cup Local \cup kafka \cup recovery) \subseteq accepted

CreditOnce ==
    \A c \in Claims : credits[c] = (IF c \in confirmed THEN 1 ELSE 0)

Durability ==
    [][accepted \subseteq accepted' /\ wallet \subseteq wallet' /\ confirmed \subseteq confirmed']_vars

EventuallyConfirmed ==
    \A c \in Claims : (c \in accepted) ~> (c \in confirmed)
====
