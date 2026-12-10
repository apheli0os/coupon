---- MODULE RefundDlqRegistry ----
EXTENDS Naturals

Positions == 1..3
Sources == {1, 2}
Source(i) == IF i < 3 THEN 1 ELSE 2

VARIABLES retention, last, low, cursor, seen, gaps, acknowledged, verified, closed
vars == <<retention, last, low, cursor, seen, gaps, acknowledged, verified, closed>>

Init ==
    /\ retention \in BOOLEAN
    /\ last = 0 /\ low = 1 /\ cursor = 1
    /\ seen = {} /\ gaps = {} /\ acknowledged = {} /\ verified = {} /\ closed = {}

Append == /\ last < 3 /\ last' = last + 1
          /\ UNCHANGED <<retention, low, cursor, seen, gaps, acknowledged, verified, closed>>

Expire == /\ retention /\ low <= last /\ low' = low + 1
          /\ UNCHANGED <<retention, last, cursor, seen, gaps, acknowledged, verified, closed>>

Discover ==
    /\ cursor \in low..last
    /\ seen' = seen \cup {Source(cursor)}
    /\ cursor' = cursor + 1
    /\ UNCHANGED <<retention, last, low, gaps, acknowledged, verified, closed>>

RegisterGap ==
    /\ cursor < low
    /\ gaps' = gaps \cup (cursor..(low - 1))
    /\ cursor' = low
    /\ UNCHANGED <<retention, last, low, seen, acknowledged, verified, closed>>

VerifyRefund(s) ==
    /\ s \in seen \ verified
    /\ verified' = verified \cup {s}
    /\ UNCHANGED <<retention, last, low, cursor, seen, gaps, acknowledged, closed>>

Close(s) ==
    /\ s \in verified \ closed
    /\ closed' = closed \cup {s}
    /\ UNCHANGED <<retention, last, low, cursor, seen, gaps, acknowledged, verified>>

AcknowledgeGap ==
    /\ gaps # acknowledged
    /\ acknowledged' = gaps
    /\ UNCHANGED <<retention, last, low, cursor, seen, gaps, verified, closed>>

Next == \/ Append \/ Expire \/ Discover \/ RegisterGap \/ AcknowledgeGap
        \/ \E s \in Sources : VerifyRefund(s) \/ Close(s)

Spec == Init /\ [][Next]_vars /\ WF_vars(Append) /\ WF_vars(Discover) /\ WF_vars(RegisterGap)
        /\ (\A s \in Sources : WF_vars(VerifyRefund(s)) /\ WF_vars(Close(s)))

OpenCases == seen \ closed
Clear == cursor > last /\ OpenCases = {} /\ gaps = acknowledged
ScannedEvidence == \A i \in 1..(cursor - 1) : i \in gaps \/ Source(i) \in seen
ClosureEvidence == closed \subseteq verified /\ verified \subseteq seen /\ acknowledged \subseteq gaps
ClearNeedsEvidence == Clear => (\A i \in 1..last : Source(i) \in closed \/ i \in acknowledged)
ClosedStaysClosed == \A s \in Sources : [](s \in closed => [](s \in closed))
RetainedFlowCompletes == ~retention => <>(last = 3 /\ Clear /\ closed = Sources)
====
