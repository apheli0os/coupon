---- MODULE KafkaFenceReadSharing ----
EXTENDS Naturals

Tickets == 1..3
Partitions == 1..2
Watermarks == [p \in Partitions |-> 0]
VARIABLES logEnd, issued, requestedAt, cutoff, captured, syncedThrough, observed, answers, reporting
vars == <<logEnd, issued, requestedAt, cutoff, captured, syncedThrough, observed, answers, reporting>>

Init ==
    /\ logEnd = Watermarks /\ issued = 0
    /\ requestedAt = [i \in Tickets |-> Watermarks]
    /\ cutoff = 0 /\ captured = Watermarks
    /\ syncedThrough = 0 /\ observed = [i \in Tickets |-> Watermarks]
    /\ answers = [i \in Tickets |-> Watermarks]
    /\ reporting = {}

Append(p) ==
    /\ logEnd[p] < 2
    /\ logEnd' = [logEnd EXCEPT ![p] = @ + 1]
    /\ UNCHANGED <<issued, requestedAt, cutoff, captured, syncedThrough, observed, answers, reporting>>

Issue ==
    /\ issued < 3 /\ issued' = issued + 1
    /\ requestedAt' = [requestedAt EXCEPT ![issued + 1] = logEnd]
    /\ UNCHANGED <<logEnd, cutoff, captured, syncedThrough, observed, answers, reporting>>

Start ==
    /\ cutoff = 0 /\ syncedThrough < issued
    /\ cutoff' = issued /\ captured' = logEnd
    /\ UNCHANGED <<logEnd, issued, requestedAt, syncedThrough, observed, answers, reporting>>

Budget == 3
Metadata == {<<1,2>>, <<2,1>>, <<1>>, <<1,1>>, <<1,3>>, <<2,1,2>>}
CompleteMap(meta) ==
    DOMAIN meta = 1..2 /\ {meta[i] : i \in DOMAIN meta} = Partitions
Samples ==
    {<<p, <<1,2>>, 0, 1>> : p \in SUBSET Partitions}
    \cup {<<Partitions, meta, 1, 1>> : meta \in Metadata}
    \cup {<<Partitions, <<2,1>>, 1, 2>>, <<Partitions, <<1,2>>, 2, 2>>}
CanPublish(sample) ==
    /\ sample[1] = Partitions /\ CompleteMap(sample[2])
    /\ sample[3] + sample[4] < Budget
Complete(sample) ==
    /\ cutoff > 0 /\ cutoff' = 0
    /\ IF CanPublish(sample) THEN
           /\ syncedThrough' = cutoff
           /\ observed' = [i \in Tickets |-> IF syncedThrough < i /\ i <= cutoff
                                               THEN captured ELSE observed[i]]
       ELSE UNCHANGED <<syncedThrough, observed>>
    /\ UNCHANGED <<logEnd, issued, requestedAt, captured, answers, reporting>>

Reply(i) ==
    /\ i <= syncedThrough /\ answers[i] = Watermarks
    /\ answers' = [answers EXCEPT ![i] = [p \in Partitions |-> observed[i][p] + 1]]
    /\ reporting' = reporting \cup {i}
    /\ UNCHANGED <<logEnd, issued, requestedAt, cutoff, captured, syncedThrough, observed>>

FinishMeasurement(i) ==
    /\ i \in reporting
    /\ reporting' = reporting \ {i}
    /\ UNCHANGED <<logEnd, issued, requestedAt, cutoff, captured, syncedThrough, observed, answers>>

Next ==
    \/ Issue \/ Start
    \/ \E p \in Partitions : Append(p)
    \/ \E sample \in Samples : Complete(sample)
    \/ \E i \in Tickets : Reply(i)
    \/ \E i \in Tickets : FinishMeasurement(i)

Spec == Init /\ [][Next]_vars /\ \A i \in Tickets : WF_vars(Reply(i))
CoveredTicketProgress ==
    \A i \in Tickets : (i <= syncedThrough) ~> (answers[i] # Watermarks)
FreshRead == \A i \in Tickets : answers[i] # Watermarks =>
    /\ i <= syncedThrough
    /\ \A p \in Partitions : answers[i][p] >= requestedAt[i][p] + 1
NoEarlyJoin == cutoff = 0 \/ (syncedThrough < cutoff /\ cutoff <= issued)
MeasuredAfterDecision == \A i \in reporting : answers[i] # Watermarks /\ i <= syncedThrough
GroupFailureKeepsUncovered ==
    [][(cutoff > 0 /\ cutoff' = 0 /\ syncedThrough' = syncedThrough)
         => \A i \in (syncedThrough + 1)..cutoff : answers'[i] = Watermarks]_vars
JoinedBeforeCapture ==
    [][syncedThrough' > syncedThrough =>
        \A i \in (syncedThrough + 1)..syncedThrough' :
            \A p \in Partitions : captured[p] >= requestedAt[i][p]]_vars
StableReply == \A i \in Tickets : answers[i] # Watermarks => answers'[i] = answers[i]
NoRewriteDuringMeasurement == [][StableReply]_vars
SharedReadRequiresCompleteSync == [][syncedThrough' > syncedThrough =>
    /\ syncedThrough' = cutoff
    /\ cutoff' = 0
    /\ \A i \in (syncedThrough + 1)..cutoff : observed'[i] = captured]_vars
RetainSnapshotUntilReply ==
    [][\A i \in 1..syncedThrough : observed'[i] = observed[i]]_vars
IncompletePartitionsCannotPublish ==
    [][(\E s \in Samples : s[1] # Partitions /\ Complete(s)) =>
        cutoff' = 0 /\ UNCHANGED <<syncedThrough, observed, answers>>]_vars
OnlyCompleteMetadata ==
    \A meta \in Metadata : CompleteMap(meta) = (meta \in {<<1,2>>, <<2,1>>})
InvalidOrExpiredCannotPublish ==
    [][(\E s \in Samples : (~CompleteMap(s[2]) \/ s[3] + s[4] >= Budget) /\ Complete(s)) =>
        cutoff' = 0 /\ UNCHANGED <<syncedThrough, observed, answers>>]_vars
SharedRepliesCoverEveryLane ==
    \A i \in Tickets : answers[i] # Watermarks =>
        \A p \in Partitions : answers[i][p] > 0 /\ answers[i][p] = observed[i][p] + 1
SyncedOffsetSkipPreservesFreshness ==
    \A i \in Tickets :
        \A p \in Partitions :
            (answers[i] # Watermarks /\ observed[i][p] >= requestedAt[i][p]) =>
                answers[i][p] >= requestedAt[i][p] + 1
====
