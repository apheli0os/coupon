---- MODULE SeckillReceiptClient ----
EXTENDS Naturals, Sequences

CONSTANT Users
Keys == {1, 2}
NoKey == 0
NoRequest == <<>>
NoRead == [request |-> NoRequest, manual |-> FALSE, live |-> FALSE, reply |-> NoRequest]
Evidence(status, code, backlogMessage, retryOne, fallback) ==
  [status |-> status, code |-> code, backlog |-> backlogMessage, retry |-> retryOne, service |-> fallback]
Refusals == {Evidence(200, 2004, FALSE, FALSE, FALSE), Evidence(503, 503, TRUE, TRUE, FALSE)}
Ambiguous == {Evidence(0, 0, FALSE, FALSE, FALSE), Evidence(500, 2004, FALSE, FALSE, FALSE),
              Evidence(503, 500, FALSE, FALSE, FALSE), Evidence(200, 0, FALSE, FALSE, FALSE),
              Evidence(202, 0, FALSE, FALSE, FALSE),
              Evidence(503, 503, TRUE, TRUE, TRUE), Evidence(503, 503, FALSE, TRUE, FALSE),
              Evidence(503, 503, TRUE, FALSE, FALSE)}
Confirmed(e) == (e.status = 200 /\ e.code = 2004)
                \/ (e.status = 503 /\ e.code = 503 /\ e.backlog /\ e.retry /\ ~e.service)
VARIABLES user, saved, posted, committed, known, buying, reading, uncertain, rejected, browserSession
vars == <<user, saved, posted, committed, known, buying, reading, uncertain, rejected, browserSession>>
SessionMatches == browserSession.owner = user /\ browserSession.tokenMatches

Init ==
  /\ user \in Users
  /\ browserSession = [owner |-> user, tokenMatches |-> TRUE]
  /\ rejected = {}
  /\ \/ /\ saved = [u \in Users |-> NoKey]
        /\ posted = [u \in Users |-> <<>>]
        /\ uncertain = {} /\ committed = {}
     \/ \E key \in Keys :
          /\ saved = [u \in Users |-> IF u = user THEN key ELSE NoKey]
          /\ posted = [u \in Users |-> IF u = user THEN <<key>> ELSE <<>>]
          /\ uncertain = {<<user, key>>} /\ committed \in SUBSET uncertain
  /\ known = [u \in Users |-> NoRequest]
  /\ buying = NoRequest /\ reading = NoRead

ClickBuy(key) ==
  /\ SessionMatches
  /\ saved[user] = NoKey /\ buying = NoRequest
  /\ saved' = [saved EXCEPT ![user] = key]
  /\ posted' = [posted EXCEPT ![user] = Append(@, key)]
  /\ buying' = <<user, key>>
  /\ UNCHANGED <<user, committed, known, reading, uncertain, rejected, browserSession>>

ServerCommit(u) ==
  /\ Len(posted[u]) > 0
  /\ LET req == <<u, posted[u][1]>> IN
       /\ req = buying \/ req \in uncertain
       /\ committed' = committed \cup {req}
  /\ UNCHANGED <<user, saved, posted, known, buying, reading, uncertain, rejected, browserSession>>

FailureReply(e) ==
  /\ SessionMatches
  /\ buying # NoRequest
  /\ e \in Ambiguous \/ buying \notin committed \/ buying \in uncertain
  /\ uncertain' = IF e \in Ambiguous THEN uncertain \cup {buying} ELSE uncertain
  /\ rejected' = IF Confirmed(e) /\ buying \notin uncertain THEN rejected \cup {buying} ELSE rejected
  /\ buying' = NoRequest
  /\ UNCHANGED <<user, saved, posted, committed, known, reading, browserSession>>

ReceiveBuyReply ==
  /\ SessionMatches
  /\ buying \in committed /\ known' = [known EXCEPT ![user] = buying]
  /\ buying' = NoRequest
  /\ UNCHANGED <<user, saved, posted, committed, reading, uncertain, rejected, browserSession>>

ReplaceSharedSession(u, tokenMatches) ==
  /\ browserSession' = [owner |-> u, tokenMatches |-> tokenMatches]
  /\ UNCHANGED <<user, saved, posted, committed, known, buying, reading, uncertain, rejected>>

DropStaleRun ==
  /\ ~SessionMatches /\ (buying # NoRequest \/ reading.live)
  /\ buying' = NoRequest /\ reading' = [reading EXCEPT !.live = FALSE]
  /\ uncertain' = IF buying # NoRequest THEN uncertain \cup {buying} ELSE uncertain
  /\ UNCHANGED <<user, saved, posted, committed, known, rejected, browserSession>>

ResetView(u) ==
  /\ user' = u /\ buying' = NoRequest
  /\ browserSession' = [owner |-> u, tokenMatches |-> TRUE]
  /\ reading' = [reading EXCEPT !.live = FALSE]
  /\ uncertain' = IF buying # NoRequest THEN uncertain \cup {buying} ELSE uncertain
  /\ UNCHANGED <<saved, posted, committed, known, rejected>>

BeginRead(manual) ==
  /\ SessionMatches
  /\ reading = NoRead /\ buying = NoRequest
  /\ saved[user] # NoKey /\ known[user] = NoRequest
  /\ manual \/ <<user, saved[user]>> \notin rejected
  /\ ~manual \/ Len(posted[user]) < 2
  /\ LET req == <<user, saved[user]>> IN
       reading' = [request |-> req, manual |-> manual, live |-> TRUE,
                   reply |-> IF req \in committed THEN req ELSE NoRequest]
  /\ UNCHANGED <<user, saved, posted, committed, known, buying, uncertain, rejected, browserSession>>

ReadFailed ==
  /\ reading # NoRead /\ reading' = NoRead
  /\ UNCHANGED <<user, saved, posted, committed, known, buying, uncertain, rejected, browserSession>>

ReceiveReceipt ==
  /\ SessionMatches
  /\ reading # NoRead /\ reading.live /\ reading.reply # NoRequest
  /\ known' = [known EXCEPT ![user] = reading.reply] /\ reading' = NoRead
  /\ UNCHANGED <<user, saved, posted, committed, buying, uncertain, rejected, browserSession>>

ManualMiss ==
  /\ SessionMatches
  /\ reading # NoRead /\ reading.live /\ reading.manual /\ reading.reply = NoRequest
  /\ buying' = reading.request
  /\ posted' = [posted EXCEPT ![user] = Append(@, reading.request[2])]
  /\ reading' = NoRead
  /\ rejected' = rejected \ {reading.request}
  /\ UNCHANGED <<user, saved, committed, known, uncertain, browserSession>>

ReadWithoutChange ==
  /\ reading # NoRead
  /\ ~reading.live \/ (~reading.manual /\ reading.reply = NoRequest)
  /\ reading' = NoRead
  /\ UNCHANGED <<user, saved, posted, committed, known, buying, uncertain, rejected, browserSession>>

Next ==
  \/ \E key \in Keys : ClickBuy(key)
  \/ \E u \in Users : ServerCommit(u) \/ ResetView(u)
  \/ \E u \in Users, sameToken \in BOOLEAN : ReplaceSharedSession(u, sameToken)
  \/ DropStaleRun
  \/ \E manual \in BOOLEAN : BeginRead(manual)
  \/ \E e \in Refusals \cup Ambiguous : FailureReply(e)
  \/ ReceiveBuyReply \/ ReadFailed \/ ReceiveReceipt \/ ManualMiss \/ ReadWithoutChange
Spec == Init /\ [][Next]_vars

OriginalKey ==
  \A u \in Users :
    /\ (saved[u] = NoKey) = (Len(posted[u]) = 0)
    /\ \A i \in 1..Len(posted[u]) : posted[u][i] = saved[u]

OriginalReceipt ==
  \A u \in Users : known[u] # NoRequest => known[u] = <<u, saved[u]>> /\ known[u] \in committed

CurrentRead ==
  reading.live => reading.request = <<user, saved[user]>>

UnknownCanRead ==
  SessionMatches /\ <<user, saved[user]>> \in uncertain /\ known[user] = NoRequest /\ buying = NoRequest /\ reading = NoRead
    => ENABLED BeginRead(FALSE)

BoundSessionOnly ==
  [][(posted' # posted \/ known' # known \/ (reading = NoRead /\ reading' # NoRead)) => SessionMatches]_vars

NoFalseRejection == rejected \intersect (uncertain \cup committed) = {}

FreshRefusalRecorded ==
  [][(buying # NoRequest /\ buying \notin uncertain /\ \E e \in Refusals : FailureReply(e)) => buying \in rejected']_vars

OnlyExplicitSubmissions ==
  [][posted' # posted =>
    \/ \E key \in Keys : ClickBuy(key)
    \/ /\ reading # NoRead /\ reading.manual /\ reading.live /\ reading.reply = NoRequest
       /\ reading.request = <<user, saved[user]>>]_vars

StaleReplyHasNoEffect ==
  [][(reading # NoRead /\ reading' = NoRead /\ ~reading.live) => UNCHANGED <<posted, known, buying>>]_vars
====
