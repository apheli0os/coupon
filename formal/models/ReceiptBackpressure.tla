---- MODULE ReceiptBackpressure ----
EXTENDS Naturals
VARIABLES kafkaHealth, receiptHealth, accepted, serving, policy, queued, reply, rejected
VARIABLES otherHealth, hazard, clockState, soldJoined, ready, redisReceipt
vars == <<kafkaHealth, receiptHealth, accepted, serving, policy, queued, reply, rejected, otherHealth, hazard, clockState, soldJoined, ready, redisReceipt>>

Init == /\ kafkaHealth = 0 /\ receiptHealth = 0 /\ accepted = FALSE /\ serving = TRUE
        /\ policy \in {"protected", "localRaw"}
        /\ queued = FALSE /\ reply = "NONE" /\ rejected = FALSE
        /\ otherHealth = 0 /\ hazard = "UNKNOWN" /\ clockState = "UNCALIBRATED"
        /\ soldJoined = FALSE /\ ready = FALSE
        /\ redisReceipt \in {"NONE", "REDIS", "ARCHIVE", "SQL"}

Streak(previous, good) == IF ~good THEN 0 ELSE IF previous < 3 THEN previous + 1 ELSE 3
ObserveKafka(good) == /\ kafkaHealth' = Streak(kafkaHealth, good)
                      /\ UNCHANGED <<receiptHealth, accepted, serving, policy, queued, reply, rejected>>
ObserveReceipt(outcome, clock) ==
  /\ hazard' = outcome
  /\ clockState' = clock
  /\ LET trusted == clock # "UNCALIBRATED"
     IN /\ receiptHealth' = Streak(receiptHealth, trusted /\ outcome \in {"CLEAR","OTHER_ISOLATED"})
        /\ otherHealth' = Streak(otherHealth, trusted /\ outcome \in {"CLEAR","THIS_ISOLATED"})
  /\ UNCHANGED <<kafkaHealth, accepted, serving, policy, queued, reply, rejected>>
Toggle == /\ serving' = ~serving
          /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, policy, queued, reply, rejected>>

Permitted == serving /\ (policy = "localRaw" \/ (kafkaHealth = 3 /\ receiptHealth = 3))
Queue == /\ ~queued /\ Permitted /\ queued' = TRUE /\ reply' = "NONE"
         /\ rejected' = FALSE
         /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy>>
FastFail == /\ ~queued /\ ~Permitted /\ ~accepted /\ reply' = "BUSY_BEFORE_LOCK"
            /\ rejected' = TRUE
            /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy, queued>>
ReplayWithoutLock == /\ ~queued /\ ~Permitted /\ accepted /\ reply' = "REPLAY"
                     /\ rejected' = FALSE
                     /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy, queued>>
DecideUnderLock == /\ queued /\ queued' = FALSE
                   /\ rejected' = (~accepted /\ ~Permitted)
                   /\ reply' = IF accepted THEN "REPLAY" ELSE IF Permitted THEN "ACCEPTED" ELSE "BUSY_AFTER_LOCK"
                   /\ accepted' = (accepted \/ Permitted)
                   /\ UNCHANGED <<kafkaHealth, receiptHealth, serving, policy>>

LeaveQueue == /\ queued /\ queued' = FALSE /\ reply' = IF accepted THEN "REPLAY" ELSE "RETRY"
              /\ rejected' = FALSE
              /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy>>
WorkerUnavailable ==
    /\ ~queued /\ reply' = IF accepted THEN "REPLAY" ELSE "LEASE_UNAVAILABLE"
    /\ rejected' = FALSE
    /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy, queued>>
ReplaySaturated ==
    /\ ~queued /\ reply' = "REPLAY_UNAVAILABLE" /\ rejected' = FALSE
    /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy, queued>>
HandleRequests ==
    \/ ((Toggle \/ Queue \/ FastFail \/ ReplayWithoutLock \/ DecideUnderLock \/ LeaveQueue
         \/ WorkerUnavailable \/ ReplaySaturated \/ (\E healthy \in BOOLEAN : ObserveKafka(healthy))) /\ UNCHANGED <<otherHealth, hazard, clockState>>)
    \/ \E outcome \in {"CLEAR","THIS_ISOLATED","OTHER_ISOLATED","UNKNOWN"},
          clock \in {"NORMAL","BACKWARD_CALIBRATED","FORWARD_CALIBRATED","UNCALIBRATED"} :
            ObserveReceipt(outcome, clock)
Join(group) ==
  /\ soldJoined' = (soldJoined \/ group = "sales")
  /\ ready' = (ready \/ group = "sales")
  /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy, queued, reply, rejected, otherHealth, hazard, clockState>>
ReserveRedis ==
    /\ ~queued /\ serving /\ redisReceipt = "NONE"
    /\ (policy = "localRaw" \/ kafkaHealth = 3)
    /\ redisReceipt' = "REDIS" /\ reply' = "PROVISIONAL" /\ rejected' = FALSE
    /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy, queued, otherHealth, hazard, clockState, soldJoined, ready>>
RedisDrain(keyed, online) ==
    /\ ~queued /\ ~serving
    /\ reply' = CASE ~keyed -> "BUSY_BEFORE_LOCK"
                   [] keyed /\ redisReceipt = "SQL" -> "DURABLY_ACCEPTED"
                   [] keyed /\ redisReceipt = "ARCHIVE" -> "PROVISIONAL"
                   [] keyed /\ redisReceipt \in {"NONE", "REDIS"} /\ ~online -> "LOOKUP_UNAVAILABLE"
                   [] keyed /\ redisReceipt = "REDIS" /\ online -> "PROVISIONAL"
                   [] keyed /\ redisReceipt = "NONE" /\ online -> "BUSY_BEFORE_LOCK"
    /\ rejected' = (reply' = "BUSY_BEFORE_LOCK")
    /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy, queued, otherHealth, hazard, clockState, soldJoined, ready, redisReceipt>>
GatewayRefusal ==
  /\ policy = "protected" /\ kafkaHealth < 3 /\ ~queued
  /\ reply' = "NOT_FORWARDED" /\ rejected' = FALSE
  /\ UNCHANGED <<kafkaHealth, receiptHealth, accepted, serving, policy, queued, otherHealth, hazard,
                 clockState, soldJoined, ready, redisReceipt>>
NotForwardedPreservesHistory == [][GatewayRefusal => UNCHANGED <<accepted, queued, redisReceipt>>]_vars
Next == \/ GatewayRefusal
        \/ HandleRequests /\ UNCHANGED <<soldJoined,ready,redisReceipt>>
        \/ (\E group \in {"sales","cancel"} : Join(group)) /\ UNCHANGED redisReceipt
        \/ ReserveRedis
        \/ \E keyed, online \in BOOLEAN : RedisDrain(keyed, online)
RedisDrainCloses == [][~serving => redisReceipt' = redisReceipt]_vars
RedisIndependentOfSqlBacklog == (~queued /\ serving /\ redisReceipt = "NONE" /\ kafkaHealth = 3) => ENABLED ReserveRedis
RedisDrainRejectsUnkeyed == (~queued /\ ~serving) => ENABLED (RedisDrain(FALSE, TRUE) /\ rejected')
RedisDrainRejectsAbsent == (~queued /\ ~serving /\ redisReceipt = "NONE") => ENABLED (RedisDrain(TRUE, TRUE) /\ rejected')
RedisDrainReplaysOriginal ==
    (~queued /\ ~serving /\ redisReceipt # "NONE") =>
        ENABLED (RedisDrain(TRUE, TRUE) /\ reply' = (IF redisReceipt = "SQL" THEN "DURABLY_ACCEPTED" ELSE "PROVISIONAL"))
RedisDrainDuringOutage ==
    (~queued /\ ~serving) =>
        ENABLED (RedisDrain(TRUE, FALSE) /\ ~rejected'
                 /\ reply' = (CASE redisReceipt = "SQL" -> "DURABLY_ACCEPTED"
                                [] redisReceipt = "ARCHIVE" -> "PROVISIONAL"
                                [] OTHER -> "LOOKUP_UNAVAILABLE"))
DispatchScan(sqlMode, probe) == sqlMode \/ probe = "due"
DispatchClaimable == accepted \/ redisReceipt = "SQL"
DispatchWithLegacyWork ==
    /\ (DispatchClaimable => DispatchScan(FALSE, "due"))
    /\ \A probe \in {"due", "empty", "error"} :
         /\ DispatchScan(TRUE, probe)
         /\ (DispatchScan(FALSE, probe) => probe = "due")
WaitForConfirmationConsumer == ready => soldJoined
LeaseFailureCannotIssue == reply = "LEASE_UNAVAILABLE" => ~accepted
LeaseFailureAllowsReplay == (~queued /\ accepted) => ENABLED (WorkerUnavailable /\ reply' = "REPLAY")
Spec == Init /\ [][Next]_vars
LookupRequiresReceipt == reply \in {"REPLAY", "ACCEPTED"} => accepted
RejectionMatchesOutcome == rejected <=> reply \in {"BUSY_BEFORE_LOCK", "BUSY_AFTER_LOCK"}
FreshForNew == [][(policy = "protected" /\ ~accepted /\ accepted') => (kafkaHealth = 3 /\ receiptHealth = 3)]_vars
DrainAlwaysCloses == [][(~accepted /\ accepted') => serving]_vars
RawCanMeasure == (policy = "localRaw" /\ serving /\ ~queued) => ENABLED Queue
ClosedGateSkipsLock == (~queued /\ ~Permitted) => ~ENABLED Queue
ClosedGateAllowsReplay == (~queued /\ ~Permitted /\ accepted) => ENABLED ReplayWithoutLock
SaturationNotCountedAsBacklog == reply = "REPLAY_UNAVAILABLE" => ~rejected
SaturationPreservesReceipt == [][ReplaySaturated => accepted' = accepted]_vars
QueuedReplaySurvivesGateClosure == [][(queued /\ accepted /\ ~queued') => reply' = "REPLAY"]_vars
SharedFailureClosesBoth == hazard = "UNKNOWN" => (receiptHealth = 0 /\ otherHealth = 0)
UncalibratedClockFailsClosed == clockState = "UNCALIBRATED" => (receiptHealth = 0 /\ otherHealth = 0)
IsolatedScopeCannotAdmit == (hazard = "THIS_ISOLATED" /\ policy = "protected") => ~Permitted
OtherScopeCanRecover == hazard = "THIS_ISOLATED" /\ otherHealth = 3 => receiptHealth = 0
====
