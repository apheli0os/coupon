---- MODULE ClockRollbackBacklog ----
EXTENDS Naturals, Integers, FiniteSets

CONSTANTS MaxAge, MaxTime

Rows == {"A1", "A2", "B"}
DbOffset == 10
NoneBorn == MaxTime + 1

VARIABLES mono, dbClock, pending, enqueued, bornMono, acceptedDb,
          anchorValid, anchorMono, anchorDb, anchorMaxAge,
          shiftActive, shiftMag, shiftCeiling, shiftBornLower,
          unverifiedActive, unverifiedMag, unverifiedCeiling,
          trackedBorn, lastEvalAge, lastUncalibrated, healthyStreak,
          sampled, gapPending, hadAnchorAtSample

vars == <<mono, dbClock, pending, enqueued, bornMono, acceptedDb,
          anchorValid, anchorMono, anchorDb, anchorMaxAge,
          shiftActive, shiftMag, shiftCeiling, shiftBornLower,
          unverifiedActive, unverifiedMag, unverifiedCeiling,
          trackedBorn, lastEvalAge, lastUncalibrated, healthyStreak,
          sampled, gapPending, hadAnchorAtSample>>

Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b

Rank(r) == CASE r = "A1" -> 1 [] r = "A2" -> 2 [] OTHER -> 3

OldestPending ==
  CHOOSE r \in pending :
    \A other \in pending :
      acceptedDb[r] < acceptedDb[other] \/ (acceptedDb[r] = acceptedDb[other] /\ Rank(r) <= Rank(other))

Init ==
  /\ mono = 0
  /\ dbClock = DbOffset
  /\ pending = {"A1"}
  /\ enqueued = {"A1"}
  /\ bornMono = [r \in Rows |-> 0]
  /\ acceptedDb = [r \in Rows |-> DbOffset]
  /\ anchorValid = FALSE
  /\ anchorMono = 0
  /\ anchorDb = DbOffset
  /\ anchorMaxAge = 0
  /\ shiftActive = FALSE
  /\ shiftMag = 0
  /\ shiftCeiling = 0
  /\ shiftBornLower = NoneBorn
  /\ unverifiedActive = FALSE
  /\ unverifiedMag = 0
  /\ unverifiedCeiling = 0
  /\ trackedBorn = [r \in Rows |-> NoneBorn]
  /\ lastEvalAge = -1
  /\ lastUncalibrated = TRUE
  /\ healthyStreak = 0
  /\ sampled = FALSE
  /\ gapPending = FALSE
  /\ hadAnchorAtSample = FALSE

EnqueueRow(r) ==
  /\ ~sampled
  /\ r \notin enqueued
  /\ IF r = "A2" THEN ~shiftActive /\ mono <= 1 ELSE TRUE
  /\ IF r = "B" THEN shiftActive \/ mono >= 1 ELSE TRUE
  /\ enqueued' = enqueued \cup {r}
  /\ pending' = pending \cup {r}
  /\ bornMono' = [bornMono EXCEPT ![r] = mono]
  /\ acceptedDb' = [acceptedDb EXCEPT ![r] = dbClock]
  /\ UNCHANGED <<mono, dbClock, anchorValid, anchorMono, anchorDb, anchorMaxAge,
                 shiftActive, shiftMag, shiftCeiling, shiftBornLower,
                 unverifiedActive, unverifiedMag, unverifiedCeiling,
                 trackedBorn, lastEvalAge, lastUncalibrated, healthyStreak, sampled, gapPending, hadAnchorAtSample>>

DeliverRow(r) ==
  /\ ~sampled
  /\ r \in pending
  /\ dbClock >= acceptedDb[r]
  /\ pending' = pending \ {r}
  /\ UNCHANGED <<mono, dbClock, enqueued, bornMono, acceptedDb, anchorValid, anchorMono, anchorDb, anchorMaxAge,
                 shiftActive, shiftMag, shiftCeiling, shiftBornLower,
                 unverifiedActive, unverifiedMag, unverifiedCeiling,
                 trackedBorn, lastEvalAge, lastUncalibrated, healthyStreak, sampled, gapPending, hadAnchorAtSample>>

Tick ==
  /\ mono < MaxTime
  /\ (sampled \/ ~anchorValid \/ gapPending)
  /\ mono' = mono + 1
  /\ dbClock' = dbClock + 1
  /\ sampled' = FALSE
  /\ UNCHANGED <<pending, enqueued, bornMono, acceptedDb, anchorValid, anchorMono, anchorDb, anchorMaxAge,
                 shiftActive, shiftMag, shiftCeiling, shiftBornLower,
                 unverifiedActive, unverifiedMag, unverifiedCeiling,
                 trackedBorn, lastEvalAge, lastUncalibrated, healthyStreak, gapPending, hadAnchorAtSample>>

BackwardStep(delta) ==
  /\ delta \in {1, 3}
  /\ dbClock - delta >= 1
  /\ ~shiftActive
  /\ anchorValid
  /\ ~sampled
  /\ dbClock' = dbClock - delta
  /\ UNCHANGED <<mono, pending, enqueued, bornMono, acceptedDb, anchorValid, anchorMono, anchorDb, anchorMaxAge,
                 shiftActive, shiftMag, shiftCeiling, shiftBornLower,
                 unverifiedActive, unverifiedMag, unverifiedCeiling,
                 trackedBorn, lastEvalAge, lastUncalibrated, healthyStreak, sampled, gapPending, hadAnchorAtSample>>

SampleFaultOrSlow ==
  /\ ~sampled
  /\ anchorValid
  /\ ~gapPending
  /\ gapPending' = TRUE
  /\ unverifiedActive' = (unverifiedActive \/ shiftActive)
  /\ unverifiedMag' = IF shiftActive THEN Max(unverifiedMag, shiftMag) ELSE unverifiedMag
  /\ unverifiedCeiling' = IF shiftActive THEN Max(unverifiedCeiling, shiftCeiling) ELSE unverifiedCeiling
  /\ lastEvalAge' = -1
  /\ lastUncalibrated' = TRUE
  /\ healthyStreak' = 0
  /\ sampled' = TRUE
  /\ hadAnchorAtSample' = anchorValid
  /\ UNCHANGED <<mono, dbClock, pending, enqueued, bornMono, acceptedDb, anchorValid, anchorMono, anchorDb, anchorMaxAge,
                 shiftActive, shiftMag, shiftCeiling, shiftBornLower, trackedBorn>>

SampleEmpty ==
  /\ ~sampled
  /\ pending = {}
  /\ anchorValid' = TRUE
  /\ anchorMono' = mono
  /\ anchorDb' = dbClock
  /\ anchorMaxAge' = 0
  /\ shiftActive' = FALSE
  /\ shiftMag' = 0
  /\ shiftCeiling' = 0
  /\ shiftBornLower' = NoneBorn
  /\ unverifiedActive' = FALSE
  /\ unverifiedMag' = 0
  /\ unverifiedCeiling' = 0
  /\ trackedBorn' = [r \in Rows |-> NoneBorn]
  /\ lastEvalAge' = 0
  /\ lastUncalibrated' = FALSE
  /\ healthyStreak' = IF gapPending THEN 1 ELSE IF healthyStreak < 3 THEN healthyStreak + 1 ELSE 3
  /\ sampled' = TRUE
  /\ gapPending' = FALSE
  /\ hadAnchorAtSample' = anchorValid
  /\ UNCHANGED <<mono, dbClock, pending, enqueued, bornMono, acceptedDb>>

SamplePending ==
  /\ ~sampled
  /\ pending # {}
  /\ LET r == OldestPending
         rawAge == dbClock - acceptedDb[r]
         monoGap == IF anchorValid THEN mono - anchorMono ELSE 0
         dbElapsed == IF anchorValid THEN dbClock - anchorDb ELSE 0
         backward == anchorValid /\ dbElapsed < monoGap
         stepUpper == IF backward THEN monoGap - dbElapsed ELSE 0
         boundary == IF anchorValid THEN anchorDb + monoGap ELSE dbClock
         preBorn == IF anchorValid /\ anchorMaxAge >= 0 THEN anchorMono - anchorMaxAge ELSE NoneBorn
         known == trackedBorn[r]
         knownAge == IF known # NoneBorn THEN mono - known ELSE -1
         activeUnv == unverifiedActive \/ (gapPending /\ shiftActive)
         unvCeil == Max(unverifiedCeiling, IF shiftActive THEN shiftCeiling ELSE 0)
         drainedUnv == activeUnv /\ ~backward /\ acceptedDb[r] > unvCeil /\ rawAge >= 0
     IN IF activeUnv /\ ~drainedUnv
        THEN /\ unverifiedActive' = TRUE
             /\ unverifiedMag' = IF backward THEN Max(unverifiedMag, shiftMag) + stepUpper ELSE Max(unverifiedMag, shiftMag)
             /\ unverifiedCeiling' = IF backward THEN Max(unvCeil, boundary) ELSE unvCeil
             /\ lastEvalAge' = -1
             /\ lastUncalibrated' = TRUE
             /\ healthyStreak' = 0
             /\ sampled' = TRUE
             /\ gapPending' = FALSE
             /\ hadAnchorAtSample' = anchorValid
             /\ UNCHANGED <<mono, dbClock, pending, enqueued, bornMono, acceptedDb, anchorValid, anchorMono, anchorDb, anchorMaxAge,
                            shiftActive, shiftMag, shiftCeiling, shiftBornLower, trackedBorn>>
        ELSE LET nextActive == IF backward THEN TRUE ELSE shiftActive
                 nextMag == IF backward THEN (IF shiftActive THEN shiftMag + stepUpper ELSE stepUpper) ELSE shiftMag
                 nextCeil == IF backward THEN (IF shiftActive THEN Max(shiftCeiling, boundary) ELSE boundary) ELSE shiftCeiling
                 nextBorn == IF backward
                             THEN (IF shiftActive /\ shiftBornLower # NoneBorn /\ preBorn # NoneBorn
                                   THEN Min(shiftBornLower, preBorn)
                                   ELSE IF shiftActive /\ shiftBornLower # NoneBorn THEN shiftBornLower ELSE preBorn)
                             ELSE shiftBornLower
                 pastCeil == nextActive /\ acceptedDb[r] > nextCeil
                 storedActive == IF pastCeil THEN FALSE ELSE nextActive
                 storedMag == IF pastCeil THEN 0 ELSE nextMag
                 storedCeil == IF pastCeil THEN 0 ELSE nextCeil
                 storedBorn == IF pastCeil THEN NoneBorn ELSE nextBorn
                 reconstructed == rawAge + nextMag
                 preBound == IF nextBorn # NoneBorn THEN mono - nextBorn ELSE reconstructed
                 bounded == IF nextBorn # NoneBorn THEN Min(reconstructed, Max(Max(0, rawAge), preBound)) ELSE reconstructed
                 eff == IF ~nextActive \/ pastCeil
                        THEN (IF rawAge < 0 THEN -1 ELSE IF knownAge >= 0 THEN Max(rawAge, knownAge) ELSE rawAge)
                        ELSE IF gapPending /\ rawAge < 0 THEN -1
                        ELSE IF reconstructed < 0 THEN -1
                        ELSE IF knownAge >= 0 THEN Max(bounded, knownAge) ELSE bounded
                 uncal == eff < 0
                 newBorn == IF uncal THEN NoneBorn ELSE IF known # NoneBorn THEN known ELSE mono - eff
                 isHealthy == ~uncal /\ eff <= MaxAge
             IN /\ anchorValid' = IF uncal /\ gapPending THEN anchorValid ELSE TRUE
                /\ anchorMono' = IF uncal /\ gapPending THEN anchorMono ELSE mono
                /\ anchorDb' = IF uncal /\ gapPending THEN anchorDb ELSE dbClock
                /\ anchorMaxAge' = IF uncal /\ gapPending THEN anchorMaxAge ELSE eff
                /\ shiftActive' = storedActive
                /\ shiftMag' = storedMag
                /\ shiftCeiling' = storedCeil
                /\ shiftBornLower' = storedBorn
                /\ unverifiedActive' = IF uncal /\ gapPending /\ backward THEN TRUE ELSE FALSE
                /\ unverifiedMag' = IF uncal /\ gapPending /\ backward THEN nextMag ELSE 0
                /\ unverifiedCeiling' = IF uncal /\ gapPending /\ backward THEN nextCeil ELSE 0
                /\ trackedBorn' = IF newBorn = NoneBorn THEN trackedBorn
                                  ELSE [trackedBorn EXCEPT ![r] = IF @ = NoneBorn THEN newBorn ELSE Min(@, newBorn)]
                /\ lastEvalAge' = eff
                /\ lastUncalibrated' = uncal
                /\ healthyStreak' = IF ~isHealthy THEN 0
                                    ELSE IF gapPending THEN 1
                                    ELSE IF healthyStreak < 3 THEN healthyStreak + 1 ELSE 3
                /\ sampled' = TRUE
                /\ gapPending' = FALSE
                /\ hadAnchorAtSample' = anchorValid
                /\ UNCHANGED <<mono, dbClock, pending, enqueued, bornMono, acceptedDb>>

Next ==
  \/ \E r \in Rows : EnqueueRow(r) \/ DeliverRow(r)
  \/ Tick
  \/ \E d \in {1, 3} : BackwardStep(d)
  \/ SampleFaultOrSlow
  \/ SampleEmpty
  \/ SamplePending

Spec == Init /\ [][Next]_vars

OverdueExists == \E r \in pending : mono - bornMono[r] > MaxAge
SoundOverdueAtSample ==
  (sampled /\ hadAnchorAtSample /\ OverdueExists) => (lastUncalibrated \/ lastEvalAge > MaxAge)
NoThreeHealthyWithOverdue ==
  (sampled /\ OverdueExists) => healthyStreak < 3
====
