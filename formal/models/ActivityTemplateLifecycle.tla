---- MODULE ActivityTemplateLifecycle ----
\* Models CouponTemplateServiceImpl + CouponTemplateActivationJob
\* and SeckillActivityServiceImpl + SeckillActivityActivationJob

VARIABLES damaged, userQuota, issued, increaseRecorded, increaseApplied, authority,
  now,            \* "before" | "during" | "after"
  dbStatus,       \* 0 (DRAFT) | 1 (ACTIVE) | 2 (ENDED)
  redisStatus,    \* "none" | "0" (PREHEATED) | "1" (ACTIVE) | "2" (ENDED)
  jobTickedAfter  \* BOOLEAN: ActivationJob executed at least once while now = "after"

base == <<now, dbStatus, redisStatus, jobTickedAfter, damaged, userQuota, issued>>
vars == <<base, increaseRecorded, increaseApplied, authority>>

Init ==
  /\ increaseRecorded = FALSE /\ increaseApplied = FALSE
  /\ authority \in {"legacy", "redisWallet"}
  /\ damaged = FALSE
  /\ userQuota = FALSE /\ issued = FALSE
  /\ now = "before"
  /\ dbStatus = 0
  /\ redisStatus = "none"
  /\ jobTickedAfter = FALSE

AdvanceToDuring ==
  /\ now = "before"
  /\ now' = "during"
  /\ UNCHANGED <<dbStatus, redisStatus, jobTickedAfter>>

AdvanceToAfter ==
  /\ now = "during"
  /\ now' = "after"
  /\ UNCHANGED <<dbStatus, redisStatus, jobTickedAfter>>

\* Admin calls publish() (only allowed when now # "after")
Publish ==
  /\ now # "after"
  /\ dbStatus # 2
  /\ ~damaged
  /\ IF now = "before"
     THEN /\ dbStatus' = 0
          /\ redisStatus' = "0"
     ELSE /\ dbStatus' = 1
          /\ redisStatus' = "1"
  /\ UNCHANGED <<now, jobTickedAfter>>

Terminate ==
  /\ dbStatus \in {0, 1}
  /\ dbStatus' = 2
  /\ redisStatus' = "2"
  /\ UNCHANGED <<now, jobTickedAfter>>

\* ActivationJob.activatePreheated(): WHERE status=0 AND start<=now AND end>now, Redis=="0"
JobActivatePreheated ==
  /\ now = "during"
  /\ dbStatus \in {0, 1}
  /\ ~damaged
  /\ redisStatus = "0"
  /\ dbStatus' = 1
  /\ redisStatus' = "1"
  /\ UNCHANGED <<now, jobTickedAfter>>

\* ActivationJob.endExpired(): WHERE status IN (0, 1) AND end<=now;
\* for status=0, only end when Redis=="0" (preheated), keeping unpublished drafts (Redis=="none") at 0
JobEndExpired ==
  /\ now = "after"
  /\ (dbStatus = 1 \/ (dbStatus = 0 /\ (authority = "redisWallet" \/ redisStatus \in {"0", "review"})))
  /\ dbStatus' = 2
  /\ redisStatus' = "2"
  /\ jobTickedAfter' = TRUE
  /\ UNCHANGED now

\* ActivationJob runs when now = "after", but neither active nor preheated matches (e.g., unpublished draft or already ended)
JobTickIdleAfter ==
  /\ now = "after"
  /\ ~(dbStatus = 1 \/ (dbStatus = 0 /\ (authority = "redisWallet" \/ redisStatus \in {"0", "review"})))
  /\ ~jobTickedAfter
  /\ jobTickedAfter' = TRUE
  /\ UNCHANGED <<now, dbStatus, redisStatus>>

Done ==
  /\ now = "after"
  /\ jobTickedAfter
  /\ UNCHANGED vars

PrepareBeforeCommit ==
  /\ authority = "legacy"
  /\ now # "after" /\ dbStatus = 0 /\ redisStatus = "none"
  /\ redisStatus' = "0"
  /\ UNCHANGED <<now, dbStatus, jobTickedAfter>>

CommitBeforeOpening ==
  /\ now = "during" /\ dbStatus = 0 /\ redisStatus = "0"
  /\ dbStatus' = 1
  /\ UNCHANGED <<now, redisStatus, jobTickedAfter>>

DetectIncompleteActiveStock ==
  /\ authority = "legacy"
  /\ now # "after" /\ dbStatus \in {0, 1} /\ redisStatus \in {"0", "1"} /\ ~damaged
  /\ redisStatus' = "review" /\ damaged' = TRUE
  /\ UNCHANGED <<now, dbStatus, jobTickedAfter>>

LifecycleStep ==
  \/ PrepareBeforeCommit
  \/ CommitBeforeOpening
  \/ AdvanceToDuring
  \/ AdvanceToAfter
  \/ Publish
  \/ Terminate
  \/ JobActivatePreheated
  \/ JobEndExpired
  \/ JobTickIdleAfter
  \/ Done

FirstCoupon ==
  /\ dbStatus = 1 /\ redisStatus = "1" /\ now = "during" /\ ~userQuota
  /\ userQuota' = TRUE /\ issued' = TRUE
  /\ UNCHANGED <<now, dbStatus, redisStatus, jobTickedAfter, damaged>>

RestoreAfterReconciliation ==
  /\ damaged /\ now # "after" /\ redisStatus = "review" /\ dbStatus \in {0, 1}
  /\ userQuota = issued
  /\ damaged' = FALSE /\ redisStatus' = "0"
  /\ UNCHANGED <<now, dbStatus, jobTickedAfter>>

RegisterIncrease ==
  /\ authority = "legacy"
  /\ ~increaseRecorded /\ dbStatus # 2 /\ now # "after"
  /\ increaseRecorded' = TRUE /\ UNCHANGED <<base, increaseApplied>>

ConfirmIncrease ==
  /\ increaseRecorded /\ ~increaseApplied
  /\ (~damaged \/ dbStatus = 2 \/ now = "after")
  /\ increaseApplied' = TRUE /\ UNCHANGED <<base, increaseRecorded>>

Lifecycle == (((LifecycleStep /\ UNCHANGED damaged) \/ DetectIncompleteActiveStock \/ RestoreAfterReconciliation)
              /\ UNCHANGED <<userQuota, issued>>) \/ FirstCoupon
Next == /\ ((Lifecycle /\ UNCHANGED <<increaseRecorded, increaseApplied>>) \/ RegisterIncrease \/ ConfirmIncrease)
        /\ UNCHANGED authority

ProjectionRequiresIncrease == increaseApplied => increaseRecorded
IncreasePreservesPublication == [][(RegisterIncrease \/ ConfirmIncrease) => UNCHANGED base]_vars

DamagedStockStaysClosed == damaged => redisStatus \in {"review", "2"}
PublicationPreservesQuota == issued = userQuota
RedisPublicationExcludesLegacyStock == authority = "redisWallet" => ~(damaged \/ increaseRecorded \/ increaseApplied)

\* ===== Invariants =====

\* If an activity was published (redisStatus /= "none") and endTime passed and the job ran,
\* it must be ENDED (2), never stuck in DRAFT/PREHEATED (0)!
PublishedMustEndAfterEndTime ==
  (now = "after" /\ jobTickedAfter /\ redisStatus # "none") => (dbStatus = 2 /\ redisStatus = "2")

TerminatedStaysEnded ==
  (dbStatus = 2) => (redisStatus = "2")

====
