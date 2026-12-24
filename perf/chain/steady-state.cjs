const { performance } = require('node:perf_hooks');

const TIMELINE_SCHEMA = 'per_second_v1';
const STEADY_STATE_POLICY = Object.freeze({
  id: 'fixed_trim_v1',
  trim_head_seconds: 5,
  trim_tail_seconds: 1,
  min_steady_seconds: 10,
  min_planned_seconds: 16,
  max_net_backlog_ratio: 0.05,
  max_positive_backlog_streak: 3,
});

const round = n => Number(n.toFixed(6));

function emptyBucket(second) {
  return {
    second,
    from_s: second,
    to_s: second + 1,
    duration_s: 0,
    full: false,
    arrivals: 0,
    skipped: 0,
    paid: 0,
    sold_out: 0,
    http_calls: 0,
    failures: 0,
    inflight_end: 0,
    inflight_peak: 0,
  };
}

function createTimeline(plannedSeconds, clock = () => performance.now()) {
  const start = clock();
  let windowOpen = true;
  let cutoffAt = null;
  let activeNow = 0;
  let cutoffActive = 0;
  const windowMap = new Map();
  const tailMap = new Map();
  const partialWindow = emptyBucket(plannedSeconds);
  const inflightMicros = new Float64Array(plannedSeconds);

  function accountOccupancy(bucket, at, delta) {
    if (!windowOpen || bucket === partialWindow) return;
    const elapsed = Math.max(0, at - start);
    const remainingMicros = Math.round(((bucket.second + 1) * 1000 - elapsed) * 1000);
    inflightMicros[bucket.second] += delta * remainingMicros;
  }

  function bucketFor(at) {
    const relMs = Math.max(0, at - start);
    const second = Math.floor(relMs / 1000);
    if (windowOpen) {
      if (second < plannedSeconds) {
        let bucket = windowMap.get(second);
        if (!bucket) {
          bucket = emptyBucket(second);
          windowMap.set(second, bucket);
        }
        return bucket;
      }
      return partialWindow;
    }
    let bucket = tailMap.get(second);
    if (!bucket) {
      bucket = emptyBucket(second);
      tailMap.set(second, bucket);
    }
    return bucket;
  }

  function recordPeak(bucket) {
    if (activeNow > bucket.inflight_peak) bucket.inflight_peak = activeNow;
  }

  function recordArrival(at = clock()) {
    activeNow++;
    const bucket = bucketFor(at);
    bucket.arrivals++;
    accountOccupancy(bucket, at, 1);
    recordPeak(bucket);
  }

  function recordSkipped(at = clock()) {
    const bucket = bucketFor(at);
    bucket.skipped++;
  }

  function recordHttp(at = clock()) {
    const bucket = bucketFor(at);
    bucket.http_calls++;
  }

  function recordOutcome(kind, at = clock()) {
    activeNow = Math.max(0, activeNow - 1);
    const bucket = bucketFor(at);
    accountOccupancy(bucket, at, -1);
    if (kind === 'paid') bucket.paid++;
    else if (kind === 'sold_out') bucket.sold_out++;
    else bucket.failures++;
  }

  function markCutoff(at = clock()) {
    if (!windowOpen) return cutoffAt;
    cutoffAt = Math.max(start, at);
    cutoffActive = activeNow;
    windowOpen = false;
    return cutoffAt;
  }

  function finish(at = clock()) {
    const endAt = Math.max(cutoffAt ?? start, at);
    if (windowOpen) markCutoff(endAt);
    const windowSeconds = round((cutoffAt - start) / 1000);
    const totalSeconds = round(Math.max(windowSeconds, (endAt - start) / 1000));
    const fullWindowSeconds = Math.min(plannedSeconds, Math.floor(windowSeconds + 1e-9));

    let runningInflight = 0;
    const windowBuckets = [];
    const windowInflightMicros = [];
    for (let s = 0; s < fullWindowSeconds; s++) {
      const src = windowMap.get(s) || emptyBucket(s);
      const prevInflight = runningInflight;
      windowInflightMicros.push(prevInflight * 1_000_000 + inflightMicros[s]);
      const done = src.paid + src.sold_out + src.failures;
      runningInflight += src.arrivals - done;
      const peak = Math.max(prevInflight, runningInflight, src.inflight_peak);
      windowBuckets.push({
        ...src,
        second: s,
        from_s: s,
        to_s: s + 1,
        duration_s: 1,
        full: true,
        inflight_end: runningInflight,
        inflight_peak: peak,
      });
    }

    const partial = {
      ...partialWindow,
      second: fullWindowSeconds,
      from_s: fullWindowSeconds,
      to_s: round(Math.max(fullWindowSeconds, windowSeconds)),
      duration_s: round(Math.max(0, windowSeconds - fullWindowSeconds)),
      full: false,
    };
    const partialPrev = runningInflight;
    for (const [second, bucket] of windowMap.entries()) {
      if (second >= fullWindowSeconds) {
        partial.arrivals += bucket.arrivals;
        partial.skipped += bucket.skipped;
        partial.paid += bucket.paid;
        partial.sold_out += bucket.sold_out;
        partial.http_calls += bucket.http_calls;
        partial.failures += bucket.failures;
        partial.inflight_peak = Math.max(partial.inflight_peak, bucket.inflight_peak);
      }
    }
    runningInflight += partial.arrivals - (partial.paid + partial.sold_out + partial.failures);
    partial.inflight_end = runningInflight;
    partial.inflight_peak = Math.max(partialPrev, runningInflight, partial.inflight_peak);

    const hasTailEvents = [...tailMap.values()].some(
      b => b.arrivals + b.skipped + b.paid + b.sold_out + b.http_calls + b.failures > 0
    );
    const firstTailSecond = Math.floor(windowSeconds);
    const lastPlannedTail = totalSeconds > windowSeconds + 1e-9
      ? Math.ceil(totalSeconds - 1e-9) - 1
      : (hasTailEvents ? firstTailSecond : -1);
    const tailBuckets = [];
    for (let s = firstTailSecond; s <= lastPlannedTail; s++) {
      const src = { ...(tailMap.get(s) || emptyBucket(s)) };
      if (s === firstTailSecond) {
        for (const [extraSec, extra] of tailMap.entries()) {
          if (extraSec < firstTailSecond) {
            src.arrivals += extra.arrivals;
            src.skipped += extra.skipped;
            src.paid += extra.paid;
            src.sold_out += extra.sold_out;
            src.http_calls += extra.http_calls;
            src.failures += extra.failures;
            src.inflight_peak = Math.max(src.inflight_peak, extra.inflight_peak);
          }
        }
      }
      if (s === lastPlannedTail) {
        for (const [extraSec, extra] of tailMap.entries()) {
          if (extraSec > lastPlannedTail) {
            src.arrivals += extra.arrivals;
            src.skipped += extra.skipped;
            src.paid += extra.paid;
            src.sold_out += extra.sold_out;
            src.http_calls += extra.http_calls;
            src.failures += extra.failures;
            src.inflight_peak = Math.max(src.inflight_peak, extra.inflight_peak);
          }
        }
      }
      const fromS = Math.max(s, windowSeconds);
      const toS = Math.max(fromS, Math.min(s + 1, totalSeconds));
      const durationS = Math.max(0, toS - fromS);
      const full = fromS === s && durationS >= 1 - 1e-9;
      const prevInflight = runningInflight;
      const done = src.paid + src.sold_out + src.failures;
      runningInflight += src.arrivals - done;
      const peak = Math.max(prevInflight, runningInflight, src.inflight_peak);
      tailBuckets.push({
        ...src,
        second: s,
        from_s: round(fromS),
        to_s: round(toS),
        duration_s: round(full ? 1 : durationS),
        full,
        inflight_end: runningInflight,
        inflight_peak: peak,
      });
    }

    const sum = (list, field) => list.reduce((acc, row) => acc + row[field], 0);
    const windowCalls = sum(windowBuckets, 'http_calls') + partial.http_calls;
    const tailCalls = sum(tailBuckets, 'http_calls');
    const windowPaid = sum(windowBuckets, 'paid') + partial.paid;
    const tailPaid = sum(tailBuckets, 'paid');
    const windowArrivals = sum(windowBuckets, 'arrivals') + partial.arrivals;
    const tailArrivals = sum(tailBuckets, 'arrivals');
    const windowSoldOut = sum(windowBuckets, 'sold_out') + partial.sold_out;
    const tailSoldOut = sum(tailBuckets, 'sold_out');
    const windowFailures = sum(windowBuckets, 'failures') + partial.failures;
    const tailFailures = sum(tailBuckets, 'failures');

    return {
      schema: TIMELINE_SCHEMA,
      planned_seconds: plannedSeconds,
      window_seconds: round(windowSeconds),
      total_seconds: round(totalSeconds),
      full_window_seconds: fullWindowSeconds,
      window_buckets: windowBuckets,
      window_inflight_us: windowInflightMicros,
      partial_window: partial,
      tail_buckets: tailBuckets,
      totals: {
        window_calls: windowCalls,
        tail_calls: tailCalls,
        total_calls: windowCalls + tailCalls,
        window_paid: windowPaid,
        tail_paid: tailPaid,
        total_paid: windowPaid + tailPaid,
        window_arrivals: windowArrivals,
        tail_arrivals: tailArrivals,
        total_arrivals: windowArrivals + tailArrivals,
        window_sold_out: windowSoldOut,
        tail_sold_out: tailSoldOut,
        total_sold_out: windowSoldOut + tailSoldOut,
        window_failures: windowFailures,
        tail_failures: tailFailures,
        total_failures: windowFailures + tailFailures,
        cutoff_inflight: cutoffActive,
        final_inflight: activeNow,
      },
    };
  }

  return { start, recordArrival, recordSkipped, recordHttp, recordOutcome, markCutoff, finish };
}

function evaluateSteadyState(perSecond, report) {
  const reasons = [];
  const plannedSeconds = perSecond.planned_seconds;
  const trimHead = STEADY_STATE_POLICY.trim_head_seconds;
  const trimTail = STEADY_STATE_POLICY.trim_tail_seconds;
  const fromSecond = trimHead;
  const toSecond = plannedSeconds - trimTail;

  if (plannedSeconds < STEADY_STATE_POLICY.min_planned_seconds) reasons.push('stage_too_short');
  if (perSecond.window_seconds + 0.002 < plannedSeconds) reasons.push('window_truncated');
  if (report.launched !== report.planned || report.late > 0 || report.dropped > 0) reasons.push('incomplete_launch');
  if (report.memory_stopped || report.write_budget_stopped || report.swap_stopped) reasons.push('resource_stopped');
  if (report.config?.skustock !== undefined && report.config?.skustock !== null) reasons.push('scarce_stock');
  if (Object.keys(report.failures || {}).length > 0 || report.status !== 'completed' || report.audit_passed !== true) {
    reasons.push('failures_present');
  }
  if (report.template_closed === false) {
    reasons.push('template_unclosed');
  }

  const expectedCount = Math.max(0, toSecond - fromSecond);
  const steadyBuckets = expectedCount > 0
    ? perSecond.window_buckets.filter(b => b.full && b.second >= fromSecond && b.second < toSecond)
    : [];
  const steadySeconds = steadyBuckets.length;
  const contiguous = steadySeconds === expectedCount
    && steadyBuckets.every((b, idx) => b.second === fromSecond + idx);

  if (!contiguous || steadySeconds < STEADY_STATE_POLICY.min_steady_seconds) {
    reasons.push('insufficient_steady_seconds');
  }

  let streak = 0;
  let maxStreak = 0;
  let positiveSeconds = 0;
  let minDelta = null;
  let maxDelta = null;
  let arrivals = 0;
  let paid = 0;
  let soldOut = 0;
  let httpCalls = 0;
  let failures = 0;
  let zeroPaidSeconds = 0;
  const paidPerSecond = [];

  for (const b of steadyBuckets) {
    arrivals += b.arrivals;
    paid += b.paid;
    soldOut += b.sold_out;
    httpCalls += b.http_calls;
    failures += b.failures;
    if (b.paid === 0) zeroPaidSeconds++;
    paidPerSecond.push(b.paid);
    const diff = b.arrivals - (b.paid + b.sold_out + b.failures);
    if (diff > 0) {
      positiveSeconds++;
      streak++;
      if (streak > maxStreak) maxStreak = streak;
    } else {
      streak = 0;
    }
    minDelta = minDelta === null ? diff : Math.min(minDelta, diff);
    maxDelta = maxDelta === null ? diff : Math.max(maxDelta, diff);
  }

  const startInflight = steadySeconds > 0
    ? (fromSecond > 0 ? (perSecond.window_buckets.find(b => b.second === fromSecond - 1)?.inflight_end ?? 0) : 0)
    : null;
  const endInflight = steadySeconds > 0 ? steadyBuckets[steadySeconds - 1].inflight_end : null;
  const netBacklog = steadySeconds > 0 ? arrivals - (paid + soldOut + failures) : null;

  if (steadySeconds > 0) {
    if (failures > 0) reasons.push('steady_failures');
    if (paid === 0) reasons.push('zero_steady_completions');
    const backlogThreshold = Math.max(1, Math.floor(arrivals * STEADY_STATE_POLICY.max_net_backlog_ratio));
    if (netBacklog > 0 && (maxStreak >= STEADY_STATE_POLICY.max_positive_backlog_streak || netBacklog > backlogThreshold)) {
      reasons.push('persistent_net_backlog');
    }
  }

  const uniqueReasons = [...new Set(reasons)];
  const eligible = uniqueReasons.length === 0;
  const occupancy = perSecond.window_inflight_us;
  const totals = perSecond.totals;
  const allPaid = eligible && report.paid === report.planned && totals.total_paid === report.paid
    && totals.total_arrivals === report.paid && totals.final_inflight === 0
    && totals.total_failures === 0 && totals.total_sold_out === 0;
  const measured = Array.isArray(occupancy) && occupancy.length === perSecond.window_buckets.length;
  const buyerMicros = measured ? steadyBuckets.reduce((sum, b) => sum + occupancy[b.second], 0) : 0;
  return {
    ...(measured ? { effective_inflight: allPaid ? Math.round(buyerMicros / steadySeconds) / 1_000_000 : null } : {}),
    policy: { ...STEADY_STATE_POLICY },
    eligible,
    claim_stable_capacity: false,
    claim_basis: eligible ? 'observation_candidate_only' : 'ineligible',
    reasons: uniqueReasons,
    from_second: steadySeconds > 0 ? fromSecond : null,
    to_second: steadySeconds > 0 ? steadyBuckets[steadySeconds - 1].second + 1 : null,
    steady_seconds: steadySeconds,
    arrivals,
    paid,
    sold_out: soldOut,
    http_calls: httpCalls,
    failures,
    zero_paid_seconds: zeroPaidSeconds,
    start_inflight: startInflight,
    end_inflight: endInflight,
    net_backlog: netBacklog,
    max_positive_backlog_streak: maxStreak,
    arrival_tps: steadySeconds > 0 ? round(arrivals / steadySeconds) : null,
    paid_tps: steadySeconds > 0 ? round(paid / steadySeconds) : null,
    http_qps: steadySeconds > 0 ? round(httpCalls / steadySeconds) : null,
    min_paid_tps: paidPerSecond.length ? Math.min(...paidPerSecond) : null,
    max_paid_tps: paidPerSecond.length ? Math.max(...paidPerSecond) : null,
    paid_per_second: paidPerSecond,
    arrival_completion_delta: {
      total: netBacklog,
      positive_seconds: positiveSeconds,
      max_positive_streak: maxStreak,
      min_delta: minDelta,
      max_delta: maxDelta,
    },
  };
}

module.exports = { TIMELINE_SCHEMA, STEADY_STATE_POLICY, createTimeline, evaluateSteadyState };
