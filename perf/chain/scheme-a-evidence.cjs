const { validEvidence } = require('./persistence.cjs');
const profiles = [
  { name: 'warmup', qps: 100, count: 1200, stock: 6200 },
  { name: '290', qps: 290, count: 8700, stock: 13700 },
  { name: '500', qps: 500, count: 15000, stock: 20000 },
  { name: '1000', qps: 1000, count: 30000, stock: 35000 },
  { name: '1500', qps: 1500, count: 45000, stock: 50000 },
  { name: 'stampede', qps: 1100, count: 5000, stock: 500 }
];
const millionWarmupProfiles = [
  { name: 'warmup-100', qps: 100, count: 1200, stock: 1700 },
  { name: 'warmup-500', qps: 500, count: 7500, stock: 8000 },
  { name: 'warmup-1000', qps: 1000, count: 20000, stock: 20500 }
];
const scope = 'scheme-a-single-mysql-h';
const millionScope = 'scheme-a-single-mysql-h-million-buyers';
const replayCount = 50;
const maxLatencyMs = 100;
const maxIssueOverrun = 0.05;
const isCount = value => Number.isSafeInteger(value) && value >= 0;
const isId = value => typeof value === 'string' && /^[1-9]\d{0,19}$/.test(value);
const finite = value => Number.isFinite(value) && value >= 0;
const record = input => input !== null && typeof input === 'object' && !Array.isArray(input);
const sum = values => values.reduce((total, value) => total + value, 0);

function millionProfile(qps) {
  if (!Number.isSafeInteger(qps) || qps < 1250 || qps > 1500) throw new Error('Million-buyer rate must be an integer from 1250 through 1500');
  return { name: 'million', qps, count: 1000000, stock: 10000 };
}

function quantilesPresent(values) {
  return ['50', '95', '99'].every(key => finite(values?.[key])) &&
    values['50'] <= values['95'] && values['95'] <= values['99'];
}

function histogramMatches(observed, expected) {
  return record(observed) && Object.entries(observed).every(([key, value]) =>
    /^[1-9]\d*$|^0$/.test(key) && isCount(value) && value === (expected[key] ?? 0)) &&
    Object.entries(expected).every(([key, value]) => observed[key] === value);
}

function checkReconciliation(reconciliation, expected, stock, detailed) {
  const issues = [];
  const values = reconciliation ?? {};
  for (const key of ['orderCount', 'soldCount', 'exactReceipts', 'distinctBuyers', ...(detailed ? ['distinctOrders', 'materializedRows'] : [])]) {
    if (values[key] !== expected) issues.push(`${key} expected ${expected}`);
  }
  for (const key of ['due', 'orderLag', 'soldLag', 'dlq', ...(detailed ? ['invalidOrders'] : [])]) {
    if (values[key] !== 0) issues.push(`${key} expected zero`);
  }
  if (!finite(values.lagDrainObservedMs)) issues.push('missing observation of gateway lag drain');
  if (!Array.isArray(values.buckets) || values.buckets.length !== 16 || !values.buckets.every(isCount) ||
      values.redisStock !== stock - expected || sum(values.buckets) !== values.redisStock) {
    issues.push('stock bucket evidence does not conserve inventory');
  } else if (detailed && (!Array.isArray(values.ordersByBucket) || values.ordersByBucket.length !== 16 ||
      !values.ordersByBucket.every(isCount) || sum(values.ordersByBucket) !== expected ||
      values.buckets.some((quantity, index) => quantity + values.ordersByBucket[index] !==
        Math.floor(stock / 16) + Number(index < stock % 16)))) {
    issues.push('stock and orders do not reconcile by bucket');
  }
  return issues;
}

function measureStage(stage, profile, detailed) {
  const issues = [];
  const preheating = millionWarmupProfiles.includes(profile);
  const expectedAccepted = Math.min(profile.count, profile.stock);
  const expectedSoldOut = profile.count - expectedAccepted;
  if (!isId(stage.id) || stage.count !== profile.count || stage.stock !== profile.stock || stage.qps !== profile.qps ||
      stage.duration !== profile.count / profile.qps) issues.push('stage differs from the experiment plan');
  if (stage.issued !== profile.count || stage.stoppedForRam !== false) issues.push('planned traffic was not completed');
  if (detailed && (stage.sent !== profile.count || stage.completed !== profile.count)) issues.push('HTTP write and completion counts do not match the plan');
  if (stage.accepted !== expectedAccepted) issues.push(`accepted expected ${expectedAccepted}`);
  if (!histogramMatches(stage.httpCount, { 200: profile.count })) issues.push('HTTP responses do not account for all buyers');
  const expectedBusiness = { 0: expectedAccepted };
  if (expectedSoldOut) expectedBusiness['2004'] = expectedSoldOut;
  if (!histogramMatches(stage.business, expectedBusiness)) issues.push('business responses do not match accepted and sold-out counts');
  if (!record(stage.transport) || Object.values(stage.transport).some(value => value !== 0)) issues.push('transport evidence missing or failed');
  if (!quantilesPresent(stage.latency) || !quantilesPresent(stage.acceptedLatency) ||
      (expectedSoldOut && !quantilesPresent(stage.soldOutLatency)) || !Number.isFinite(stage.clientSeconds) ||
      stage.clientSeconds <= 0 || !finite(stage.issueSeconds) || stage.issueSeconds > stage.clientSeconds) {
    issues.push('missing or invalid client timings');
  }
  const plannedSeconds = (profile.count - 1) / profile.qps;
  if (!Number.isFinite(stage.issueSeconds) || Math.abs(stage.issueSeconds - plannedSeconds) > plannedSeconds * maxIssueOverrun ||
      !finite(stage.schedulerDelay?.['99']) || (!preheating && stage.schedulerDelay['99'] > maxLatencyMs)) {
    issues.push('arrival schedule missed its window or dispatch P99');
  }
  const latencyGroups = [stage.latency, stage.acceptedLatency, ...(expectedSoldOut ? [stage.soldOutLatency] : [])];
  if (!preheating && latencyGroups.some(group => !finite(group?.['99']) || group['99'] >= maxLatencyMs)) issues.push('HTTP latency P99 reached its ceiling');
  if (!Array.isArray(stage.limit) || stage.limit.length !== 2 || !stage.limit.every(finite) || stage.limit[0] > stage.limit[1] ||
      !isCount(stage.limitSamples) || stage.limitSamples < 1 || !finite(stage.lagPeak)) issues.push('missing gateway observations');
  if (!finite(stage.freeStart) || !finite(stage.freeMin) || stage.freeStart < 3.75 || stage.freeMin < 3.75) issues.push('memory reserve evidence missing or breached');
  const reconciliationIssues = checkReconciliation(stage.reconciliation, expectedAccepted, profile.stock, detailed);
  issues.push(...reconciliationIssues);
  if (stage.reconciliation?.pass !== true) issues.push('reconciliation pass was not recorded');
  if (expectedSoldOut) {
    if (stage.replay?.attempted !== replayCount || stage.replay?.exact !== replayCount || !quantilesPresent(stage.replay?.latency)) {
      issues.push(`expected ${replayCount} exact receipt replays`);
    }
    issues.push(...checkReconciliation(stage.afterReplay, expectedAccepted, profile.stock, detailed).map(issue => `after replay: ${issue}`));
    if (stage.afterReplay?.pass !== true) issues.push('after replay: reconciliation pass was not recorded');
    if (Array.isArray(stage.reconciliation?.buckets) && Array.isArray(stage.afterReplay?.buckets) &&
        stage.reconciliation.buckets.some((quantity, index) => quantity !== stage.afterReplay.buckets[index])) issues.push('replay changed stock buckets');
  }
  if (profile.name === 'million') {
    if (stage.stoppedForLogs !== false || stage.stoppedForDisk !== false || stage.stoppedForSchedule !== false) issues.push('million-buyer stop checks did not clear');
    if (stage.sent !== profile.count || stage.completed !== profile.count || !isCount(stage.firstBuyer) || stage.firstBuyer === 0 ||
        stage.lastBuyer - stage.firstBuyer + 1 !== profile.count || !isCount(stage.lastBuyer) ||
        !finite(stage.sentSeconds) || Math.abs(stage.sentSeconds - plannedSeconds) > plannedSeconds * maxIssueOverrun ||
        !isCount(stage.firstSecondSent) || stage.firstSecondSent === 0 || stage.firstSecondSent > profile.qps + 1 ||
        !isCount(stage.firstTenSecondsSent) || stage.firstTenSecondsSent <= stage.firstSecondSent ||
        stage.firstTenSecondsSent > profile.qps * 10 + 1) {
      issues.push('million-buyer dispatch was incomplete or lacked sent-window evidence');
    }
    if (stage.reconciliation?.originalKeysMatched !== expectedAccepted || stage.afterReplay?.originalKeysMatched !== expectedAccepted) {
      issues.push(`expected ${expectedAccepted} matching original idempotency keys before and after replay`);
    }
  }
  return { stage, issues, verifiedReceipts: reconciliationIssues.length ? null : stage.reconciliation.exactReceipts,
    acceptedTps: stage.accepted / stage.clientSeconds };
}

function checkIngress(stage) {
  const issues = [];
  const observed = stage.ingress;
  const bounds = [0, 1000, 10000, 30000, 60000, null];
  const validCounts = counters => record(counters) && Object.values(counters).every(isCount);
  if (!validCounts(observed?.totals) || !record(observed?.first) || !Array.isArray(observed?.windows) ||
      observed.windows.length !== bounds.length - 1 || observed.windows.some((window, i) =>
        window?.fromMs !== bounds[i] || window.toMs !== bounds[i + 1] || !isCount(window.sent) || !validCounts(window.resultsByDispatch))) {
    return ['ingress classification evidence is incomplete'];
  }
  if (sum(observed.windows.map(window => window.sent)) !== stage.sent || observed.windows[0].sent !== stage.firstSecondSent ||
      observed.windows[0].sent + observed.windows[1].sent !== stage.firstTenSecondsSent ||
      sum(Object.values(observed.totals)) !== stage.completed || sum(observed.windows.flatMap(window =>
        Object.values(window.resultsByDispatch))) !== stage.completed ||
      Object.entries(observed.totals).some(([kind, count]) => {
        if (sum(observed.windows.map(window => window.resultsByDispatch[kind] ?? 0)) !== count) return true;
        const first = observed.first[kind];
        return kind !== 'accepted' && count > 0 && (!finite(first?.dispatchedMs) || !finite(first?.completedMs) || first.completedMs < first.dispatchedMs);
      })) issues.push('ingress windows, classifications and totals disagree');
  if (observed.totals.accepted !== stage.accepted || (observed.totals.sold_out ?? 0) !== (stage.business?.['2004'] ?? 0)) {
    issues.push('ingress classifications disagree with accepted or sold-out totals');
  }
  if (!finite(stage.firstGatewaySample?.limit) || !finite(stage.firstGatewaySample?.lag)) issues.push('first gateway sample is missing');
  for (const reason of ['concurrency', 'backlog']) {
    const counters = stage.gatewayRejections;
    const delta = counters?.delta?.[reason];
    if (!isCount(delta) || !isCount(counters?.before?.[reason]) || !isCount(counters?.after?.[reason]) ||
        delta !== counters.after[reason] - counters.before[reason] || delta !== (observed.totals[`gateway_${reason}_rejected`] ?? 0)) {
      issues.push(`gateway ${reason} rejection counter does not confirm the HTTP samples`);
    }
  }
  return issues;
}

function audit(evidence, exitCode, { historical = false } = {}) {
  const issues = [];
  const results = [];
  const warmup = [];
  if (!record(evidence) || !Array.isArray(evidence.stages)) {
    return { results, issues: ['missing benchmark stage evidence'] };
  }
  if (historical && (Object.hasOwn(evidence, 'schemaVersion') || Object.hasOwn(evidence, 'scope') || Object.hasOwn(evidence, 'exitCode'))) {
    issues.push('historical mode accepts only archived unversioned Phase 4 evidence');
  }
  const million = !historical && evidence.scope === millionScope;
  const ingressDiagnostics = evidence.ingressDiagnosticsVersion === 1;
  let plan = profiles;
  if (million) {
    try { plan = [millionProfile(evidence.millionRate)]; }
    catch (error) { return { results, issues: [error.message], million }; }
    if (evidence.winnerJournal?.rows !== plan[0].stock || !/^[a-f0-9]{64}$/.test(evidence.winnerJournal?.sha256 ?? '')) {
      issues.push('winner journal is missing or incomplete');
    }
    if (ingressDiagnostics && !['cold', 'warm'].includes(evidence.preparation)) issues.push('million-buyer preparation mode is missing');
    if (evidence.preparation === 'warm') {
      if (!Array.isArray(evidence.warmupPlan) || evidence.warmupPlan.length !== millionWarmupProfiles.length ||
          millionWarmupProfiles.some((profile, index) => Object.entries(profile).some(([key, value]) => evidence.warmupPlan[index]?.[key] !== value))) {
        issues.push('warmup plan does not match the fixed workload');
      }
      if (!ingressDiagnostics || !Array.isArray(evidence.warmup) ||
          evidence.warmup.map(stage => stage?.name).join(',') !== millionWarmupProfiles.map(profile => profile.name).join(',')) {
        issues.push('independent warmup evidence is incomplete');
      } else {
        for (const [index, profile] of millionWarmupProfiles.entries()) {
          const observed = measureStage(evidence.warmup[index], profile, true);
          observed.issues.push(...checkIngress(observed.stage));
          issues.push(...observed.issues.map(issue => `${profile.name}: ${issue}`));
          warmup.push(observed);
        }
      }
    } else if (Object.hasOwn(evidence, 'warmup') || Object.hasOwn(evidence, 'warmupPlan')) issues.push('cold mode must not include warmup traffic');
  }
  if (!historical && (![1, 2].includes(evidence.schemaVersion) || (evidence.scope !== scope && !million))) issues.push('unknown benchmark evidence schema or scope');
  if (evidence.schemaVersion === 2 && !validEvidence(evidence.storage)) issues.push('durable storage configuration or volume budget evidence is missing or invalid');
  if (!historical && evidence.exitCode !== exitCode) issues.push('driver and recorded runner exit codes disagree');
  if (!historical && (!finite(evidence.minimumRamGiB) || evidence.minimumRamGiB < 3.75)) issues.push('missing benchmark memory reserve');
  if (exitCode !== 0) issues.push(`runner did not exit successfully (${exitCode ?? 'missing'})`);
  if (Object.hasOwn(evidence, 'error')) issues.push('driver recorded an error');
  if (!Number.isFinite(Date.parse(evidence.startedAt)) || !Number.isFinite(Date.parse(evidence.finishedAt)) ||
      Date.parse(evidence.startedAt) >= Date.parse(evidence.finishedAt)) issues.push('missing or invalid run timestamps');
  const expected = plan.map(profile => profile.name);
  if (evidence.stages.map(stage => stage?.name).join(',') !== expected.join(',')) issues.push(`expected stage sequence ${expected.join(', ')}`);
  const usedActivities = new Set(warmup.map(({ stage }) => stage.id));
  if (usedActivities.size !== warmup.length) issues.push('warmup requires separate activity identities');
  for (const profile of plan) {
    const matches = evidence.stages.filter(stage => stage?.name === profile.name);
    if (matches.length !== 1) {
      issues.push(`${profile.name}: expected one stage, observed ${matches.length}`);
      continue;
    }
    const result = measureStage(matches[0], profile, !historical);
    if (million && ingressDiagnostics) result.issues.push(...checkIngress(result.stage));
    if (!historical && Math.min(result.stage.freeStart, result.stage.freeMin) < evidence.minimumRamGiB) {
      result.issues.push('configured memory reserve breached');
    }
    if (usedActivities.has(result.stage.id)) result.issues.push('reused activity identity');
    usedActivities.add(result.stage.id);
    issues.push(...result.issues.map(issue => `${profile.name}: ${issue}`));
    results.push(result);
  }
  return { results, issues, historical, million, warmup };
}

module.exports = { profiles, millionWarmupProfiles, scope, millionScope, millionProfile, replayCount, maxLatencyMs, maxIssueOverrun, isCount, isId,
  checkReconciliation, checkIngress, measureStage, audit };
