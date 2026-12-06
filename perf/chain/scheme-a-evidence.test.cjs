const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { createHash } = require('node:crypto');
const { mkdtempSync, rmSync, writeFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { profiles, scope, millionScope, millionProfile, millionWarmupProfiles, replayCount, checkIngress, audit } = require('./scheme-a-evidence.cjs');
const { consumerLag, dlqOffsets, stockBuckets, sqlCounts, orderRows } = require('./scheme-a-probes.cjs');
const { observeIngress, rejectionDelta } = require('./scheme-a-ingress.cjs');
const { render } = require('./scheme-a-report.cjs');

function successfulRun() {
  const times = { 50: 2, 95: 3, 99: 4 };
  return { schemaVersion: 1, scope, minimumRamGiB: 5.25, exitCode: 0, startedAt: '2026-12-04T17:54:35Z',
    finishedAt: '2026-12-04T17:57:27Z', stages: profiles.map((profile, i) => {
      const { count, stock, qps, name } = profile;
      const accepted = Math.min(count, stock);
      const soldOut = count - accepted;
      const issueSeconds = (count - 1) / qps;
      const reconciliation = {
        orderCount: accepted, materializedRows: accepted, soldCount: accepted, exactReceipts: accepted,
        distinctBuyers: accepted, distinctOrders: accepted, invalidOrders: 0, redisStock: stock - accepted,
        buckets: Array.from({ length: 16 }, (_, n) => Math.floor((stock - accepted) / 16) + Number(n < (stock - accepted) % 16)),
        ordersByBucket: [], due: 0, orderLag: 0, soldLag: 0, dlq: 0, lagDrainObservedMs: 20, pass: true
      };
      reconciliation.ordersByBucket = reconciliation.buckets.map((value, n) => Math.floor(stock / 16) + Number(n < stock % 16) - value);
      return { ...profile, id: String(i + 1), duration: count / qps, freeStart: 6, freeMin: 5.5, issued: count, sent: count, completed: count, accepted,
        httpCount: { 200: count }, business: soldOut ? { 0: accepted, 2004: soldOut } : { 0: accepted }, transport: {},
        stoppedForRam: false, issueSeconds, clientSeconds: issueSeconds + 0.04, latency: { ...times }, acceptedLatency: { ...times },
        soldOutLatency: soldOut ? { ...times } : null, schedulerDelay: { ...times }, limit: [64, 256], limitSamples: 10, lagPeak: 2,
        reconciliation, ...(name === 'stampede' ? { replay: { attempted: replayCount, exact: replayCount, latency: { ...times } },
          afterReplay: structuredClone(reconciliation) } : {}) };
    }) };
}

test('reconciled H run reports the exact SQL and replay quantities and derives TPS from elapsed time', () => {
  const run = successfulRun();
  run.stages[4].acceptedTps = 9000000;
  const report = render(run, 0);
  assert.equal(report.passed, true);
  assert.match(report.markdown, /100,400 receipts exactly matched/);
  assert.match(report.markdown, /4,500 buyers received the sold-out response/);
  assert.match(report.markdown, /50 of 50 sampled winners replayed/);
  assert.match(report.markdown, /Production million-scale acceptance is unverified/);
  assert.doesNotMatch(report.markdown, /9000000/);
});

test('a smaller perfectly reconciled cohort still fails an underfilled stage', () => {
  const run = successfulRun();
  const stage = run.stages[1];
  stage.issued--;
  stage.sent--;
  stage.completed--;
  stage.accepted--;
  stage.httpCount[200]--;
  stage.business[0]--;
  const recon = stage.reconciliation;
  for (const key of ['orderCount', 'materializedRows', 'soldCount', 'exactReceipts', 'distinctBuyers', 'distinctOrders']) recon[key]--;
  recon.redisStock++;
  recon.buckets[0]++;
  recon.ordersByBucket[0]--;
  const report = render(run, 0);
  assert.equal(report.passed, false);
  assert.match(report.markdown, /planned traffic was not completed/);
  assert.match(report.markdown, /8,700 \/ 8,699 \| 8,699 \| 8,699/);
  assert.doesNotMatch(report.markdown, /100,400 receipts exactly matched/);
});

test('persistent evidence requires both disk-backed configurations and respects each volume budget', () => {
  const run = successfulRun();
  run.schemaVersion = 2;
  run.storage = {
    effective: {
      mysql: { binlog: '1', syncBinlog: '1', flushAtCommit: '1', doublewrite: 'ON', maxBinlogBytes: '16777216', expireSeconds: '86400' },
      redis: { save: '300 100', appendonly: 'yes', appendfsync: 'everysec', 'auto-aof-rewrite-min-size': '16777216', 'auto-aof-rewrite-percentage': '100' },
      volumes: { mysql: 'a'.repeat(64), redis: 'b'.repeat(64) }
    },
    limitsKiB: { mysql: 1572864, redis: 524288 }, samples: 4, peakMysqlKiB: 204800, peakRedisKiB: 1024, minimumDiskGiB: 36
  };
  assert.equal(render(run, 0).passed, true);
  for (const degrade of [
    s => { s.effective.mysql.binlog = '0'; }, s => { s.effective.redis.save = ''; },
    s => { s.effective.redis.appendonly = 'no'; }, s => { s.effective.volumes.redis = s.effective.volumes.mysql; },
    s => { s.peakRedisKiB = s.limitsKiB.redis; }, s => { s.peakMysqlKiB = s.limitsKiB.mysql; },
    s => { s.minimumDiskGiB = 4.99; }, s => { s.samples = 1; }
  ]) {
    const unsafe = structuredClone(run);
    degrade(unsafe.storage);
    assert.equal(render(unsafe, 0).passed, false);
  }
});

const failures = [
  ['persistent run missing storage probes', run => { run.schemaVersion = 2; }, /volume budget evidence/],
  ['required stage absent', run => run.stages.splice(4, 1), /1500: expected one stage/],
  ['early driver exit', run => { delete run.finishedAt; }, /run timestamps/],
  ['wrong activity or order identity', run => { run.stages[1].reconciliation.exactReceipts--; }, /exactReceipts expected 8700/],
  ['missing due probe', run => { delete run.stages[0].reconciliation.due; }, /due expected zero/],
  ['empty Redis bucket in otherwise complete snapshot', run => { run.stages[5].reconciliation.buckets[2] = null; }, /stock bucket evidence/],
  ['stock assigned to a wrong bucket with same totals', run => {
    run.stages[5].reconciliation.ordersByBucket[0]--;
    run.stages[5].reconciliation.ordersByBucket[1]++;
  }, /stock and orders do not reconcile by bucket/],
  ['ambiguous stampede responses', run => {
    run.stages[5].business[2004]--;
    run.stages[5].business[503] = 1;
  }, /business responses/],
  ['incomplete replay', run => { run.stages[5].replay.exact = 49; }, /expected 50 exact receipt replays/],
  ['post-replay evidence absent', run => { delete run.stages[5].afterReplay; }, /after replay: orderCount/],
  ['replay created an additional order', run => { run.stages[5].afterReplay.orderCount++; }, /after replay: orderCount/],
  ['slower stage sends every request', run => {
    run.stages[4].issueSeconds = 60;
    run.stages[4].clientSeconds = 61;
  }, /arrival schedule/],
  ['client queues requests inside the arrival window', run => { run.stages[4].schedulerDelay[99] = 102; }, /arrival schedule/],
  ['overall latency hides tail among successful stampede purchases', run => { run.stages[5].acceptedLatency[99] = 100; }, /HTTP latency P99/],
  ['inconsistent recorded driver exit', run => { run.exitCode = 1; }, /exit codes disagree/],
  ['missing modern schema identifiers', run => { delete run.schemaVersion; delete run.scope; }, /unknown benchmark evidence schema/]
];
for (const [name, mutate, finding] of failures) {
  test(name, () => {
    const run = successfulRun();
    mutate(run);
    const report = render(run, 0);
    assert.equal(report.passed, false);
    assert.match(report.markdown, finding);
    assert.doesNotMatch(report.markdown, /\*\*PASS\*\*/);
  });
}

test('archive import is explicit and does not issue a current run pass', () => {
  const run = successfulRun();
  assert.match(render(run, 0, { historical: true }).markdown, /accepts only archived unversioned/);
  delete run.schemaVersion;
  delete run.scope;
  delete run.exitCode;
  for (const stage of run.stages) {
    for (const snapshot of [stage.reconciliation, stage.afterReplay].filter(Boolean)) {
      delete snapshot.ordersByBucket;
      delete snapshot.distinctOrders;
    }
  }
  assert.notEqual(audit(run, 0).issues.length, 0);
  assert.match(render(run, 0, { historical: true }).markdown, /ARCHIVE CONSISTENT/);
});

test('offline CLI returns nonzero for failed audit, bad files and nonzero runner exit', t => {
  const directory = mkdtempSync(join(tmpdir(), 'scheme-a-evidence-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const benchmark = join(directory, 'benchmark.json');
  const runnerExit = join(directory, 'runner.exit');
  const run = successfulRun();
  const execute = () => spawnSync(process.execPath, [join(__dirname, 'scheme-a-report.cjs'), benchmark, runnerExit], { encoding: 'utf8' });
  writeFileSync(benchmark, JSON.stringify(run));
  writeFileSync(runnerExit, '0\n');
  assert.equal(execute().status, 0);
  writeFileSync(runnerExit, '1\n');
  let result = execute();
  assert.equal(result.status, 1);
  assert.match(result.stdout, /runner did not exit successfully \(1\)/);
  writeFileSync(runnerExit, '0\n');
  run.stages.pop();
  writeFileSync(benchmark, JSON.stringify(run));
  assert.equal(execute().status, 1);
  rmSync(runnerExit);
  writeFileSync(benchmark, '{"stages"');
  result = execute();
  assert.equal(result.status, 1);
  assert.match(result.stdout, /Benchmark JSON is missing or invalid/);
  assert.match(result.stdout, /Runner exit file is missing or invalid/);
});

function millionRun() {
  const run = successfulRun();
  const profile = millionProfile(1250);
  const stage = run.stages.at(-1);
  Object.assign(stage, profile, { duration: 800, issued: 1000000, sent: 1000000, completed: 1000000,
    stoppedForLogs: false, stoppedForDisk: false, stoppedForSchedule: false,
    firstSecondSent: 1227, firstTenSecondsSent: 12478, firstBuyer: 90000000, lastBuyer: 90999999, sentSeconds: 800.02,
    issueSeconds: 800, clientSeconds: 800.03, accepted: 10000, httpCount: { 200: 1000000 }, business: { 0: 10000, 2004: 990000 } });
  for (const snapshot of [stage.reconciliation, stage.afterReplay]) {
    Object.assign(snapshot, { orderCount: 10000, distinctBuyers: 10000, distinctOrders: 10000, soldCount: 10000,
      exactReceipts: 10000, materializedRows: 10000, ordersByBucket: Array(16).fill(625), originalKeysMatched: 10000 });
  }
  const journal = Array.from({ length: 10000 }, (_, i) => JSON.stringify({ user: stage.firstBuyer + i,
    key: `phase4-${stage.firstBuyer + i}`, order: (9100000000000000000n + BigInt(i)).toString() })).join('\n') + '\n';
  Object.assign(run, { scope: millionScope, millionRate: 1250, stages: [stage],
    winnerJournal: { rows: 10000, sha256: createHash('sha256').update(journal).digest('hex') } });
  return { run, journal };
}

test('million-buyer CLI requires the original winner journal, exact outcomes and sent counts', t => {
  const directory = mkdtempSync(join(tmpdir(), 'scheme-a-million-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const evidence = join(directory, 'benchmark.json');
  const runnerExit = join(directory, 'runner.exit');
  const winners = join(directory, 'winners.jsonl');
  const { run, journal } = millionRun();
  writeFileSync(evidence, JSON.stringify(run));
  writeFileSync(runnerExit, '0\n');
  const execute = (...paths) => spawnSync(process.execPath, [join(__dirname, 'scheme-a-report.cjs'), evidence, runnerExit, ...paths], { encoding: 'utf8' });
  assert.notEqual(execute().status, 0);
  writeFileSync(winners, journal);
  const complete = execute(winners);
  assert.equal(complete.status, 0, complete.stdout);
  assert.match(complete.stdout, /1,227 writes.*12,478 in the first 10 seconds/);
  assert.match(complete.stdout, /990,000 buyers received the sold-out response/);
  assert.match(complete.stdout, /matching Redis before \/ after replay are 10,000 \/ 10,000/);
  writeFileSync(winners, journal.replace('phase4-90000000', 'phase4-90000001'));
  assert.match(execute(winners).stdout, /journal is missing, malformed or does not match/);
  writeFileSync(winners, journal);
  run.stages[0].sent--;
  run.stages[0].afterReplay.originalKeysMatched--;
  writeFileSync(evidence, JSON.stringify(run));
  const incomplete = execute(winners);
  assert.equal(incomplete.status, 1);
  assert.match(incomplete.stdout, /million-buyer dispatch was incomplete/);
  assert.match(incomplete.stdout, /expected 10000 matching original idempotency keys/);
});

test('million-buyer experiment preserves the 15 minute unpaid lifecycle window', () => {
  assert.throws(() => millionProfile(1000), /1250 through 1500/);
  assert.throws(() => millionProfile(1500.1), /1250 through 1500/);
  assert.equal(millionProfile(1500).count, 1000000);
});

test('ingress fingerprints distinguish concurrency, Kafka backlog, Redis token and service rejection', () => {
  const observed = observeIngress();
  const answers = [
    [{ status: 429, json: { code: 429, message: '当前请求过多，请稍后再试' }, retryAfter: '1' }, 'gateway_concurrency_rejected'],
    [{ status: 503, json: { code: 503, message: '订单处理暂时繁忙' }, retryAfter: '1' }, 'gateway_backlog_rejected'],
    [{ status: 429, rateLimitRemaining: '0' }, 'gateway_token_rejected'],
    [{ status: 200, json: { code: 429 } }, 'service_rate_rejected'],
    [{ status: 429, json: { code: 429 } }, 'http_429_rejected'],
    [{ status: 200, json: { code: 2004 } }, 'sold_out']
  ];
  for (const [i, [response]] of answers.entries()) {
    observed.sent(i * 300);
    observed.receive(response, i * 300, i * 300 + 20);
  }
  observed.receive(answers[0][0], 1001, 1060);
  const { totals, first, windows } = observed.snapshot();
  assert.deepEqual(Object.keys(totals), answers.map(([, kind]) => kind));
  assert.equal(totals.gateway_concurrency_rejected, 2);
  assert.equal(first.gateway_concurrency_rejected.completedMs, 20);
  assert.equal(windows[0].sent, 4);
  assert.equal(windows[1].resultsByDispatch.gateway_concurrency_rejected, 1);
  assert.deepEqual(rejectionDelta({ concurrency: 7, backlog: 1 }, { concurrency: 9, backlog: 0 }), { concurrency: 2, backlog: null });
});

function attachIngress(stage) {
  stage.firstSecondSent ??= stage.qps;
  stage.firstTenSecondsSent ??= stage.qps * 10;
  const soldOut = stage.business[2004] ?? 0;
  stage.ingress = {
    totals: { accepted: stage.accepted, ...(soldOut ? { sold_out: soldOut } : {}) },
    first: soldOut ? { sold_out: { dispatchedMs: 8000, completedMs: 8010 } } : {},
    windows: [
      { fromMs: 0, toMs: 1000, sent: stage.firstSecondSent, resultsByDispatch: { accepted: stage.firstSecondSent } },
      { fromMs: 1000, toMs: 10000, sent: stage.firstTenSecondsSent - stage.firstSecondSent,
        resultsByDispatch: { accepted: stage.accepted - stage.firstSecondSent } },
      { fromMs: 10000, toMs: 30000, sent: stage.sent - stage.firstTenSecondsSent, resultsByDispatch: { sold_out: soldOut } },
      { fromMs: 30000, toMs: 60000, sent: 0, resultsByDispatch: {} },
      { fromMs: 60000, toMs: null, sent: 0, resultsByDispatch: {} }
    ]
  };
  stage.gatewayRejections = { before: { concurrency: 5, backlog: 3 }, after: { concurrency: 5, backlog: 3 }, delta: { concurrency: 0, backlog: 0 } };
  stage.firstGatewaySample = { limit: 64, lag: 0 };
  return stage;
}

test('first sample loss and a 429 counter mismatch fail ingress accounting', () => {
  const stage = attachIngress(millionRun().run.stages[0]);
  assert.deepEqual(checkIngress(stage), []);
  stage.gatewayRejections.after.concurrency++;
  delete stage.firstGatewaySample;
  assert.deepEqual(checkIngress(stage), ['first gateway sample is missing', 'gateway concurrency rejection counter does not confirm the HTTP samples']);
});

test('a warm run requires fixed independent reconciled preflight and reports the official cohort separately', () => {
  const { run } = millionRun();
  attachIngress(run.stages[0]);
  run.preparation = 'warm';
  run.ingressDiagnosticsVersion = 1;
  run.warmupPlan = structuredClone(millionWarmupProfiles);
  run.warmup = millionWarmupProfiles.map(({ name, count, stock, qps }, i) => {
    const stage = successfulRun().stages[0];
    Object.assign(stage, { name, count, stock, qps, id: String(i + 100), duration: count / qps, issueSeconds: (count - 1) / qps,
      clientSeconds: count / qps + 0.04, issued: count, sent: count, completed: count, accepted: count,
      httpCount: { 200: count }, business: { 0: count } });
    Object.assign(stage.reconciliation, { orderCount: count, materializedRows: count, distinctBuyers: count, distinctOrders: count,
      soldCount: count, exactReceipts: count, redisStock: 500, buckets: Array.from({ length: 16 }, (_, n) => 31 + Number(n < 4)) });
    stage.reconciliation.ordersByBucket = stage.reconciliation.buckets.map((quantity, n) => Math.floor(stock / 16) + Number(n < stock % 16) - quantity);
    return attachIngress(stage);
  });
  run.warmup[0].latency[99] = 500;
  run.warmup[0].schedulerDelay[99] = 200;
  const report = render(run, 0, { winnerJournalValidated: true });
  assert.equal(report.passed, true, report.markdown);
  assert.match(report.markdown, /10,000 receipts exactly matched.*single-activity drill/);
  assert.match(report.markdown, /Warmup used independent activities/);
  run.warmup[0].id = run.stages[0].id;
  run.stages[0].httpCount[429] = 1;
  const failed = render(run, 0, { winnerJournalValidated: true });
  assert.equal(failed.passed, false);
  assert.match(failed.markdown, /reused activity identity/);
  assert.match(failed.markdown, /HTTP responses do not account/);
  run.warmup.pop();
  assert.match(render(run, 0, { winnerJournalValidated: true }).markdown, /independent warmup evidence is incomplete/);
});

test('raw probe parsers reject missing Redis stock, Kafka partitions and MySQL counts', () => {
  const buckets = Array(16).fill('0');
  assert.equal(stockBuckets(buckets).length, 16);
  assert.throws(() => stockBuckets([...buckets.slice(0, 15), null]), /numeric probe/);
  assert.throws(() => stockBuckets([...buckets.slice(0, 15), '']), /numeric probe/);
  assert.throws(() => sqlCounts('0\n'), /SQL sold and order counts/);
  assert.deepEqual(sqlCounts('0\n0\n'), [0, 0]);
  const partitions = Array.from({ length: 8 }, (_, i) => i);
  const groupRows = partitions.map(i => `buyer topic ${i} 42 42 0 consumer1 /172.1.1.1 consumer1`);
  assert.equal(consumerLag(groupRows.join('\n'), 'buyer', 'topic'), 0);
  assert.throws(() => consumerLag([...groupRows.slice(0, 7), groupRows[0]].join('\n'), 'buyer', 'topic'), /eight distinct/);
  assert.throws(() => consumerLag(groupRows.join('\n').replace('42 42 0', '41 42 0'), 'buyer', 'topic'), /offsets disagree/);
  assert.equal(dlqOffsets(partitions.map(i => `topic.DLQ:${i}:0`).join('\n'), 'topic.DLQ'), 0);
  assert.throws(() => dlqOffsets(partitions.slice(1).map(i => `topic.DLQ:${i}:0`).join('\n'), 'topic.DLQ'), /eight distinct/);
});

test('SQL rows require the original user and order and count each identity once', () => {
  const winners = [{ user: 7, order: '9100000000000000001' }, { user: 8, order: '9100000000000000002' }];
  const rows = '7\t9100000000000000001\t10\t4\t0\t1\t0\n8\t9100000000000000003\t10\t5\t0\t1\t0\n7\t9100000000000000001\t10\t4\t0\t1\t0\n';
  const result = orderRows(rows, winners, '10');
  assert.equal(result.exactReceipts, 1);
  assert.equal(result.materializedRows, 3);
  assert.equal(result.distinctOrders, 2);
  assert.equal(result.invalidOrders, 1);
  assert.equal(result.ordersByBucket[4], 1);
});
