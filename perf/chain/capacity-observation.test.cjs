const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const { readFileSync } = require('node:fs');
const { createRequire } = require('node:module');
const { promisify } = require('node:util');
const { compileFunction } = require('node:vm');
const test = require('node:test');
const { auditQuietLedger, commitWindow, readCutoff, readProbe } = require('./capacity-observation.cjs');
const { auditStage, classifyPurchase, classifyTransport } = require('./capacity-audit.cjs');

test('only the actual backlog rejection fingerprint proves a 503 was refused before forwarding', () => {
  const response = { http: 503, json: { code: 503, message: '订单处理暂时繁忙' }, retryAfter: '1' };
  assert.equal(classifyPurchase(response), 'gateway_backlog_rejected');
  for (const retryAfter of [undefined, '2', '0', '']) {
    assert.equal(classifyPurchase({ ...response, retryAfter }), 'unknown_http_503');
  }
  assert.equal(classifyPurchase({ ...response, json: { ...response.json, service: 'seckill' } }), 'unknown_gateway_fallback');
  assert.equal(classifyPurchase({ ...response, json: { code: 503 } }), 'unknown_http_503');
  assert.equal(classifyPurchase({ http: 500, json: { code: 2006 } }), 'unknown_http_response');
  assert.equal(classifyPurchase({ http: 200, json: { code: 0, data: '9223372036854775808' } }), 'unknown_invalid_receipt');
  assert.equal(classifyPurchase({ http: 200, json: { code: 2006 } }), 'service_busy_rejected');
  assert.equal(classifyTransport({ code: 'EADDRINUSE', syscall: 'connect', purchasePhase: 'before_connect' }), 'client_unsent_port_exhausted');
  assert.equal(classifyTransport({ code: 'EADDRINUSE' }), 'unknown_transport_unobserved');
  assert.equal(classifyTransport({ code: 'EADDRINUSE', syscall: 'connect', purchasePhase: 'flushed' }), 'unknown_transport_flushed');
});

test('moving receipt pages are retried after quiet counts and can never certify a moving or unobserved ledger', async () => {
  const balanced = rows => ({ rows, sold: rows, receipts: rows, users: rows, ids: rows, frozen: 0, remaining: 10 - rows, unsettled_receipts: 0 });
  let clock = 0, rows = 1;
  const snapshots = [];
  const options = { now: () => clock, sleep: async ms => { clock += ms; }, totals: async () => balanced(rows),
    quietMs: 1000, budgetMs: 10000, accepted: 1, audit: async before => {
      snapshots.push(before.rows);
      if (rows === 1) rows++;
    } };
  const stable = await auditQuietLedger(options);
  assert.equal(stable.verified, true);
  assert.deepEqual(snapshots, [1, 2]);
  const moving = await auditQuietLedger({ ...options, budgetMs: 1000, audit: async () => { rows++; } });
  assert.equal(moving.verified, false);
  assert.equal(moving.unchanged_across_audit, false);
  const pending = await auditQuietLedger({ ...options, budgetMs: 1000, totals: async () => ({ ...balanced(rows), unsettled_receipts: 1 }) });
  assert.equal(pending.verified, false);
  assert.equal(pending.quiet_before_audit, false);
});

test('buyer deadline includes time waiting for a socket and never reissues the purchase', async () => {
  const path = require.resolve('./capacity.cjs'), localRequire = createRequire(path);
  let timer, timeout, sends = 0;
  const fixtures = {
    'node:fs': { readFileSync: () => 'BENCH_JWT_SECRET=fixture\nBENCH_DB_PASSWORD=fixture' },
    'node:http': { ...require('node:http'), request() {
      const req = new EventEmitter();
      req.end = () => { sends++; };
      req.destroy = error => req.emit('error', error);
      req.setTimeout = () => assert.fail('An idle-socket timeout misses the queue and handshake');
      return req;
    } },
  };
  const mod = { exports: {} };
  compileFunction(readFileSync(path, 'utf8'), ['require', 'module', 'process', 'setTimeout'], { filename: path })(
    key => fixtures[key] ?? localRequire(key), mod, { env: {}, argv: [] },
    (callback, ms) => { timer = callback; timeout = ms; });
  try {
    const purchase = mod.exports.gatewayRequest('/api/seckill/21/buy', 'token', 'POST', 'original-key');
    assert.equal(timeout, 3000);
    timer();
    await assert.rejects(purchase, error => error.message === 'timeout' && error.purchaseSocket === 'unassigned'
      && classifyTransport(error) === 'client_unsent_before_connect');
    assert.equal(sends, 1);
  } finally { mod.exports.closeClients(); }
});

test('cutoff count has its own monotonic bracket even if the Kafka read fails later', async () => {
  let at = 4500;
  let completeLag;
  const pending = new Promise(resolve => { completeLag = resolve; });
  const cutoff = readCutoff(500, 4000, new AbortController().signal, async () => {
    at += 30;
    return '811';
  }, { admitting: () => 1, lag: async () => { await pending; throw new Error('gateway timeout'); } }, () => at);
  await new Promise(resolve => setImmediate(resolve));
  at = 10100;
  completeLag();
  const { values, errors } = await cutoff;
  assert.deepEqual(errors, {});
  assert.deepEqual([values.commit.sent_after_start_ms, values.commit.returned_after_start_ms], [4000, 4030]);
  assert.equal(values.commit.rows, 811);
  assert.equal(values.commit.rate_lower_rps, 201.24);
  assert.equal(values.commit.rate_upper_rps, 202.75);
  assert.equal(values.kafka.returned_after_start_ms, 9600);
  assert.equal(values.kafka.admitting, 1);
  assert.equal(values.kafka.lag, undefined);
  assert.equal(values.kafka.errors.lag, 'gateway timeout');
});

test('a failed, malformed or late cutoff never provides a passing measurement', async () => {
  const sample = read => commitWindow(read, 0, 1000, () => 1500);
  for (const value of ['', 'wat', '-1', '1.5']) {
    const point = await sample(() => value);
    assert.equal(point.within_cutoff_tolerance, false);
    assert.equal(point.rows, undefined);
    assert.equal(point.rate_lower_rps, undefined);
  }
  const late = await sample(() => '15');
  assert.equal(late.rows, 15);
  assert.equal(late.within_cutoff_tolerance, false);
  let reads = 0;
  const failed = await readCutoff(0, 100, new AbortController().signal,
    () => { reads++; throw new Error('COUNT timed out'); }, { lag: () => 0 }, () => 100);
  assert.equal(reads, 1);
  assert.equal(failed.values.commit.error, 'COUNT timed out');
  assert.equal(failed.values.commit.rate_lower_rps, undefined);
  assert.equal(failed.values.kafka.lag, 0);
  const aborted = await readCutoff(0, 100, AbortSignal.abort(), () => assert.fail(), {}, () => 10);
  assert.ok(aborted.errors.deadline);
  assert.deepEqual(aborted.values, {});
});

test('read-only probe retries stop at the configured limit and preserve each cause', async () => {
  let calls = 0;
  const read = () => { throw new Error('timeout-' + ++calls); };
  await assert.rejects(readProbe('order scrape', read, { pause: async () => {} }), /order scrape \(2 attempts\): timeout-1 \| timeout-2/);
  assert.equal(calls, 2);
});

test('interrupted paging retains completed receipt comparisons and never passes', async () => {
  const acknowledged = new BigUint64Array(1100);
  acknowledged[0] = 777n;
  const result = {};
  let pages = 0;
  await assert.rejects(auditStage(async () => {
    if (++pages === 2) throw new Error('page two unavailable');
    return '101\tcap-21-0\t777\t1\t0\t777\t0\t1';
  }, '21', 101, acknowledged, new Uint8Array(1100), { rows: 1, receipts: 1 }, result), /page two/);
  assert.equal(result.pages_verified, 1);
  assert.equal(result.matched, 1);
  assert.equal(result.page_start_index, 1000);
  assert.equal(result.complete, false);
  assert.equal(result.passed, false);
});

test('persisted orders from a refused or never-connected purchase fail accounting and retain evidence', async () => {
  const origins = ['client_unsent_port_exhausted', 'gateway_backlog_rejected', 'unknown_gateway_fallback', 'unknown_transport_flushed'];
  const rows = origins.map((_, i) => [101 + i, 'cap-21-' + i, 701 + i, 1, i === 3 ? 1 : 0,
    i === 3 ? 'NULL' : 701 + i, i === 3 ? 'NULL' : 0, i === 3 ? 'NULL' : 1].join('\t'));
  const report = await auditStage(async () => rows.join('\n'), '21', 101, new BigUint64Array(4),
    Uint8Array.from([0, 0, 1, 1]), { receipts: 4, rows: 4 }, {}, origins);
  assert.equal(report.passed, false);
  assert.deepEqual(report.discrepancy_reasons, { unexplained_order_id: 2, delivery_pending: 1 });
  assert.deepEqual(report.discrepancies_by_client_outcome, {
    client_unsent_port_exhausted: 1, gateway_backlog_rejected: 1, unknown_transport_flushed: 1 });
  assert.deepEqual(report.committed_unknown_examples.unknown_gateway_fallback, [{ user: '103', request_id: 'cap-21-2', order: '703' }]);
  assert.deepEqual(report.examples.at(-1), { reason: 'delivery_pending', user: '104', client_outcome: 'unknown_transport_flushed',
    id: '704', pending: '1', order: 'NULL' });
});

test('failed Kafka cutoff still saves both buyer outcomes, the SQL count and individual reconciliation', async () => {
  const path = require.resolve('./capacity.cjs');
  const localRequire = createRequire(path);
  const buyers = new Map();
  let saved, buyerTimeout, probeTimeout;
  const execFile = () => assert.fail();
  execFile[promisify.custom] = async (exe, args) => {
    const sql = args.at(-1);
    let stdout;
    if (exe === 'docker') stdout = ['300', ...Array(15).fill('0')].join('\n');
    else if (sql.startsWith('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; START TRANSACTION WITH CONSISTENT SNAPSHOT; SELECT COUNT(*),COUNT(DISTINCT') && sql.includes('; COMMIT')) stdout = '2\t2\t2\n2\n2\t0\n300\t0';
    else if (sql.startsWith('SELECT COUNT(*) FROM mall_order.seckill_order')) stdout = String(buyers.size);
    else if (sql.startsWith('SELECT r.user_id')) stdout = [...buyers].map(([key, user], i) =>
      [user, key, 777 + i, 1, 0, 777 + i, 0, 1].join('\t')).join('\n');
    else if (sql.includes('events_statements_summary_by_digest')) stdout = sql.includes('global_status') ? 'innodb_row_lock_waits\t0' : '0\t0\t0';
    else assert.fail('Unexpected SQL: ' + sql);
    return { stdout };
  };
  const http = { ...require('node:http'), request(options, respond) {
    const req = new EventEmitter();
    req.setTimeout = timeout => { if (options.path.startsWith('/actuator/')) probeTimeout = timeout; };
    req.end = () => setImmediate(() => {
      const { path: url, headers } = options;
      const res = Object.assign(new EventEmitter(), { headers: {}, statusCode: 200, setEncoding() {} });
      let body;
      if (url.endsWith('/buy')) {
        req.emit('socket', { connecting: false, remoteAddress: '127.0.0.1' });
        req.emit('finish');
        const key = headers['Idempotency-Key'];
        assert.ok(!buyers.has(key));
        buyers.set(key, JSON.parse(Buffer.from(headers.Authorization.split('.')[1], 'base64url')).userId);
        if (buyers.size === 2) { req.emit('error', Object.assign(new Error('timeout'), { code: 'ETIMEDOUT' })); return; }
        body = { code: 0, data: '777' };
      } else if (url === '/api/seckill/activities') body = { code: 0, data: '21' };
      else if (url.endsWith('/publish')) body = { code: 0 };
      else if (url === '/api/orders/777') body = { code: 0, data: { orderId: '777' } };
      else if (url.startsWith('/actuator/prometheus')) {
        const timers = ['mall_order_send_to_commit', 'mall_order_send_to_consumer', 'mall_order_consumer_to_commit'];
        body = [...timers.flatMap(name => [name + '_seconds_bucket{le="+Inf"} 0', name + '_seconds_sum 0']),
          ...Array.from({ length: 8 }, (_, i) => 'kafka_consumer_fetch_manager_records_consumed_total{client_id="consumer-order-admission-v2-group-' + i + '"} 0')].join('\n');
      } else if (url.endsWith('kafka.lag')) { res.statusCode = 503; body = {}; }
      else body = { measurements: [{ value: 1 }] };
      respond(res);
      res.emit('data', typeof body === 'string' ? body : JSON.stringify(body));
      res.emit('end');
    });
    return req;
  } };
  const fake = { 'node:http': http, 'node:os': { freemem: () => 16 * 1024 ** 3 }, 'node:child_process': { execFile },
    'node:fs': { readFileSync: () => 'BENCH_JWT_SECRET=fixture\nBENCH_DB_PASSWORD=fixture',
      writeFileSync: (_path, json) => { saved = JSON.parse(json); } } };
  const mod = { exports: {} };
  compileFunction(readFileSync(path, 'utf8'), ['require', 'module', 'process', 'console', 'setTimeout'], { filename: path })(
    key => fake[key] ?? localRequire(key), mod, { env: {}, argv: [] }, { log() {} },
    (callback, ms) => { buyerTimeout = ms; return setTimeout(callback, ms); });
  try {
    await assert.rejects(mod.exports.stage(2, 1, 'calibration'), /Incomplete measurement/);
    const row = saved.stages[0];
    assert.equal(row.rate, 2);
    assert.equal(row.planned, 2);
    assert.equal(row.launched, 2);
    assert.equal(row.outcomes.accepted, 1);
    assert.equal(row.admission_by_send_window.length, 1);
    assert.equal(row.admission_by_send_window[0].accepted, 1);
    assert.equal(row.admission_by_send_window[0].p99_ms, row.admission_p99_ms);
    assert.equal(row.outcomes.transport_ETIMEDOUT, 1);
    assert.equal(row.receipt_audit.matched, 1);
    assert.equal(row.receipt_audit.committed_unknown, 1);
    assert.deepEqual(row.receipt_audit.committed_unknown_by_client_outcome, { unknown_transport_flushed: 1 });
    assert.deepEqual(row.buy_response_classes, { accepted: 1, unknown_transport_flushed: 1 });
    assert.equal(row.settlement.verified, true);
    assert.equal(row.accounting_passed, true);
    assert.match(row.measurement_errors.lag, /33180.*kafka.lag.*503/);
    assert.equal(row.final_sampled_lag, null);
    assert.equal(row.client_receipts_on_error.request_id_prefix, 'cap-21-');
    assert.deepEqual(row.client_receipts_on_error.confirmed, [[0, '777']]);
    assert.deepEqual(row.client_receipts_on_error.unknown_indices, [1]);
    assert.equal(row.passes, false);
    assert.equal(row.measurement_complete, false);
    assert.equal(row.committed_window.rows >= 1, true);
    assert.equal(buyerTimeout, 3000);
    assert.equal(probeTimeout, 6000);
  } finally {
    mod.exports.closeClients();
  }
});
