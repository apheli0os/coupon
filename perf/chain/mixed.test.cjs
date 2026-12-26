const test = require('node:test');
const assert = require('node:assert/strict');
const { setTimeout: wait } = require('node:timers/promises');
const { options, action, run, journey, makeReport, verifyRows, auditSettlement } = require('./mixed.cjs');

const config = (...args) => options(['--seconds=1', '--rate=3', '--settle-seconds=0', '--poll-ms=50',
  '--pay=34', '--cancel=33', ...args], '4');
const success = data => ({ http: 200, json: { code: 0, data } });
const idFor = user => String(9_000_000_000_000_000_000n + BigInt(user));
const base = 95_000_000;

test('allocates the chosen proportions per hundred offered users and validates bounds', () => {
  const c = options(['--pay=53', '--cancel=26'], '4.5');
  const mix = Array.from({ length: 100 }, (_, i) => action(i, c));
  assert.deepEqual(['pay', 'cancel', 'expire'].map(k => mix.filter(x => x === k).length), [53, 26, 21]);
  for (const args of [['--pay=90', '--cancel=25'], ['--inflight=0'], ['--rate=1500', '--seconds=1000'], ['--target=prod']]) {
    assert.throws(() => options(args));
  }
});

test('flows through the gateway, polls by original receipt, verifies exact ids and all three terminal states', async () => {
  const calls = [];
  const seen = new Set();
  const rows = [0, 1, 2].map((i) => [base + i, idFor(base + i), i === 0 ? 1 : 2, i === 0 ? 0 : 1].join('\t'));
  const deps = { freeGiB: () => 10, stockActivity: async n => { assert.equal(n, 3); return '17'; }, credential: String,
    redisStock: async () => [2], partitionSample: async () => ({ 0: 1, 1: 0 }),
    query: async sql => sql.includes('LEFT JOIN') ? '3\t1\t0\n2\t0\n1\n0'
      : sql.startsWith('SELECT COUNT') ? '3\t0\t0\t0\t0\t1' : rows.join('\n'),
    gatewayRequest: async (path, jwt, method, key) => {
      calls.push({ path, jwt, method, key });
      const id = idFor(jwt);
      if (path === '/api/seckill/17/buy') {
        assert.equal(method, 'POST');
        assert.equal(key, 'mixed-17-' + (Number(jwt) - base));
        return success(id);
      }
      if (path === '/api/seckill/result?activityId=17&orderId=' + id) {
        assert.equal(method, 'GET');
        if (seen.has(jwt)) return success({ orderId: id });
        seen.add(jwt);
        return success({ message: 'pending' });
      }
      assert.equal(method, 'POST');
      assert.equal(path, '/api/orders/' + id + '/' + (Number(jwt) === base ? 'pay' : 'cancel'));
      return success(null);
    } };
  const r = await run(config(), deps);
  assert.equal(r.status, 'completed');
  assert.equal(r.completed, 3);
  assert.equal(r.database.expired, 1);
  assert.equal(r.database.paid, 1);
  assert.equal(r.database.cancelled, 1);
  assert.deepEqual(r.arrival_cutoff.partition_lag, { 0: 1, 1: 0 });
  assert.equal(r.arrival_cutoff.committed_orders, 3);
  assert.deepEqual(r.poll_outcomes, { pending: 3, visible: 3 });
  assert.equal(r.poll_requests, 6);
  assert.deepEqual(r.transitions, { pay_ok: 1, cancel_ok: 1 });
  assert.equal(calls.length, 11);
});

test('does not misclassify a timeout as a rejected admission or a released receipt as an order', async () => {
  const c = config();
  const r = makeReport(c);
  r.activity_id = '17';
  const deps = { credential: String, gatewayRequest: async (path, jwt) => {
    if (Number(jwt) === base) throw new Error('timeout');
    if (Number(jwt) === base + 1) return { http: 429, json: { code: 429 } };
    if (path.endsWith('/buy')) return success(idFor(jwt));
    return success({ receiptOrderId: idFor(jwt), releaseReason: 'DISPATCH_UNCONFIRMED' });
  } };
  const b = { c, r, deps, signal: new AbortController().signal, ids: new BigUint64Array(3) };
  await Promise.all([0, 1, 2].map(i => journey(i, b)));
  assert.equal(r.accepted, 1);
  assert.equal(r.rejected, 1);
  assert.equal(r.buy_unknown, 1);
  assert.equal(r.buy_outcomes.timeout, 1);
  assert.equal(r.released_on_poll, 1);
  assert.equal(r.visible, 0);
  assert.deepEqual(r.transitions, {});
});

test('mixed keeps 503 fallback and out-of-range receipt unknown, separates a verified unsent purchase', async () => {
  const c = config(), r = makeReport(c);
  r.activity_id = '17';
  const results = [
    { http: 503, retryAfter: '1', json: { code: 503, service: 'seckill' } },
    { http: 503, retryAfter: '1', json: { code: 503, message: '订单处理暂时繁忙' } },
    { http: 500, json: { code: 2004 } },
    success('9999999999999999999'),
  ];
  const deps = { credential: String, gatewayRequest: async (_path, user) => {
    if (Number(user) - base === results.length) throw Object.assign(new Error('Could not connect'), {
      code: 'EADDRINUSE', syscall: 'connect', purchasePhase: 'before_connect' });
    return results[Number(user) - base];
  } };
  const b = { c, r, deps, signal: new AbortController().signal, ids: new BigUint64Array(results.length + 1) };
  await Promise.all(Array.from(b.ids, (_, i) => journey(i, b)));
  assert.deepEqual([r.accepted, r.rejected, r.buy_unknown, r.buy_unsent], [0, 1, 3, 1]);
  assert.deepEqual(r.buy_response_classes, { unknown_gateway_fallback: 1, gateway_backlog_rejected: 1,
    unknown_http_response: 1, unknown_invalid_receipt: 1, client_unsent_port_exhausted: 1 });
});

test('counts every missed arrival at the in-flight cap without queuing it', async () => {
  const deps = { freeGiB: () => 10, stockActivity: async () => '23', credential: String,
    redisStock: async () => [25],
    query: async sql => sql.includes('LEFT JOIN') ? '0\t0\t0\n25\t0\n0\n0'
      : sql.startsWith('SELECT COUNT') ? '0\t0\t0\t0\t0\t0' : '',
    gatewayRequest: async () => {
      await wait(200);
      return { http: 429, json: { code: 429 } };
    } };
  const r = await run(config('--rate=25', '--inflight=1'), deps);
  assert.equal(r.peak_inflight, 1);
  assert.ok(r.dropped_inflight > 0);
  assert.equal(r.rejected + r.dropped_inflight + r.dropped_late, 25);
  assert.equal(r.unscheduled, 0);
  assert.equal(r.status, 'needs_investigation');
});

test('memory floor blocks preflight and stops a running request without further polling or SQL', async () => {
  let checks = 0;
  let calls = 0;
  const deps = { freeGiB: () => checks++ === 0 ? 8 : 3.9, stockActivity: async () => '32', credential: String,
    query: () => assert.fail('SQL after memory cutoff'), gatewayRequest: async (path, jwt, method, key, signal) => {
      calls++;
      await wait(3000, undefined, { signal });
      return success('24');
    } };
  const r = await run(config('--rate=12', '--inflight=1'), deps);
  assert.equal(r.status, 'memory_stopped');
  assert.equal(r.aggregate, undefined);
  assert.equal(calls, 1);
  assert.ok(r.unscheduled > 0);
  assert.equal(r.launched + r.unscheduled + r.dropped_late + r.dropped_inflight, 12);
  const blocked = await run(config(), { freeGiB: () => 4.4, stockActivity: () => assert.fail('low memory activity') });
  assert.equal(blocked.status, 'memory_stopped');
  assert.equal(blocked.unscheduled, 3);
});

test('bounds polling and reports a visibility timeout without sending a transition', async () => {
  const c = config('--visibility-ms=140');
  const r = makeReport(c);
  r.activity_id = '12';
  let elapsed = 0;
  const delays = [];
  const deps = { credential: String, now: () => elapsed, pause: async ms => {
    delays.push(ms);
    elapsed += ms;
  }, gatewayRequest: async path => path.endsWith('/buy') ? success(idFor(base)) : success({ message: 'pending' }) };
  await journey(0, { c, r, deps, signal: new AbortController().signal, ids: new BigUint64Array(3) });
  assert.equal(r.visibility_timeout, 1);
  assert.equal(r.poll_requests, 3);
  assert.deepEqual(delays, [50, 50, 40]);
  assert.equal(elapsed, 140);
  assert.deepEqual(r.transitions, {});
});

test('rejects swapped ids, missing receipts, duplicate terminal evidence and incomplete restoration', async () => {
  const c = config('--rate=4');
  const r = makeReport(c);
  r.activity_id = '1';
  const ids = BigUint64Array.from([1n, 2n, 3n, 4n]);
  const records = [[base, '1', '1', '0'], [base, '1', 'release', 'RESERVATION_EXPIRED'],
    [base + 1, '3', '2', '1'], [base + 2, '3', '2', '0']];
  const result = await verifyRows({ c, r, ids, signal: new AbortController().signal,
    deps: { query: async () => records.map(row => row.join('\t')).join('\n') } });
  assert.ok(result.examples.some(e => e.reason === 'multiple_db_records'));
  assert.ok(result.examples.some(e => e.reason === 'unmatched_db_record'));
  assert.ok(result.examples.some(e => e.reason === 'wrong_final_state_2_0'));
  assert.equal(result.missing, 2);
});

test('rejects money mismatches, missing durable receipts, pending delivery and stock drift independently', async () => {
  for (const [records, stock] of [
    ['3\t1\t0\n2\t0\n1\n1', 2], ['2\t1\t0\n2\t0\n1\n0', 2],
    ['3\t1\t1\n2\t0\n1\n0', 2], ['3\t1\t0\n2\t0\n1\n0', 3]
  ]) {
    const result = await auditSettlement({ query: async () => records, redisStock: async () => [stock] }, '17', 3, 3, 1);
    assert.equal(result.passed, false);
  }
});
