const assert = require('node:assert/strict');
const { mkdtempSync, readFileSync, rmSync, rmdirSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { test } = require('node:test');
const { run } = require('./gateway-fairness.cjs');

const gaugeText = `
mall_gateway_adaptive_limit{application="mall-gateway",route="order-admin-list"} 32
mall_gateway_adaptive_limit{application="mall-gateway",route="seckill-buy"} 64
mall_gateway_adaptive_inflight{application="mall-gateway",route="seckill-buy"} 0
mall_gateway_adaptive_kafka_admitting{application="mall-gateway"} 1
`.trim();

function sandbox(t) {
  const state = mkdtempSync(join(tmpdir(), 'fairness-test-'));
  const file = join(state, 'gateway-fairness.json');
  t.after(() => {
    rmSync(file, { force: true });
    rmdirSync(state);
  });
  return { state, report: () => JSON.parse(readFileSync(file, 'utf8')) };
}

test('checks both gateways, then retains the original stage error in its report', async t => {
  const { state, report } = sandbox(t);
  const calls = [];
  t.mock.method(globalThis, 'fetch', async url => {
    const address = new URL(url);
    calls.push(address.port + address.pathname);
    if (address.pathname === '/actuator/health') return Response.json({ status: 'UP' });
    return new Response(gaugeText);
  });
  let closed = false;
  let fixtureAttempts = 0;
  const fixtureError = new Error('Fixture unavailable');
  await assert.rejects(run({ state, stockActivity: async () => { fixtureAttempts++; throw fixtureError; },
    closeClients: () => { closed = true; } }, { BENCH_FREE_GIB: '0.01' }), error => error === fixtureError);
  assert.equal(fixtureAttempts, 1);
  assert.equal(closed, true);
  for (const port of [33180, 33188]) {
    for (const path of ['/actuator/health', '/actuator/prometheus']) {
      assert.equal(calls.filter(call => call === port + path).length, 2);
    }
  }
  const result = report();
  assert.equal(result.status, 'interrupted');
  assert.equal(result.failure, fixtureError.message);
  assert.deepEqual(result.readiness.gateways.map(gateway => gateway.limit), [64, 64]);
  assert.equal(result.interrupted_phase.mode, 'single');
  assert.equal(result.interrupted_phase.launched, 0);
  assert.deepEqual(result.phases, []);
});

test('retains launched requests, HTTP outcomes and samples after a dispatch error', async t => {
  const { state, report } = sandbox(t);
  t.mock.method(globalThis, 'fetch', async url => {
    const path = new URL(url).pathname;
    if (path === '/actuator/health') return Response.json({ status: 'UP' });
    if (path === '/actuator/prometheus') return new Response(gaugeText);
    assert.equal(path, '/api/seckill/1234/buy');
    return Response.json({ code: 0, data: null }, { headers: {
      'x-ratelimit-remaining': '59', 'x-ratelimit-burst-capacity': '60',
      'x-ratelimit-replenish-rate': '30', 'x-ratelimit-requested-tokens': '1',
    } });
  });
  await assert.rejects(run({ state, stockActivity: async () => '1234', credential: () => 'test-token',
    closeClients: () => {} }, { BENCH_FREE_GIB: '0.01' }), /Invalid order receipt/);
  const result = report();
  assert.equal(result.status, 'interrupted');
  const phase = result.interrupted_phase;
  assert.equal(phase.step, 'dispatch');
  assert.deepEqual(phase.activity_ids, ['1234']);
  assert.equal(phase.launched, 1);
  assert.equal(phase.peak_client_inflight, 1);
  assert.ok(phase.paired_samples.length > 0);
  const cell = phase.outcomes['33180/repeated_user/hot'];
  assert.equal(cell.outcomes['200/0'], 1);
  assert.deepEqual(cell.policies, [{ burst: 60, refill: 30, cost: 1 }]);
  assert.equal(JSON.stringify(result).includes('test-token'), false);
});
