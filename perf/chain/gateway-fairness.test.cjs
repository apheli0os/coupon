const assert = require('node:assert/strict');
const { mkdtempSync, readFileSync, rmSync, rmdirSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { test } = require('node:test');
const { opportunities, sharedDebit, phaseEvidence, run } = require('./gateway-fairness.cjs');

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

const policy = { burst: 60, refill: 30, cost: 1 };

function debitWitness() {
  const first = { port: 33180, user: 1, http: 200, code: 0, order: '901', remaining: 59, policy };
  const second = { ...first, port: 33188, remaining: 58 };
  return { first, second, fresh: { ...second, user: 2, order: '902', remaining: 59 },
    receipt_read: { ...second, remaining: 299, policy: { burst: 300, refill: 150, cost: 1 } } };
}

function cell(sent, accepted = sent, exhausted = 0) {
  return { planned: sent, sent, accepted, response_count: sent, redis_token_rejections: 0,
    bucket_responses: sent, policies: [policy], outcomes: { '200/0': accepted, '200/2004': exhausted } };
}

test('stock exhaustion requires both gateways to return the exact sold-out code and one order per unit', () => {
  const mode = 'scarce', tasks = opportunities(mode, 24, 91_000);
  assert.equal(new Set(tasks.map(t => t.user)).size, 24);
  assert.equal(tasks.filter(t => t.port === 33180).length, 12);
  const phase = { mode, inventory: [{ expected_stock: 8, remaining: 0, conserved: true }], offered: 24,
    unique_positive_receipts: 8, db_orders: 8, launched: 24, client_drops: 0,
    outcomes: { '33180/independent_users/hot': cell(12, 4, 8), '33188/independent_users/hot': cell(12, 4, 8) } };
  assert.equal(phaseEvidence(phase).status, 'observed');
  const second = phase.outcomes['33188/independent_users/hot'];
  second.outcomes = { '200/0': 4, '200/2006': 8 };
  const busy = phaseEvidence(phase);
  assert.equal(busy.accounting_verified, true);
  assert.equal(busy.status, 'insufficient_evidence');
  assert.equal(busy.sold_out_responses, 8);
  phase.inventory[0].conserved = false;
  assert.equal(phaseEvidence(phase).status, 'failed');
});

test('balanced books cannot pass absent token proof, opportunities, independent buyers or cohorts', () => {
  const phase = { mode: 'dual', offered: 80, launched: 80, client_drops: 0, inventory: [{ conserved: true }],
    shared_debit: { witnessed: true, attempts: [debitWitness()], inventory: { conserved: true } }, outcomes: {},
    repeated_user: { overload_observed_within_budget: true } };
  for (const port of [33180, 33188]) {
    for (const group of ['repeated_user', 'independent_users']) phase.outcomes[[port, group, 'hot'].join('/')] = cell(20);
  }
  assert.equal(phaseEvidence(phase).status, 'observed');
  phase.shared_debit.witnessed = false;
  assert.equal(phaseEvidence(phase).status, 'insufficient_evidence');
  phase.shared_debit.witnessed = true;
  phase.repeated_user.overload_observed_within_budget = false;
  assert.equal(phaseEvidence(phase).status, 'insufficient_evidence');
  phase.repeated_user.exceeded_shared_budget = true;
  assert.equal(phaseEvidence(phase).status, 'failed');
  phase.repeated_user = { overload_observed_within_budget: true };
  const independent = phase.outcomes['33188/independent_users/hot'];
  independent.accepted = 0;
  assert.equal(phaseEvidence(phase).status, 'failed');
  independent.accepted = 20;
  independent.response_count = 19;
  assert.equal(phaseEvidence(phase).status, 'insufficient_evidence');
  independent.response_count = 20;
  phase.client_drops = 1;
  assert.equal(phaseEvidence(phase).status, 'insufficient_evidence');
});

test('buy tokens are shared across gateways while an authenticated receipt lookup spends its own route budget', () => {
  const { first, second, fresh, receipt_read: read } = debitWitness();
  assert.equal(sharedDebit(first, read, second, fresh), true);
  assert.equal(sharedDebit(first, { ...read, remaining: 58 }, second, fresh), false);
  assert.equal(sharedDebit(first, { ...read, user: 3 }, second, fresh), false);
  assert.equal(sharedDebit(first, { ...read, order: null }, second, fresh), false);
  assert.equal(sharedDebit(first, read, { ...second, remaining: 59 }, fresh), false);
  assert.equal(sharedDebit(first, read, second, { ...fresh, remaining: 57 }), false);
  assert.equal(sharedDebit(first, read, { ...second, order: '903' }, fresh), false);
});

test('most requests failing cannot produce observed fairness even with equal cohort rates and conserved stock', () => {
  const phase = { mode: 'skew', offered: 400, launched: 400, client_drops: 0,
    inventory: [{ conserved: true }, { conserved: true }], independent_cohort_jain: 1,
    independent_cohorts: Array.from({ length: 8 }, () => ({ offered: 50, accepted: 1 })), outcomes: {} };
  for (const port of [33180, 33188]) {
    for (const [activity, planned] of [['hot', 160], ['cold', 40]]) {
      phase.outcomes[[port, 'independent_users', activity].join('/')] = cell(planned, 2);
    }
  }
  for (const [outcome, status] of [['500/500', 'failed'], ['200/500', 'failed'], ['200/2777', 'failed'],
    ['502/empty', 'failed'], ['503/503', 'insufficient_evidence'], ['200/2006', 'insufficient_evidence'],
    ['429/429', 'observed'], ['200/429', 'observed']]) {
    for (const row of Object.values(phase.outcomes)) row.outcomes = { '200/0': 2, [outcome]: row.sent - 2 };
    const result = phaseEvidence(phase);
    assert.equal(result.accounting_verified, true);
    assert.equal(result.status, status, outcome);
    assert.equal(result.response_counts.accepted, 8);
    assert.equal(Object.values(result.response_counts).reduce((a, b) => a + b, 0), 400);
  }
  const row = phase.outcomes['33180/independent_users/hot'];
  row.outcomes = { '200/0': 2, '500/500': row.sent - 2 };
  row.bucket_responses = 2;
  assert.equal(phaseEvidence(phase).status, 'failed');
});

test('a later successful cross-gateway witness cannot conceal an earlier failed lookup', () => {
  const unsuccessful = debitWitness();
  unsuccessful.receipt_read = { ...unsuccessful.receipt_read, http: 500, code: 500 };
  const phase = { mode: 'dual', offered: 80, launched: 80, client_drops: 0, inventory: [{ conserved: true }],
    shared_debit: { witnessed: true, attempts: [unsuccessful, debitWitness()], inventory: { conserved: true } },
    repeated_user: { overload_observed_within_budget: true }, outcomes: {} };
  for (const port of [33180, 33188]) {
    for (const group of ['repeated_user', 'independent_users']) phase.outcomes[[port, group, 'hot'].join('/')] = cell(20);
  }
  const result = phaseEvidence(phase);
  assert.equal(result.status, 'failed');
  assert.equal(result.probe_response_counts.unexpected, 1);
  assert.ok(result.failed.includes('unexpected_response:shared_debit/0/receipt_read:500/500'));
});

test('skew cohorts and each activity reach both gateways before a skew observation is sufficient', () => {
  const tasks = opportunities('skew', 400, 70_020_000);
  for (const port of [33180, 33188]) {
    for (const activity of [0, 1]) {
      const rows = tasks.filter(t => t.port === port && t.activity === activity);
      assert.equal(rows.length, activity === 0 ? 160 : 40);
      assert.equal(new Set(rows.map(t => t.user % 2)).size, 2);
    }
  }
  const phase = { mode: 'skew', offered: 400, launched: 400, client_drops: 0, inventory: [{ conserved: true }, { conserved: true }],
    independent_cohorts: Array.from({ length: 8 }, () => ({ offered: 50, accepted: 50 })), independent_cohort_jain: 1, outcomes: {} };
  for (const port of [33180, 33188]) {
    for (const activity of ['hot', 'cold']) phase.outcomes[[port, 'independent_users', activity].join('/')] = cell(activity === 'hot' ? 160 : 40);
  }
  assert.equal(phaseEvidence(phase).status, 'observed');
  phase.independent_cohorts[0].accepted = 0;
  assert.equal(phaseEvidence(phase).status, 'insufficient_evidence');
});
