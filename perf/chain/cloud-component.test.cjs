const test = require('node:test');
const assert = require('node:assert/strict');
const { classify, hosted, scheduleCost, timed } = require('./cloud-component.cjs');

test('capture requires the same order and durable confirmation; merchant may be pending', () => {
  const r = { orderId: '33', paymentStatus: 'CAPTURED', merchantStatus: 'PENDING' };
  assert.equal(classify(r, '33'), 'PENDING');
  assert.equal(classify({ ...r, merchantStatus: 'PAID' }, '33'), 'PAID');
  assert.throws(() => classify(r, '34'));
  assert.throws(() => classify({ ...r, paymentStatus: 'PENDING' }, '33'));
  assert.throws(() => classify({ ...r, merchantStatus: 'FAILED' }, '33'));
});

test('separate CPU use from runnable wait and distinguish missing scheduler data', async () => {
  const before = { time: 10, cpu: {user: 2000, system: 1000}, runtime: 30000, runnable: 50000 };
  const after = { time: 110, cpu: {user: 22000, system: 6000}, runtime: 19030000, runnable: 41050000 };
  assert.deepEqual(scheduleCost(before, after), {
    elapsed_ms: 100, cpu_cores: 0.25, main_runtime_ms: 19, main_runnable_ms: 41,
  });
  assert.equal(scheduleCost(before, { ...after, runnable: undefined }).main_runnable_ms, null);
  assert.equal(scheduleCost(before, { ...after, runtime: 0 }).main_runtime_ms, null);
  const r = await timed(1, 1, 1, async () => 'PAID');
  assert.equal(r.completed, 1);
  assert.ok(r.client_to_cutoff.cpu_cores >= 0);
  assert.ok(r.client_to_cutoff.elapsed_ms >= 999);
});

test('no remote or gateway fallback', () => {
  const env = { GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    CHECKOUT_SCALE: 'true', CHECKOUT_ROUTE: 'direct', CHECKOUT_GATEWAY_PORT: '23180',
    CHECKOUT_SECOND_STACK: 'false', MODE: 'component-pay' };
  assert.equal(hosted(env), true);
  const second = { ...env, CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' };
  assert.equal(hosted(second), true);
  assert.throws(() => require('./cloud-checkout.cjs').pathPort('/api/coupon/claim/1', second, 0));
  assert.equal(hosted({ ...env, CHECKOUT_ROUTE: 'gateway' }), false);
  assert.throws(() => hosted({ ...env, RUNNER_ENVIRONMENT: 'self-hosted' }));
});
