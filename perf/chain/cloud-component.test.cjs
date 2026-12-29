const test = require('node:test');
const assert = require('node:assert/strict');
const { classify, hosted } = require('./cloud-component.cjs');

test('capture requires the same order and durable confirmation; merchant may be pending', () => {
  const r = { orderId: '33', paymentStatus: 'CAPTURED', merchantStatus: 'PENDING' };
  assert.equal(classify(r, '33'), 'PENDING');
  assert.equal(classify({ ...r, merchantStatus: 'PAID' }, '33'), 'PAID');
  assert.throws(() => classify(r, '34'));
  assert.throws(() => classify({ ...r, paymentStatus: 'PENDING' }, '33'));
  assert.throws(() => classify({ ...r, merchantStatus: 'FAILED' }, '33'));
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
