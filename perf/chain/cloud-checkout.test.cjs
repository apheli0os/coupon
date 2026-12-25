const test = require('node:test');
const assert = require('node:assert/strict');
const { pay, claim, buy, distribution, payBound, validateCohort, stageShares } = require('./cloud-checkout.cjs');

function mockPayment(merchantStatus, change = {}) {
  const steps = {
    quote: { availableCoupons: [{ userCouponId: '88', payAmount: '0.90', discountAmount: '0.10' }] },
    apply: { couponId: '88', payAmount: '0.90' },
    pay: { orderId: '11', paymentStatus: 'CAPTURED', merchantStatus },
    payment_lookup: { orderId: '11', refundedAmount: '0.00', reason: 'SETTLED', state: 'PAID', paidAt: 'now', capturedAmount: '0.90' },
    ...change,
  };
  return async (label, path, method, key, body) => {
    if (label === 'pay') assert.deepEqual(body, { expectedCouponId: '88', expectedPayAmount: '0.90' });
    return steps[label];
  };
}

test('a capture alone never completes a pending payment', async () => {
  let n = 0;
  await pay(mockPayment('PENDING'), '11', '88', () => n++);
  await assert.rejects(pay(mockPayment('PENDING', { payment_lookup: { orderId: '99' } }), '11', '88', () => n++), /ledger/);
  assert.equal(n, 2);
});

test('incorrect coupon and unpaid order fail before counting the transaction', async () => {
  await assert.rejects(pay(mockPayment('PAID', { apply: { couponId: '89' } }), '11', '88', assert.fail), /binding/);
  await assert.rejects(pay(mockPayment('PAID', { pay: { orderId: '11' } }), '11', '88', assert.fail), /capture_identity/);
  await assert.rejects(claim(async () => ({ claimId: '1', userCouponId: '2' }), '2', 3, 'a'), /claim_identity/);
  await assert.rejects(buy(async () => ({ orderId: '1', state: 'PROVISIONAL' }), '2', 3, 'a'), /order_receipt/);
});

test('latency uses observed samples', () => {
  assert.deepEqual(distribution([4, 1, 3, 2]), { count: 4, p50: 2, p95: 4, p99: 4 });
});

test('isolated payment posts once and reads only the merchant status', async () => {
  const calls = [];
  const mock = mockPayment('PENDING');
  const send = (...args) => {
    calls.push(args[0]);
    return mock(...args);
  };
  await payBound(send, '11', '88', () => calls.push('captured'));
  assert.deepEqual(calls, ['pay', 'captured', 'payment_lookup']);
});

test('the measurement does not reuse buyers, orders or coupons', () => {
  const first = [100, '9', '10', 0, '16', '2:1:1'];
  const second = [101, '11', '12', 0, '17', '2:2:1'];
  validateCohort([first, second], 100, 2);
  assert.throws(() => validateCohort([first], 100, 2), /missing_orders/);
  for (const field of [0, 1, 2]) {
    const duplicate = second.slice();
    duplicate[field] = first[field];
    assert.throws(() => validateCohort([first, duplicate], 100, 2), /invalid_orders/);
  }
});

test('tail decomposition uses the same orders instead of adding separate percentiles', () => {
  const row = { ready: 0, quote: 0, apply: 0, pay: 0, postingWait: 0, postingRead: 0, other: 0, checkout: 0 };
  const samples = [{ ...row, ready: 800, pay: 10, checkout: 810 }, { ...row, pay: 500, checkout: 500 }];
  const result = stageShares(samples);
  assert.equal(result.mean.pay, 255);
  assert.equal(result.slowest_one_percent_mean.pay, 10);
  assert.equal(result.slowest_one_percent_mean.checkout, 810);
  assert.equal(stageShares([]), null);
});
