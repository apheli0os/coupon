const test = require('node:test');
const assert = require('node:assert/strict');
const { pay, claim, buy, distribution } = require('./cloud-checkout.cjs');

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
