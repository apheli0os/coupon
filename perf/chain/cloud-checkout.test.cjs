const test = require('node:test');
const assert = require('node:assert/strict');
const { pay, claim, claimDelay, buy, distribution, payBound, validateCohort, stageShares, captureStrategy, captureGroups, validPlan, readDuringWithdrawal } = require('./cloud-checkout.cjs');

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

test('paired purchases only advance the first receipt check without increasing the retry budget', () => {
  for (const id of [510000012, 510000019, 510000201]) {
    const early = Array.from({ length: 5 }, (_, i) => claimDelay(i, id, true));
    const standard = Array.from({ length: 5 }, (_, i) => claimDelay(i, id, false));
    assert.ok(early[0] >= 400 && early[0] < 480);
    assert.equal(early[0], standard[0] - 400);
    assert.equal(early[0] + early[1], standard[0] + standard[1]);
    assert.deepEqual(early.slice(2), standard.slice(2));
  }
});

test('guarded and locked payment cohorts cover the same launch plan and preserve failed attempts', () => {
  assert.equal(captureStrategy(510000001, 50), 'guarded');
  assert.equal(captureStrategy(510000002, 50), 'locked');
  for (const percent of [0, 1, 50, 75, 100]) {
    const sample = Array.from({ length: 100 }, (_, i) => captureStrategy(510000000 + i, percent));
    assert.equal(sample.filter(v => v === 'guarded').length, percent);
  }
  assert.throws(() => captureStrategy(1, 101), /capture_group/);
  const result = captureGroups({
    guarded: { launched: 3, posted: 1, captured: 1, requests: [1, 3000] },
    locked: { launched: 0, posted: 0, captured: 0, requests: [] },
  });
  assert.equal(result.guarded.pay_ms.p99, 3000);
  assert.equal(result.guarded.attempts, 2);
  assert.equal(result.guarded.posted, 1);
  assert.equal(result.locked.pay_ms, null);
});

test('expanded input is isolated to the explicitly requested journey tier', () => {
  for (const rate of [4000, 5120, 8192]) {
    assert.equal(validPlan(511000000, rate, 60, true, 'journey'), true);
    assert.equal(validPlan(511000000, rate, 60, false, 'journey'), false);
    assert.equal(validPlan(511000000, rate, 60, true, 'bound-payment'), false);
  }
  assert.equal(validPlan(599900000, 640, 30, false, 'journey'), true);
  assert.equal(validPlan(599900000, 8192, 60, true, 'journey'), false);
  assert.equal(validPlan(510000000, 8193, 30, true, 'journey'), false);
});

test('focused checkout quotes the exact delivered coupon before binding or paying', async t => {
  const before = process.env.CHECKOUT_FOCUSED_QUOTE;
  t.after(() => {
    if (before === undefined) delete process.env.CHECKOUT_FOCUSED_QUOTE;
    else process.env.CHECKOUT_FOCUSED_QUOTE = before;
  });
  process.env.CHECKOUT_FOCUSED_QUOTE = 'true';
  const call = mockPayment('PAID');
  const order = [];
  await pay(async (label, path, method, key, body) => {
    order.push(label);
    if (label !== 'quote') return call(label, path, method, key, body);
    assert.deepEqual(body, { orderId: '11', userCouponId: '88' });
    return { ...await call(label, path, method, key, body), unavailableCoupons: [] };
  }, '11', '88', () => {});
  assert.deepEqual(order, ['quote', 'apply', 'pay']);
  await assert.rejects(pay(mockPayment('PAID'), '11', '88', assert.fail), /focused_quote/);
});

test('the withdrawal probe counts outages separately and rejects changed merchant evidence', async () => {
  let clock = 0;
  let ready = 0;
  const delay = async ms => { clock += ms; };
  const read = async () => {
    if (clock >= 500 && clock < 1500) throw new Error('network');
    return mockPayment('PAID')('payment_lookup');
  };
  const result = await readDuringWithdrawal('11', read, () => clock, delay, () => ready++);
  assert.equal(ready, 1);
  assert.equal(result.max_success_gap_ms, 1250);
  assert.equal(result.seen, 116);
  assert.equal(result.failures.network, 4);
  assert.equal(result.consecutive, 115);
  assert.equal(validPlan(511000000, 1, 1, false, 'observe'), true);
  assert.equal(validPlan(511000000, 1, 1, true, 'observe'), false);
  assert.equal(validPlan(511000000, 5, 20, false, 'observe'), false);
  await assert.rejects(readDuringWithdrawal('22', read, () => clock, delay, assert.fail), /ledger/);
  await assert.rejects(readDuringWithdrawal('11', async () => null, () => clock, delay, assert.fail), /ledger/);
  await assert.rejects(readDuringWithdrawal('11', async () => {
    if (clock > 30000) throw new Error('http_401_401');
    return read();
  }, () => clock, delay, () => {}), /http_401/);
});

test('the optional first status read still requires an owned paid ledger and never submits a second charge', async t => {
  const before = process.env.CHECKOUT_AWAIT_POSTING;
  t.after(() => {
    if (before === undefined) delete process.env.CHECKOUT_AWAIT_POSTING;
    else process.env.CHECKOUT_AWAIT_POSTING = before;
  });
  process.env.CHECKOUT_AWAIT_POSTING = 'true';
  const requests = [];
  let captured = 0;
  const send = mockPayment('PENDING');
  await payBound(async (label, path, method, key, body) => {
    requests.push([label, path]);
    if (requests.length === 2) return null;
    return send(label, path, method, key, body);
  }, '11', '88', () => captured++);
  assert.equal(captured, 1);
  assert.deepEqual(requests, [
    ['pay', '/api/orders/11/pay-confirmed?receiptVersion=2'],
    ['payment_lookup', '/api/orders/11/payment?awaitPosting=true'],
    ['payment_lookup', '/api/orders/11/payment'],
  ]);
  await assert.rejects(payBound(mockPayment('PENDING', { payment_lookup: { orderId: '22' } }),
    '11', '88', () => {}), /ledger/);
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
