const test = require('node:test');
const assert = require('node:assert/strict');
const { choose, validate, observeThrottle } = require('./cloud-wallet.cjs');

test('only the exact owned coupon and agreed amount reach binding', () => {
  const item = { userCouponId: '321', discountAmount: '0.10', payAmount: '0.90' };
  const quote = { availableCoupons: [item], unavailableCoupons: [] };
  choose(quote, '321');
  assert.throws(() => choose(quote, '322'));
  assert.throws(() => choose({ ...quote, availableCoupons: [item, item] }, '321'));
  assert.throws(() => choose({ ...quote, availableCoupons: [{ ...item, payAmount: '1.00' }] }, '321'));
});

test('only isolated cohorts with fixed schedules may run', () => {
  validate(570000000, 80, 20, 'stages');
  validate(570000000, 80, 20, 'existing');
  assert.throws(() => validate(530000000, 80, 20, 'existing'));
  assert.throws(() => validate(570000000, 80, 20, 'direct'));
});

test('serial comparisons retain immediate claims and balanced quote settings under a lower ceiling', () => {
  const env = { CHECKOUT_WALLET_PAIR: 'true', CHECKOUT_RECEIPT_PAIR: 'false', CHECKOUT_AWAIT_DELIVERY: 'false',
    CHECKOUT_CAPTURE_PERCENT: '100', CHECKOUT_QUOTE_CONTEXT: 'true' };
  for (const [rate, seconds] of [[1, 1], [1, 20], [3, 20], [5, 20], [200, 30], [200, 60]]) {
    validate(570000000, rate, seconds, 'instant', env);
  }
  validate(570000000, 320, 30, 'instant');
  assert.throws(() => validate(570000000, 320, 30, 'instant', env), /invalid_wallet_pair/);
  assert.throws(() => validate(570000000, 5, 20, 'existing', env), /invalid_wallet_pair/);
  for (const change of [{ CHECKOUT_RECEIPT_PAIR: 'true' }, { CHECKOUT_AWAIT_DELIVERY: 'true' },
    { CHECKOUT_CAPTURE_PERCENT: '50' }, { CHECKOUT_QUOTE_CONTEXT: 'false' }]) {
    assert.throws(() => validate(570000000, 80, 30, 'instant', { ...env, ...change }), /invalid_wallet_pair/);
  }
});

test('missing responses remain separate from completed payments and unattempted orders', () => {
  const order = { orderId: 'o', partition: 2, offset: 3, allocationToken: '1:2:3' };
  const state = { user: 1, order, coupon: 'c', attempted: true };
  const { receipts, unconfirmed } = require('./cloud-wallet.cjs').evidence([
    { user: 3 }, state, { ...state, user: 2, captured: true },
  ]);
  assert.deepEqual(unconfirmed, [[1, 'o', 'c']]);
  assert.deepEqual(receipts, [[2, 'o', 'c', 2, '3', '1:2:3']]);
});

test('immediate checkout joins the same signed order, accelerates once and only forwards the intended context', async () => {
  const { checkout, quoteArm, summarizeArm } = require('./cloud-wallet.cjs');
  validate(570000000, 1000, 60, 'instant');
  validate(570000000, 1, 20, 'instant');
  validate(570000000, 3, 20, 'instant');
  assert.throws(() => validate(570000000, 3, 60, 'instant'));
  assert.throws(() => validate(570000000, 1001, 60, 'instant'));
  assert.deepEqual([0, 1, 2, 3].map(quoteArm), ['snapshot', 'lookup', 'lookup', 'snapshot']);
  for (const snapshot of [true, false]) {
    const arm = { snapshot, ready: [], quote: [], bind: [], pay: [], buyer: [], forwarded: 0, expedited: 0, throttled: 0 };
    const buyer = { user: 42 };
    const calls = [];
    const send = async (name, url, method, key, payload) => {
      calls.push(name);
      if (name === 'claim') return { claimId: '61', userCouponId: '61', state: 'PENDING' };
      if (name === 'buy') return { orderId: '23', protocolVersion: 'redis-kafka-durable-v1',
        state: 'KAFKA_DURABLE_ACCEPTED', allocationToken: '1:1:1', partition: 1, offset: '2' };
      if (name === 'result') return { orderId: '23', quoteContext: 'preview' };
      if (name === 'expedite') {
        assert.equal(key, 'original');
        assert.match(url, /orderId=23&preferReceipt=true/);
        return { claimId: '61', userCouponId: '61', state: 'DELIVERED' };
      }
      assert.equal(name, 'quote');
      assert.equal(payload.quoteContext, snapshot ? 'preview' : undefined);
      return { availableCoupons: [{userCouponId: '61', payAmount: 0.9, discountAmount: 0.1}], unavailableCoupons: [] };
    };
    const bind = async b => { assert.equal(b.coupon, '61'); calls.push('bind'); };
    const capture = async b => { assert.equal(b.order.orderId, '23'); calls.push('pay'); return 'PENDING'; };
    const receipts = { claim: { PENDING: 0, DELIVERED: 0 }, expedite: { PENDING: 0, DELIVERED: 0 } };
    const result = await checkout(buyer, send, { template:'8', activity:'9' }, 'original', arm, bind, capture,
      undefined, receipts);
    assert.equal(result, 'PENDING');
    assert.deepEqual(receipts, { claim: { PENDING: 1, DELIVERED: 0 }, expedite: { PENDING: 0, DELIVERED: 1 } });
    assert.deepEqual(calls, ['claim', 'buy', 'result', 'expedite', 'quote', 'bind', 'pay']);
    assert.equal(summarizeArm(arm).forwarded, snapshot ? 1 : 0);
    assert.equal(arm.expedited, 1);
  }
});

test('a pending expedite keeps the original read separate from delivery and does not reissue the claim', async () => {
  const { checkout } = require('./cloud-wallet.cjs');
  const arm = { snapshot: false, ready: [], quote: [], bind: [], pay: [], buyer: [], forwarded: 0, expedited: 0, throttled: 0 };
  const receipts = { claim: { PENDING: 0, DELIVERED: 0 }, expedite: { PENDING: 0, DELIVERED: 0 } };
  const labels = [];
  const send = async (label, url, method, key) => {
    labels.push(label);
    if (label === 'claim' || label === 'expedite' || label === 'receipt') {
      assert.equal(key, 'same');
      return { claimId: '61', userCouponId: '61', state: label === 'receipt' ? 'DELIVERED' : 'PENDING' };
    }
    if (label === 'buy') return { orderId: '23', protocolVersion: 'redis-kafka-durable-v1',
      state: 'KAFKA_DURABLE_ACCEPTED', allocationToken: '1:1:1', partition: 1, offset: '2' };
    if (label === 'result') return { orderId: '23' };
    return { availableCoupons: [{userCouponId: '61', payAmount: 0.9, discountAmount: 0.1}], unavailableCoupons: [] };
  };
  await checkout({ user: 42 }, send, { template: '8', activity: '9' }, 'same', arm, async () => {}, async () => 'PAID',
    undefined, receipts);
  assert.deepEqual(labels, ['claim', 'buy', 'result', 'expedite', 'receipt', 'quote']);
  assert.deepEqual(receipts, { claim: { PENDING: 1, DELIVERED: 0 }, expedite: { PENDING: 1, DELIVERED: 0 } });
});

test('an expedite refusal uses the original receipt and keeps failure counts even if enrollment stops', async () => {
  const { checkout } = require('./cloud-wallet.cjs');
  for (const problem of ['http_200_429', 'http_429_429', 'http_200_403']) {
    let lookups = 0;
    let submissions = 0;
    const stats = { snapshot: false, ready: [], quote: [], bind: [], pay: [], buyer: [], forwarded: 0,
      expedited: 0, throttled: 0 };
    const send = async (label, path, method, key) => {
      if (label === 'claim') {
        submissions++;
        return { claimId: '62', userCouponId: '62', state: 'PENDING' };
      }
      if (label === 'buy') return { orderId: '24', protocolVersion: 'redis-kafka-durable-v1',
        state: 'KAFKA_DURABLE_ACCEPTED', allocationToken: '1:2:1', partition: 1, offset: '12' };
      if (label === 'result') return { orderId: '24' };
      if (label === 'expedite') throw new Error(problem);
      assert.equal(label, 'receipt');
      assert.equal(method, 'GET');
      assert.equal(key, 'original');
      lookups++;
      throw new Error('timeout');
    };
    const denied = problem === 'http_200_403';
    await assert.rejects(checkout({user: 1}, send, {template:'11', activity:'22'}, 'original', stats),
      denied ? /http_200_403/ : /timeout/);
    assert.equal(submissions, 1);
    assert.equal(lookups, denied ? 0 : 1);
    assert.equal(stats.expedited, 1);
    assert.equal(stats.throttled, denied ? 0 : 1);
  }
});

test('layout cohorts balance both quote choices within every full partition cycle', () => {
  const { layoutQuoteArm } = require('./cloud-wallet.cjs');
  for (const count of [1, 20, 60, 100, 300, 600, 1200, 2400, 12000]) {
    const lanes = Array(8).fill(0);
    let snapshots = 0;
    for (let i = 0; i < count; i++) {
      const arm = layoutQuoteArm(i);
      assert.ok(arm === 'lookup' || arm === 'snapshot');
      snapshots += Number(arm === 'snapshot');
      lanes[i % 8] += arm === 'snapshot' ? 1 : -1;
    }
    assert.equal(snapshots, Math.ceil(count / 2));
    assert.ok(lanes.every(gap => Math.abs(gap) <= 1));
  }
});

test('both receipt policies cover both quote arms with identical counts', () => {
  const { receiptArm, quoteArm } = require('./cloud-wallet.cjs');
  for (const n of [20, 60, 100, 300, 1200, 60000]) {
    const counts = new Map();
    for (let i = 0; i < n; i++) {
      const arm = receiptArm(i) + ':' + quoteArm(i);
      counts.set(arm, (counts.get(arm) || 0) + 1);
    }
    assert.deepEqual([...counts.values()], Array(4).fill(n / 4));
  }
});

test('only the wait arm opts into a delivery notification before expediting', async () => {
  const { claim } = require('./cloud-checkout.cjs');
  const previous = process.env.CHECKOUT_AWAIT_DELIVERY;
  process.env.CHECKOUT_AWAIT_DELIVERY = 'true';
  try {
    for (const wait of [true, false]) {
      const send = async (label, url) => {
        assert.equal(label, 'claim');
        assert.equal(url.includes('&awaitDelivery=true'), wait);
        return {claimId: '83', userCouponId: '83', state: 'DELIVERED'};
      };
      assert.equal(await claim(send, '11', 81, 'original', null, async () => {}, { wait }), '83');
    }
  } finally {
    if (previous === undefined) delete process.env.CHECKOUT_AWAIT_DELIVERY;
    else process.env.CHECKOUT_AWAIT_DELIVERY = previous;
  }
});

test('attribute HTTP and application throttling to the original step without copying messages', () => {
  const totals = {};
  for (const [label, reason] of [
    ['claim', 'http_200_429'], ['claim', 'http_429_429'], ['expedite', 'http_429_invalid'],
    ['receipt', 'http_503_429'], ['pay', 'http_200_0'], ['unrecognized', 'http_200_429'],
    ['buy', 'http_200_429 other'], ['result', 'timeout'], ['apply', 'http_429_1902'],
  ]) observeThrottle(totals, label, new Error(reason));
  assert.deepEqual(totals, { claim: 2, expedite: 1, apply: 1 });
});
