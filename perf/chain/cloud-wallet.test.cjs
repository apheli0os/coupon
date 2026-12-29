const test = require('node:test');
const assert = require('node:assert/strict');
const { choose, validate } = require('./cloud-wallet.cjs');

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
    const result = await checkout(buyer, send, { template:'8', activity:'9' }, 'original', arm, bind, capture);
    assert.equal(result, 'PENDING');
    assert.deepEqual(calls, ['claim', 'buy', 'result', 'expedite', 'quote', 'bind', 'pay']);
    assert.equal(summarizeArm(arm).forwarded, snapshot ? 1 : 0);
    assert.equal(arm.expedited, 1);
  }
});
