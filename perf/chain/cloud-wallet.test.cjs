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
