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
