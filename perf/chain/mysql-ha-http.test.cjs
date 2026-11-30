const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { fixtures, businessResponse, orderSchema, verifyBusiness } = require('./mysql-ha-http.cjs');

test('does not count a gateway fallback, business refusal or malformed HTTP 200 as a write', () => {
  assert.throws(() => businessResponse('POST', 503, { code: 0 }));
  assert.throws(() => businessResponse('POST', 200, { code: 500, data: null }));
  assert.throws(() => businessResponse('POST', 200, {}));
  assert.equal(businessResponse('POST', 200, { code: 0, data: null }), null);
});

test('builds only the order tables from the repository schema', () => {
  const ddl = orderSchema(fs.readFileSync(path.resolve(__dirname, '../../sql/init.sql'), 'utf8'));
  assert.doesNotMatch(ddl, /mall_(?:coupon|seckill)\.|INSERT INTO|DROP TABLE/);
  assert.match(ddl, /PRIMARY KEY \(user_id, order_id\)/);
  assert.throws(() => orderSchema(ddl.replace('mall_order.seckill_order (', 'mall_order.missing (')));
});

test('requires the same owner, settled amount and order on both HTTP reads', () => {
  const fixture = fixtures[2];
  const order = { orderId: fixture.id, userId: '734121', status: '1', payTime: '2030-01-01', totalAmount: '37.45' };
  const ledger = { orderId: fixture.id, capturedAmount: '37.45', refundedAmount: '0.00', state: 'PAID',
    reason: 'SETTLED', paidAt: '2030-01-01' };
  verifyBusiness(order, ledger, fixture);
  for (const bad of [{ orderId: 'other' }, { userId: 1 }, { status: 0 }, { payTime: null }, { totalAmount: 0 }]) {
    assert.throws(() => verifyBusiness({ ...order, ...bad }, ledger, fixture));
  }
  for (const bad of [{ orderId: 'other' }, { state: 'REFUNDED' }, { reason: 'ORDER_CLOSED' },
    { capturedAmount: 4 }, { refundedAmount: null }, { refundedAmount: 1 }, { paidAt: null }]) {
    assert.throws(() => verifyBusiness(order, { ...ledger, ...bad }, fixture));
  }
});
