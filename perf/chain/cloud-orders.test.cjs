const test = require('node:test');
const assert = require('node:assert/strict');
const { validate, settle } = require('./cloud-orders.cjs');

test('direct orders are bounded and never accept general destinations', async () => {
  validate(560000000, 40, 20, 'create');
  validate(560000000, 80, 20, 'plain');
  assert.throws(() => validate(560000000, 640, 60, 'plain'));
  assert.throws(() => validate(560000000, 40, 20, 'other'));
  assert.throws(() => validate(1, 40, 20, 'plain'));
  await assert.rejects(settle([[560000000, '21?a=3']]), /invalid_id/);
});

test('order recovery reads the original identity without a second purchase', async () => {
  const { recoverReceipt } = require('./cloud-orders.cjs');
  const previous = process.env.JWT_SECRET;
  process.env.JWT_SECRET = require('node:crypto').randomBytes(48).toString('hex');
  try {
    let attempts = 0;
    const send = async (_, path, method, key) => {
      assert.equal(method, 'GET');
      assert.equal(key, 'plain-12-560000000');
      assert.equal(path, '/api/seckill/12/receipt?receiptVersion=2');
      if (++attempts === 1) return { state: 'PENDING_CONFIRMATION' };
      return { state: 'KAFKA_DURABLE_ACCEPTED', orderId: '111', protocolVersion: 'redis-kafka-durable-v1',
        partition: 1, offset: '55', allocationToken: '1:2:1' };
    };
    const row = await recoverReceipt('12', 560000000, send, async () => {});
    assert.deepEqual(row, [560000000, '111', 1, '55', '1:2:1']);
    await assert.rejects(recoverReceipt('12', 560000000, async () => ({}), async () => {}));
  } finally {
    if (previous === undefined) delete process.env.JWT_SECRET;
    else process.env.JWT_SECRET = previous;
  }
});

test('the cancellation drill cannot address its paid buyer or an arbitrary path', async () => {
  const { cancelLifecycle } = require('./cloud-orders.cjs');
  const previous = process.env.JWT_SECRET;
  process.env.JWT_SECRET = require('node:crypto').randomBytes(48).toString('hex');
  try {
    let calls = 0;
    const send = async (_, path, method) => {
      assert.equal(path, '/api/orders/72/cancel');
      assert.equal(method, 'POST');
      calls++;
    };
    assert.equal(await cancelLifecycle(589000000, '72', send), true);
    await assert.rejects(cancelLifecycle(589000002, '72', send), /invalid_cancel/);
    await assert.rejects(cancelLifecycle(589000001, '7/2', send), /invalid_cancel/);
    assert.equal(calls, 1);
  } finally {
    if (previous === undefined) delete process.env.JWT_SECRET;
    else process.env.JWT_SECRET = previous;
  }
});
