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
