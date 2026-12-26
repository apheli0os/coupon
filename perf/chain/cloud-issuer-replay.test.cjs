const test = require('node:test');
const assert = require('node:assert/strict');
const { replay } = require('./cloud-issuer-replay.cjs');

const rows = Array.from({ length: 8 }, (_, i) => [800000000 + i, String(500 + i)]);
const send = async (user, path, method, key) => {
  assert.equal(key, 'issue-' + user);
  assert.equal(path, '/api/coupon/claim/99/' + (method === 'GET' ? 'receipt' : 'requests') + '?receiptVersion=2');
  const id = rows[user - 800000000][1];
  return { state: 'DELIVERED', claimId: id, userCouponId: id };
};

test('same-key replay requires the original wallet and rejects missing buyers', async () => {
  assert.deepEqual(await replay('99', rows, send, false), { matched: 8 });
  await assert.rejects(replay('99', rows.slice(1), send, false), /invalid_replay/);
  await assert.rejects(replay('99', rows, async () => ({ claimId: '999' }), false), /foreign_receipt/);
});

test('observer reports interruptions without retrying a write or accepting a foreign receipt', async () => {
  let clock = 0;
  let started = false;
  const observed = await replay('99', rows, async (...args) => {
    assert.equal(args[2], 'GET');
    if (started && clock === 400) throw new Error('network');
    return send(...args);
  }, true, () => { started = true; }, async ms => { clock += ms; }, () => clock);
  assert.equal(observed.failures, 1);
  assert.equal(observed.consecutive, 147);
  assert.equal(observed.max_gap_ms, 400);
  assert.equal(observed.elapsed_ms, 30000);
});
