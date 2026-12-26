const test = require('node:test');
const assert = require('node:assert/strict');
const { drive, receiptId, validate } = require('./cloud-claims.cjs');

const accepted = user => ({ claimId: String(user), userCouponId: String(user), state: 'PENDING' });
const first = 800000000;

test('only fixed cohorts with bounded arrivals are allowed', () => {
  for (const invalid of [[0, 25, 30], [first, 2500, 30], [first, 10, 90]]) {
    assert.throws(() => validate(...invalid));
  }
  assert.throws(() => receiptId({ ...accepted(first), userCouponId: '123' }));
  assert.throws(() => receiptId({ ...accepted(first), state: 'OTHER' }));
});

test('independent arrivals use one key per buyer and no polling or payment', async () => {
  let clock = 0;
  const row = await drive(first, 10, 15, '123', async (buyer, path, key) => {
    assert.equal(key, 'issue-' + buyer);
    assert.equal(path, '/api/coupon/claim/123/requests?receiptVersion=2');
    return accepted(buyer);
  }, () => clock, async delta => { clock += delta; });
  assert.equal(row.stop, '');
  assert.equal(row.samples.length, 150);
  assert.deepEqual(row.samples.map(s => s[1]), Array.from({length: 150}, (_, i) => 100 * i));
  assert.equal(new Set(row.samples.map(s => s[3])).size, 150);
});

test('driver starvation and rejected requests stop further arrivals', async () => {
  let clock = 0;
  const starved = await drive(first, 25, 30, '123', async user => accepted(user), () => clock, async () => { clock += 180; });
  assert.equal(starved.stop, 'scheduler');
  clock = 0;
  const rejected = await drive(first, 25, 30, '123', async () => { throw new Error('not_forwarded'); },
    () => clock, async delta => { clock += delta; });
  assert.equal(rejected.stop, 'request_failed');
  assert.ok(rejected.samples.length < 750);
  assert.equal(rejected.failures.not_forwarded, rejected.samples.length);
  assert.ok(rejected.samples.every(s => s[3] === null));
});
