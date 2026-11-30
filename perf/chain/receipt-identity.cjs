const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { writeFileSync } = require('node:fs');
const { freemem } = require('node:os');
const { join } = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');
const { stockActivity, credential, gatewayRequest, query, redisStock, closeClients } = require('./capacity.cjs');

const stock = 4;
const shared = 'retry-' + randomUUID();
const next = 'again-' + randomUUID();
const users = [87981001, 87981002];
const floor = Math.max(4.5, Number(process.env.BENCH_FREE_GIB || 4.5));
let minimum = Infinity;

function guard() {
  minimum = Math.min(minimum, freemem() / 2 ** 30);
  assert.ok(minimum >= floor + 0.25, 'Training memory reserve reached');
}

async function until(read, matches) {
  const stop = Date.now() + 25000;
  do {
    guard();
    const value = await read();
    if (matches(value)) return value;
    await delay(150);
  } while (Date.now() < stop);
  throw new Error('Timed out waiting for receipt or settlement');
}

async function main() {
  guard();
  const activity = await stockActivity(stock);
  assert.match(activity, /^\d+$/);
  const call = async (user, path, method, key) => {
    guard();
    const response = await gatewayRequest(path, credential(user), method, key);
    return { http: response.http, code: response.json?.code, data: response.json?.data };
  };
  const buy = (user, key) => call(user, '/api/seckill/' + activity + '/buy', 'POST', key);
  const receipt = (user, key) => call(user, '/api/seckill/' + activity + '/receipt', 'GET', key);
  const ok = r => r.http === 200 && r.code === 0;
  const accepted = async (user, key) => {
    const r = await until(() => buy(user, key), v => ![429, 503, 2006].includes(v.code));
    assert.ok(ok(r));
    assert.match(r.data, /^\d+$/);
    return r.data;
  };
  const concurrent = await Promise.all(Array.from({ length: 4 }, () => buy(users[0], shared)));
  const acknowledged = concurrent.filter(ok);
  assert.ok(acknowledged.length >= 2);
  const first = await receipt(users[0], shared);
  assert.ok(ok(first));
  assert.match(first.data, /^\d+$/);
  assert.ok(acknowledged.every(reply => reply.data === first.data));
  const unknown = await receipt(users[1], shared);
  assert.ok(ok(unknown) && unknown.data == null);
  const other = await accepted(users[1], shared);
  assert.notEqual(other, first.data);
  const route = '/api/orders/' + first.data;
  await until(() => call(users[0], route, 'GET'), r => ok(r) && r.data.orderId === first.data);
  assert.ok(ok(await call(users[0], route + '/cancel', 'POST')));
  await until(() => query("SELECT stock_restored FROM mall_order.seckill_order WHERE order_id='" + first.data + "'"), v => v === '1');
  const retained = await accepted(users[0], shared);
  assert.equal(retained, first.data);
  const repurchase = await accepted(users[0], next);
  assert.equal(new Set([first.data, other, repurchase]).size, 3);
  assert.equal((await receipt(users[1], shared)).data, other);
  const totals = await until(() => query('SELECT (SELECT COUNT(*) FROM mall_seckill.seckill_admission_receipt WHERE activity_id=' + activity
    + '), (SELECT COUNT(*) FROM mall_seckill.seckill_admission_receipt WHERE active AND activity_id=' + activity
    + '), (SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id=' + activity
    + '), sold_count,(SELECT remaining FROM mall_seckill.seckill_admission_inventory WHERE activity_id=' + activity
    + ') FROM mall_seckill.seckill_activity WHERE id=' + activity), s => s === '3\t2\t3\t2\t2');
  const buckets = await redisStock(activity);
  assert.equal(buckets.length, 16);
  assert.equal(buckets.reduce((a, b) => a + b, 0), 2);
  const proof = { finishedAt: new Date().toISOString(), activity, users, stock,
    idempotencyKeys: { sharedAcrossUsers: shared, repurchase: next },
    simultaneousAttemptsForFirstBuyer: concurrent.length, concurrentSuccesses: acknowledged.length,
    concurrentCodes: concurrent.map(r => [r.http, r.code]), first: first.data, otherUserSameKey: other,
    originalAfterCancellation: retained, newKeyAfterCancellation: repurchase, crossUserReadBeforePurchase: unknown.data ?? null,
    counts: Object.fromEntries(['receipts', 'activeReceipts', 'orders', 'sold', 'remaining']
      .map((key, i) => [key, Number(totals.split('\t')[i])])),
    buckets, minimumAvailableGiB: +minimum.toFixed(2), passed: true };
  writeFileSync(join(__dirname, 'receipt-identity-results.json'), JSON.stringify(proof, null, 2) + '\n');
  console.log(JSON.stringify(proof));
}

main().catch(error => { console.error(error.message); process.exitCode = 1; }).finally(closeClients);
