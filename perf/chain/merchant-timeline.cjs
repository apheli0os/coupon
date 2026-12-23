const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');

const path = ['captureToEnqueueNs', 'dispatchQueueNs', 'sendToListenerNs', 'listenerToPostNs',
  'transactionBeginNs', 'transactionBodyNs', 'commitReturnNs'];
const overlays = ['sendCallNs', 'sendToAckNs', 'ackRelativeToListenerNs', 'postRelativeToReplyNs'];
const us = ns => Math.floor(ns / 1000);
const count = value => Number.isSafeInteger(value) && value >= 0;
const total = values => values.reduce((a, b) => a + b, 0);

function latency(values) {
  assert.ok(values.length && values.every(Number.isSafeInteger), 'Missing timing samples');
  const sorted = values.slice().sort((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  const median = sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
  return { samples: sorted.length, mean_ms: total(sorted) / sorted.length / 1e6, p50_ms: median / 1e6,
    p95_ms: sorted[Math.ceil(.95 * sorted.length) - 1] / 1e6 };
}

function stageSummary(samples, fields) {
  return Object.fromEntries(fields.map(name => [name, latency(samples.map(row => row[name]))]));
}

function checkWave(wave, mode, first) {
  assert.equal(wave.firstUser, first);
  assert.equal(wave.receiptMicros.length, 4);
  assert.ok(wave.receiptMicros.every(count));
  assert.ok([wave.verifiedMicros, wave.finalReceiptMicros, wave.verificationQueryMicros, wave.startSkewMicros].every(count));
  assert.ok(wave.verifiedMicros >= wave.finalReceiptMicros + wave.verificationQueryMicros);
  assert.equal(wave.pendingAtReceipt, mode === 0 ? 0 : 4);
  assert.ok(Array.isArray(wave.timeline) && wave.timeline.length === wave.pendingAtReceipt);
  if (!mode) {
    assert.equal(wave.finalPostingMicros, null);
    return;
  }
  let latest = -1, lastReply = -1, skew = 0;
  for (const [i, row] of wave.timeline.entries()) {
    assert.equal(row.ordinal, i);
    assert.ok([...path, 'requestOffsetNs', 'requestToPostNs', 'sendCallNs', 'sendToAckNs'].every(k => count(row[k])));
    assert.ok(row.sendToAckNs >= row.sendCallNs);
    assert.equal(row.ackRelativeToListenerNs, row.sendToAckNs - row.sendToListenerNs);
    assert.equal(total(path.map(k => row[k])), row.requestToPostNs, 'Critical path must reconcile');
    const reply = row.requestToPostNs - row.postRelativeToReplyNs;
    assert.ok(count(reply) && reply >= row.captureToEnqueueNs);
    assert.equal(us(reply), wave.receiptMicros[i]);
    lastReply = Math.max(lastReply, row.requestOffsetNs + reply);
    latest = Math.max(latest, row.requestOffsetNs + row.requestToPostNs);
    skew = Math.max(skew, row.requestOffsetNs);
  }
  assert.equal(us(latest), wave.finalPostingMicros);
  assert.equal(us(lastReply), wave.finalReceiptMicros);
  assert.equal(us(skew), wave.startSkewMicros);
  assert.ok(wave.verifiedMicros >= wave.finalPostingMicros + wave.verificationQueryMicros);
}

function summarize(arms) {
  assert.deepEqual(arms.map(arm => arm.limit), [0, 1, 8, 8, 1, 0]);
  const linger = arms[0].captureLingerMs;
  assert.ok(Number.isSafeInteger(linger) && linger >= -1);
  for (const [sequence, arm] of arms.entries()) {
    assert.equal(arm.sequence, sequence);
    assert.equal(arm.captureLingerMs, linger);
    assert.equal(arm.paid, 24);
    assert.equal(arm.splits, 0, 'Fallback invalidates timing attribution');
    assert.equal(arm.waves.length, 6);
    assert.ok(count(arm.bulkBatches) && count(arm.bulkOrders));
    assert.equal(typeof arm.bulkSql, 'boolean');
    if (arm.limit <= 1) assert.equal(arm.bulkSql, false);
    if (!arm.bulkSql) assert.equal(arm.bulkBatches, 0);
    assert.ok(2 * arm.bulkBatches <= arm.bulkOrders && arm.bulkOrders <= arm.limit * arm.bulkBatches);
    if (arm.limit === 0) {
      assert.equal(arm.merchantTransactions, -1);
    } else {
      assert.ok(count(arm.merchantTransactions) && arm.merchantTransactions >= Math.ceil(arm.paid / arm.limit));
      assert.ok(arm.merchantTransactions <= arm.paid);
      if (arm.bulkSql) assert.equal(arm.merchantTransactions, arm.bulkBatches + arm.paid - arm.bulkOrders,
        'Unverified bulk fallback');
    }
    arm.waves.forEach((wave, i) => checkWave(wave, arm.limit, 9810000 + sequence * 100 + (i + 1) * 4));
  }
  assert.equal(arms[2].bulkSql, arms[3].bulkSql);
  return [0, 1, 8].map(limit => {
    const group = arms.filter(arm => arm.limit === limit);
    const waves = group.flatMap(arm => arm.waves);
    const entries = waves.flatMap(wave => wave.timeline);
    const base = { limit, capture_linger_override_ms: linger, bulk_sql: group[0].bulkSql,
      bulk_orders: total(group.map(arm => arm.bulkOrders)), paid: total(group.map(arm => arm.paid)),
      receipt: latency(waves.flatMap(w => w.receiptMicros.map(n => n * 1000))),
      verification_query: latency(waves.map(w => w.verificationQueryMicros * 1000)) };
    if (!limit) return base;
    const lastPosted = waves.map(w => w.timeline.reduce((a, b) =>
      b.requestOffsetNs + b.requestToPostNs > a.requestOffsetNs + a.requestToPostNs ? b : a));
    return { ...base, transactions: total(group.map(arm => arm.merchantTransactions)),
      post_after_last_reply: latency(waves.map(w => (w.finalPostingMicros - w.finalReceiptMicros) * 1000)),
      request_to_post: latency(entries.map(row => row.requestToPostNs)),
      phases: stageSummary(entries, path), last_posting_phases: stageSummary(lastPosted, path),
      overlapping_observations: stageSummary(entries, overlays),
      callback_after_listener: entries.filter(row => row.ackRelativeToListenerNs > 0).length };
  });
}

if (require.main === module) {
  if (process.argv.length !== 3) throw new Error('Supply merchant-timeline.json');
  console.log(JSON.stringify(summarize(JSON.parse(readFileSync(process.argv[2], 'utf8'))), null, 2));
}
module.exports = { summarize };
