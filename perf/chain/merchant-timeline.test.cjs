const assert = require('node:assert/strict');
const { test } = require('node:test');
const { summarize } = require('./merchant-timeline.cjs');

function sample() {
  return [0, 1, 8, 8, 1, 0].map((limit, sequence) => ({
    limit, sequence, captureLingerMs: 0, paid: 24, splits: 0, bulkSql: limit === 8,
    bulkBatches: limit === 8 ? 6 : 0, bulkOrders: limit === 8 ? 24 : 0,
    merchantTransactions: limit === 0 ? -1 : limit === 1 ? 24 : 6,
    waves: Array.from({ length: 6 }, (_, i) => ({
      firstUser: 9810000 + sequence * 100 + (i + 1) * 4,
      receiptMicros: [5000, 5000, 5000, 5000], finalReceiptMicros: 5003,
      finalPostingMicros: limit ? 30003 : null, verifiedMicros: 32004, verificationQueryMicros: 2000,
      startSkewMicros: 3, pendingAtReceipt: limit ? 4 : 0,
      timeline: limit ? [0, 1, 2, 3].map(ordinal => ({
        ordinal, requestOffsetNs: ordinal * 1000, captureToEnqueueNs: 4000000, dispatchQueueNs: 1000000,
        sendToListenerNs: 10000000, listenerToPostNs: 1000000, transactionBeginNs: 3000000,
        transactionBodyNs: 5000000, commitReturnNs: 6000000, requestToPostNs: 30000000,
        sendCallNs: 400000, sendToAckNs: ordinal ? 9000000 : 30000000,
        ackRelativeToListenerNs: ordinal ? -1000000 : 20000000, postRelativeToReplyNs: 25000000,
      })) : [],
    })),
  }));
}

test('reconciles every order without adding ACK or database polling to the path', () => {
  const [sync, single, bulk] = summarize(sample());
  assert.equal(sync.paid, 48);
  assert.equal(single.callback_after_listener, 12);
  assert.equal(single.request_to_post.mean_ms, 30);
  assert.equal(single.post_after_last_reply.p50_ms, 25);
  assert.equal(single.phases.sendToListenerNs.mean_ms, 10);
  assert.equal(single.last_posting_phases.commitReturnNs.samples, 12);
  assert.equal(single.overlapping_observations.sendToAckNs.mean_ms, 14.25);
  assert.equal(bulk.transactions, 12);
  assert.equal(bulk.bulk_orders, 48);
});

test('rejects missing observations, inconsistent timing, synthetic zeroes and mixed configurations', () => {
  for (const change of [
    (arm, w, row) => { delete row.commitReturnNs; },
    (arm, w, row) => { row.requestToPostNs++; },
    (arm, w, row) => { row.ackRelativeToListenerNs = 0; },
    (arm, w) => { w.timeline.pop(); },
    (arm, w) => { w.finalPostingMicros = 1234; },
    (arm, w) => { w.receiptMicros[0] = 0; },
    (arm, w) => { w.verifiedMicros = 30002; },
    (arm, w) => { w.firstUser = 0; },
    arm => { arm.bulkOrders--; },
    arm => { arm.splits++; },
    arm => { arm.captureLingerMs = 1; },
  ]) {
    const input = sample();
    const w = input[2].waves[0];
    change(input[2], w, w.timeline[0]);
    assert.throws(() => summarize(input));
  }
});
