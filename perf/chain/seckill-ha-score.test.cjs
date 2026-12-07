const assert = require('node:assert/strict');
const { test } = require('node:test');
const { durable, loadRows, scoreRecovery, scoreWindow, summarizeFault, stockCheck, reconcileFirstPurchases } = require('./seckill-ha-score.cjs');

const accepted = { http: 200, code: 0, data: { state: 'DURABLY_ACCEPTED', orderId: '1938475612345678901' } };

function arrivals(fault, end, mutate = () => {}) {
  const rows = [];
  for (let at = fault - 17000; at < end; at += 250) {
    for (const operation of ['receipt', 'buy']) {
      const row = { plan: { at, operation, expectedOrder: accepted.data.orderId },
        send: { at: at + 1 }, reply: { at: at + 35, response: accepted }, visible: { at: at + 380, order: accepted.data.orderId } };
      mutate(row);
      rows.push(row);
    }
  }
  return rows;
}

test('v2 durable acknowledgment requires precise string identity and the complete status contract', () => {
  assert.ok(durable(accepted));
  for (const [http, code, state, orderId] of [
    [202, 0, 'DURABLY_ACCEPTED', accepted.data.orderId],
    [200, 0, 'PROVISIONAL', accepted.data.orderId],
    [200, 0, 'DURABLY_ACCEPTED', 123],
    [200, 0, 'DURABLY_ACCEPTED', Number(accepted.data.orderId)],
    [200, 99, 'DURABLY_ACCEPTED', accepted.data.orderId]
  ]) assert.equal(durable({ http, code, data: { state, orderId } }), false);
});

test('recovery starts at the first three passing windows, including every arrival', () => {
  const fault = 20000;
  const end = 60000;
  const rows = arrivals(fault, end, row => {
    if (row.plan.at >= fault && row.plan.at < fault + 3250) delete row.reply;
  });
  const result = scoreRecovery(rows, fault, end, 4);
  assert.equal(result.buy.firstQualifyingMs, 3250);
  assert.equal(result.receipt.firstQualifyingMs, 3250);
  assert.equal(result.buy.passed, true);
  assert.equal(result.receipt.passed, true);
  assert.equal(result.buy.qualifyingWindows.length, 3);
});

test('a hole, a missing window, a wrong receipt, and absent order samples remain failures', () => {
  const fault = 20000;
  const end = 40000;
  const rows = arrivals(fault, end, row => {
    if (row.plan.at === fault) delete row.send;
    if (row.plan.at === fault + 15000) {
      if (row.plan.operation === 'buy') delete row.visible;
      else row.reply = { at: row.plan.at + 12, response: { ...accepted, data: { ...accepted.data, orderId: '1' } } };
    }
  }).filter(r => !(r.plan.at >= fault + 5000 && r.plan.at < fault + 10000));
  assert.equal(scoreWindow(rows, 'buy', fault, 4).sent, 19);
  assert.equal(scoreWindow(rows, 'buy', fault + 5000, 4).planned, 0);
  assert.equal(scoreWindow(rows, 'buy', fault + 15000, 4).passed, false);
  assert.equal(scoreWindow(rows, 'receipt', fault + 15000, 4).passed, false);
  assert.equal(scoreRecovery(rows, fault, end, 4).receipt.firstQualifyingMs, null);
  assert.equal(scoreRecovery(rows, fault, end, 4).buy.firstQualifyingMs, null);
});

test('the client journal rejects unsampled attempts, misattribution and duplicate observations', () => {
  const row = { lane: 'load', attempt: 1, activity: '2', key: 'one', target: 'B', user: 55, operation: 'buy' };
  const plan = { ...row, kind: 'plan', at: 1 };
  const send = { ...row, kind: 'send', at: 2 };
  const reply = { ...row, kind: 'reply', at: 3, response: accepted };
  assert.equal(loadRows([plan, send, reply]).length, 1);
  assert.throws(() => loadRows([plan, send]), /Missing terminal observation/);
  assert.throws(() => loadRows([plan, send, { ...reply, user: 56 }]));
  assert.throws(() => loadRows([plan, send, reply, reply]), /duplicate observation/);
  assert.equal(loadRows([plan, { ...row, kind: 'hole', at: 9 }])[0].hole.at, 9);
  for (const lane of ['ack-before-fault', 'pre-retry-buy', 'replacement-instance', 'other-buy-lane']) {
    const controlPlan = { ...plan, lane };
    const controlSend = { ...send, lane };
    assert.throws(() => loadRows([controlPlan, controlSend]), /Missing terminal observation/);
    assert.deepEqual(loadRows([controlPlan, controlSend, { ...reply, lane }]), []);
    assert.deepEqual(loadRows([controlPlan, { ...row, lane, kind: 'hole', at: 9 }]), []);
  }
});

test('the baseline leaves a full visibility budget and the crossing band retains every buy', () => {
  const fault = 20000;
  const rows = arrivals(fault, 48000, row => {
    if (row.plan.operation === 'buy' && row.plan.at >= fault - 2000 && row.plan.at < fault) {
      Object.assign(row.plan, { attempt: row.plan.at, user: row.plan.at, activity: '24', key: 'load-' + row.plan.at });
    }
    if (row.plan.operation === 'buy' && row.plan.at === fault - 250) {
      row.visible.at = fault + 10400;
    }
    if (row.plan.operation === 'receipt' && row.plan.at === fault) row.reply.at += 700;
  });
  const recovery = scoreRecovery(rows, fault, 48000, 4);
  assert.deepEqual(recovery.buy.baseline.map(window => window.start - fault), [-17000, -12000, -7000]);
  assert.equal(recovery.buy.baselinePassed, true);
  const crossing = rows.filter(row => row.plan.operation === 'buy' && row.plan.at >= fault - 2000 && row.plan.at < fault);
  const snapshot = { receipts: crossing.map(({ plan }) => ({ ...plan, order: accepted.data.orderId })),
    orders: crossing.map(({ plan }) => ({ activity: plan.activity, user: plan.user, order: accepted.data.orderId })) };
  crossing.forEach(({ plan, reply, visible }, index) => {
    const orderId = String(index + 1);
    reply.response = { ...accepted, data: { ...accepted.data, orderId } };
    visible.order = orderId;
    snapshot.receipts[index].order = orderId;
    snapshot.orders[index].order = orderId;
  });
  const effects = summarizeFault(rows, fault, snapshot, fault + 120000);
  assert.equal(effects.receipt.firstSuccessful.replyMs, 285);
  assert.equal(effects.crossingVisibility.length, 8);
  assert.deepEqual(effects.crossingVisibility.at(-1), { attempt: 19750, activity: '24', user: 19750, key: 'load-19750',
    order: '8', plannedMs: -250, replyMs: -215, firstVisibleMs: 10400, metVisibilityDeadline: false,
    reconciled: true, visibleWithinRecoveryBudget: true });
  assert.equal(effects.crossingVisibilityPassed, true);
  assert.equal(summarizeFault(rows, fault, snapshot, fault + 10399).crossingVisibilityPassed, false);
  assert.equal(summarizeFault(rows, fault, { ...snapshot, orders: snapshot.orders.slice(1) }, fault + 120000).crossingVisibilityPassed, false);
  delete crossing.at(-1).visible;
  assert.equal(summarizeFault(rows, fault, snapshot, fault + 120000).crossingVisibilityPassed, false);
});

test('the 99th percentile includes all 200 planned arrivals including both timeouts', () => {
  const rate = 40;
  const rows = Array.from({ length: 200 }, (_, index) => {
    const at = index * 25;
    const latency = index < 197 ? 30 : index === 197 ? 120 : 3200;
    return { plan: { at, operation: 'buy' }, send: { at: at + 1 },
      reply: { at: at + latency, ...(index < 198 ? { response: accepted } : { transport: 'TimeoutError' }) },
      visible: index < 198 ? { at: at + 50 + latency } : undefined };
  });
  const score = scoreWindow(rows, 'buy', 0, rate);
  assert.equal(score.planned, 200);
  assert.equal(score.success, 0.99);
  assert.equal(score.httpP99, 120);
  assert.equal(score.visibleP99, 170);
  assert.equal(score.passed, false);
  delete rows[197].reply;
  const failed = scoreWindow(rows, 'buy', 0, rate);
  assert.equal(failed.httpP99, Infinity);
  assert.equal(failed.visibleP99, Infinity);
  assert.equal(JSON.parse(JSON.stringify(failed)).httpP99, null);
});

test('a send jittered by 15 ms across the window right edge is still scheduled on time', () => {
  const rate = 40;
  const rows = Array.from({ length: 200 }, (_, index) => {
    const at = index * 25 + 20;
    return { plan: { at, operation: 'buy' }, send: { at: at + 15 },
      reply: { at: at + 30, response: accepted }, visible: { at: at + 90 } };
  });
  assert.equal(rows.at(-1).send.at, 5010);
  assert.equal(scoreWindow(rows, 'buy', 0, rate, 25).passed, true);
  rows.at(-1).send.at += 10;
  assert.equal(scoreWindow(rows, 'buy', 0, rate, 25).sent, 199);
});

test('a later collapse fails the recovery even after the first three windows pass', () => {
  const fault = 20000;
  const end = 60000;
  const rows = arrivals(fault, end, row => {
    if (row.plan.at >= fault + 20000 && row.plan.at < fault + 25000) delete row.reply;
  });
  const score = scoreRecovery(rows, fault, end, 4);
  for (const operation of ['buy', 'receipt']) {
    assert.equal(score[operation].firstQualifyingMs, 0);
    assert.equal(score[operation].postRecoveryFailedWindows, 1);
    assert.equal(score[operation].passed, false);
  }
});

test('three passing windows beginning exactly at either RTO threshold qualify', () => {
  const fault = 20000;
  const end = 70000;
  const rows = arrivals(fault, end, row => {
    const threshold = row.plan.operation === 'buy' ? 30000 : 10000;
    if (row.plan.at >= fault && row.plan.at < fault + threshold) delete row.reply;
  });
  const score = scoreRecovery(rows, fault, end, 4);
  for (const operation of ['buy', 'receipt']) {
    assert.equal(score[operation].firstQualifyingMs, score[operation].thresholdMs);
    assert.equal(score[operation].passed, true);
  }
});

test('an ordinary-stock order cannot satisfy flash-sale stock and receipt reconciliation', () => {
  const activity = '11', order = accepted.data.orderId;
  const activities = [{ id: activity, name: 'load', stock: 2 }];
  const snapshot = { receipts: [{ activity, user: 53, order, key: 'key', active: 1, pending: 0,
    payload: [order, '53', activity, '1', 'true', '-1', 'W2-load'] }],
  orders: [{ activity, user: 53, order, quantity: 1, bucket: -1, state: 0, product: 'W2-load', amount: '1.00' }],
  stock: [{ activity, total: 2, remaining: 1, frozen: 0, sold: 1, allocation: 2, available: 0, verified: 1, contributions: 1 }] };
  assert.doesNotThrow(() => stockCheck(snapshot, activities));
  assert.throws(() => stockCheck({ ...snapshot, orders: [{ ...snapshot.orders[0], bucket: -2 }] }, activities));
  assert.throws(() => stockCheck({ ...snapshot, orders: [{ ...snapshot.orders[0], user: 94 }] }, activities));
  assert.throws(() => stockCheck({ ...snapshot, orders: [] }, activities), /Committed receipts without orders/);
  assert.throws(() => stockCheck({ ...snapshot, receipts: [...snapshot.receipts, snapshot.receipts[0]] }, activities), /Duplicate receipt/);
});

test('the pre-commit retry ACK is counted once and must match the authoritative order', () => {
  const receipt = { activity: '11', user: 53, key: 'retry', order: accepted.data.orderId };
  const first = { ...receipt, lane: 'pre-before-fault', operation: 'buy', kind: 'reply', at: 1, transport: 'TimeoutError' };
  const retry = { ...first, lane: 'pre-retry-buy', at: 2, transport: undefined, response: accepted };
  const snapshot = { receipts: [receipt] };
  const tallies = reconcileFirstPurchases([first, retry], snapshot);
  assert.equal(tallies.acknowledged + tallies.unknownCommitted.length + tallies.retriedAcknowledged, snapshot.receipts.length);
  assert.equal(tallies.retriedAcknowledged, 1);
  assert.deepEqual(tallies.retriedAcknowledgedOrders, [receipt]);
  const provisional = { ...first, response: { http: 202, code: 0, data: { state: 'PROVISIONAL' } } };
  assert.throws(() => reconcileFirstPurchases([provisional, retry], snapshot), /malformed v2 receipt/);
  assert.throws(() => reconcileFirstPurchases([first, retry], { receipts: [{ ...receipt, order: '1' }] }), /retry ACK does not match SQL/);
  assert.throws(() => reconcileFirstPurchases([retry], snapshot), /without an independent/);
});

test('the buyer join independently enforces activity, owner, key and exact ACK identity', () => {
  const receipt = { activity: '11', user: 53, key: 'key', order: accepted.data.orderId };
  const reply = { lane: 'load', operation: 'buy', kind: 'reply', activity: '11', user: 53, key: 'key', response: accepted };
  assert.equal(reconcileFirstPurchases([reply], { receipts: [receipt] }).acknowledged, 1);
  for (const mismatch of [{ activity: '12' }, { user: 54 }, { key: 'changed' }, { order: '99' }]) {
    assert.throws(() => reconcileFirstPurchases([reply], { receipts: [{ ...receipt, ...mismatch }] }), /Client ACK does not match SQL/);
  }
  const unknown = { ...reply, response: undefined, transport: 'ECONNRESET' };
  assert.equal(reconcileFirstPurchases([unknown], { receipts: [receipt] }).unknownCommitted[0].order, receipt.order);
  assert.equal(reconcileFirstPurchases([unknown], { receipts: [] }).noReceipt.length, 1);
  assert.throws(() => reconcileFirstPurchases([{ ...reply, response: { ...accepted, data: { ...accepted.data, orderId: Number(receipt.order) } } }],
    { receipts: [receipt] }), /malformed v2 receipt/);
});
