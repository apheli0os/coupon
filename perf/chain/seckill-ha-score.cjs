const assert = require('node:assert/strict');

const redisConfig = { save: '300 100', appendonly: 'yes', appendfsync: 'everysec',
  'auto-aof-rewrite-min-size': '16777216', 'auto-aof-rewrite-percentage': '100' };
const windowMs = 5000;
const consecutive = 3;
const durableStockBucket = -1;
const backlogDrainMs = 120000;

function durable(response) {
  return response?.http === 200 && response.code === 0 &&
    response.data?.state === 'DURABLY_ACCEPTED' && typeof response.data.orderId === 'string' &&
    /^[1-9]\d{0,18}$/.test(response.data.orderId);
}

function p99(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  return sorted[Math.ceil(sorted.length * 0.99) - 1] ?? null;
}

function loadRows(events) {
  const rows = new Map();
  for (const event of events) {
    if (event.lane !== 'load' && event.operation !== 'buy' && !rows.has(event.attempt)) continue;
    if (event.kind === 'plan') {
      assert.ok(!rows.has(event.attempt), 'Duplicate planned attempt');
      rows.set(event.attempt, { plan: event });
      continue;
    }
    const row = rows.get(event.attempt);
    assert.ok(row && !row[event.kind], 'Missing plan or duplicate observation for ' + event.attempt);
    assert.ok(['send', 'hole', 'reply', 'visible'].includes(event.kind));
    for (const key of ['lane', 'operation', 'activity', 'user', 'key', 'target']) assert.equal(event[key], row.plan[key]);
    row[event.kind] = event;
  }
  for (const row of rows.values()) {
    assert.ok(Boolean(row.send) !== Boolean(row.hole), 'Every plan must have one send or one explicit hole');
    assert.equal(Boolean(row.reply), Boolean(row.send), 'Missing terminal observation');
    if (row.send) {
      assert.ok(row.send.at >= row.plan.at && row.reply.at >= row.send.at, 'Invalid arrival chronology');
      if (row.visible) assert.ok(row.visible.at >= row.reply.at && row.visible.order === row.reply.response?.data?.orderId);
    }
  }
  return [...rows.values()].filter(row => row.plan.lane === 'load');
}

function correctReply(row) {
  return !row.hole && !row.reply?.transport && durable(row.reply?.response) &&
    (row.plan.operation === 'buy' || row.reply.response.data.orderId === row.plan.expectedOrder);
}

function scoreWindow(rows, operation, start, rate, intervalMs = 1000 / rate) {
  const window = rows.filter(row => row.plan.operation === operation && row.plan.at >= start && row.plan.at < start + windowMs);
  const completed = window.filter(correctReply);
  const correct = completed.length;
  const planned = window.length;
  const sent = window.filter(row => !row.hole && row.send && row.send.at - row.plan.at < intervalMs).length;
  const httpP99 = p99(window.map(row => correctReply(row) ? row.reply.at - row.plan.at : Infinity));
  const visibility = operation === 'buy' ? completed.filter(row => row.visible) : [];
  const visibleP99 = operation === 'buy' ? p99(window.map(row =>
    correctReply(row) && row.visible ? row.visible.at - row.plan.at : Infinity)) : null;
  const visibleWithin2s = visibility.filter(row => row.visible.at - row.plan.at <= 2000).length;
  const success = planned ? correct / planned : 0;
  return { start, planned, sent, correct, success, httpP99, visible: visibility.length, visibleWithin2s, visibleP99,
    passed: planned === rate * 5 && sent === planned && success >= (operation === 'buy' ? 0.99 : 0.999) &&
      Number.isFinite(httpP99) && httpP99 <= 100 &&
      (operation === 'receipt' || (visibility.length === correct && Number.isFinite(visibleP99) && visibleP99 <= 2000)) };
}

function summarizeFault(rows, faultAt, snapshot, visibilityDeadline) {
  const duration = 15000;
  const band = {};
  for (const operation of ['receipt', 'buy']) {
    const selected = rows.filter(r => r.plan.operation === operation && r.plan.at >= faultAt && r.plan.at < faultAt + duration);
    const counts = {};
    for (const row of selected) {
      const label = row.hole ? 'hole' : row.reply?.transport ?? `${row.reply?.response?.http}/${row.reply?.response?.code}`;
      counts[label] = (counts[label] ?? 0) + 1;
    }
    const first = selected.filter(correctReply).sort((a, b) => a.reply.at - b.reply.at)[0];
    band[operation] = { planned: selected.length, counts,
      firstSuccessful: first ? { plannedMs: first.plan.at - faultAt, replyMs: first.reply.at - faultAt,
        plannedToReplyMs: first.reply.at - first.plan.at } : null };
  }
  const sqlReceipts = new Map(snapshot?.receipts.map(row => [receiptKey(row), row.order]));
  const sqlOrders = new Map(snapshot?.orders.map(row => [row.order, row]));
  const crossingVisibility = rows.filter(row => row.plan.operation === 'buy' &&
    row.plan.at >= faultAt - 2000 && row.plan.at < faultAt).map(({ plan, reply, visible }) => {
    const sqlOrder = sqlReceipts.get(receiptKey(plan));
    const order = reply?.response?.data?.orderId ?? sqlOrder ?? null;
    const storedOrder = sqlOrders.get(sqlOrder);
    const reconciled = Boolean(storedOrder && order === sqlOrder &&
      storedOrder.activity === plan.activity && storedOrder.user === plan.user);
    return { attempt: plan.attempt, activity: plan.activity, user: plan.user, key: plan.key, order,
      plannedMs: plan.at - faultAt, replyMs: reply ? reply.at - faultAt : null,
      firstVisibleMs: visible ? visible.at - faultAt : null,
      metVisibilityDeadline: Boolean(visible && visible.at - plan.at <= 2000),
      reconciled, visibleWithinRecoveryBudget: Boolean(order && visible?.order === order && visible.at <= visibilityDeadline) };
  });
  return { duration, ...band, crossingVisibility, crossingVisibilityPassed: crossingVisibility.length > 0 &&
    crossingVisibility.every(row => row.reconciled && row.visibleWithinRecoveryBudget) };
}

function scoreRecovery(rows, faultAt, loadEnd, rate) {
  const score = {};
  for (const [operation, thresholdMs] of [['receipt', 10000], ['buy', 30000]]) {
    const baseline = Array.from({ length: consecutive }, (_, i) =>
      scoreWindow(rows, operation, faultAt - 2000 - (consecutive - i) * windowMs, rate));
    const windows = new Map();
    for (let at = faultAt; at + windowMs <= loadEnd; at += 250) windows.set(at, scoreWindow(rows, operation, at, rate));
    const first = [...windows.keys()].find(start =>
      Array.from({ length: consecutive }, (_, i) => windows.get(start + i * windowMs)?.passed).every(Boolean));
    let postRecoveryFailedWindows = 0;
    if (first !== undefined) {
      for (let at = first + consecutive * windowMs; at + windowMs <= loadEnd; at += windowMs) {
        if (!windows.get(at).passed) postRecoveryFailedWindows++;
      }
    }
    const baselinePassed = baseline.every(row => row.passed);
    score[operation] = { baseline, baselinePassed, thresholdMs, postRecoveryFailedWindows,
      firstQualifyingMs: first === undefined ? null : first - faultAt,
      qualifyingWindows: first === undefined ? [] : Array.from({ length: consecutive }, (_, i) => windows.get(first + i * windowMs)),
      passed: baselinePassed && first !== undefined && first - faultAt <= thresholdMs && postRecoveryFailedWindows === 0,
      timeline: [...windows.values()].filter(row => (row.start - faultAt) % 1000 === 0)
        .map(row => ({ ...row, afterFaultMs: row.start - faultAt })) };
  }
  return score;
}

function crossingVisibilityDeadline(score, faultAt, streamEnd) {
  const buyRto = score.buy.firstQualifyingMs;
  return buyRto === null ? null : Math.min(faultAt + buyRto + backlogDrainMs, streamEnd);
}

function backlogScore(samples, tickets, score, faultAt, streamEnd, rate) {
  const baseline = samples.filter(p => p.at >= faultAt - 15000 && p.observedAt < faultAt && !p.error);
  const boundMs = baseline.length >= 5 ? Math.max(...baseline.map(p => p.oldestMs)) : null;
  const pendingBound = baseline.length >= 5 ? Math.max(...baseline.map(p => p.pending)) : null;
  const missingBound = baseline.length >= 5 ? Math.max(...baseline.map(p => p.missingOrders)) : null;
  const buyRto = score.buy.firstQualifyingMs;
  const deadline = crossingVisibilityDeadline(score, faultAt, streamEnd);
  const eligible = samples.findIndex((p, i) => buyRto !== null && boundMs !== null &&
    p.at >= faultAt + buyRto && samples.slice(i, i + 3).length === 3 &&
    samples.slice(i, i + 3).every((q, j, run) => !q.error && q.oldestMs <= boundMs && q.pending <= pendingBound && q.missingOrders <= missingBound &&
      q.observedAt <= deadline && (j === 0 || q.at - run[j - 1].at < 4000)) &&
    p.at + windowMs <= streamEnd && scoreWindow(tickets, 'buy', p.at, rate).passed);
  return { normalSamples: baseline.length, normalOldestBoundMs: boundMs, normalPendingBound: pendingBound,
    normalMissingOrderBound: missingBound, buyRtoMs: buyRto,
    maxPending: Math.max(0, ...samples.map(p => p.pending ?? 0)), maxOldestMs: Math.max(0, ...samples.map(p => p.oldestMs ?? 0)),
    settledAtMs: eligible < 0 ? null : samples[eligible].observedAt - faultAt,
    passed: eligible >= 0, file: 'backlog.ndjson' };
}

function stockCheck(snapshot, activities) {
  const orders = new Map();
  const keys = new Set();
  const owners = new Set();
  for (const r of snapshot.receipts) {
    const key = [r.activity, r.user, r.key].join('/');
    const owner = [r.activity, r.user].join('/');
    assert.ok(!keys.has(key) && !owners.has(owner) && !orders.has(r.order), 'Duplicate receipt, active buyer or order');
    keys.add(key);
    owners.add(owner);
    orders.set(r.order, r);
    assert.equal(r.active, 1);
    assert.equal(r.pending, 0);
    assert.deepEqual(r.payload, [r.order, String(r.user), r.activity, '1', 'true', String(durableStockBucket),
      'W2-' + activities.find(a => a.id === r.activity).name]);
  }
  for (const o of snapshot.orders) {
    const r = orders.get(o.order);
    assert.ok(r, 'Missing receipt for order ' + o.order);
    assert.deepEqual([o.activity, o.user, o.quantity, o.bucket, o.state, o.product, o.amount],
      [r.activity, r.user, 1, durableStockBucket, 0, r.payload[6], '1.00']);
    orders.delete(o.order);
  }
  assert.equal(orders.size, 0, 'Committed receipts without orders');
  assert.deepEqual(snapshot.stock.map(row => row.activity).sort(), activities.map(a => a.id).sort());
  for (const a of activities) {
    const row = snapshot.stock.find(r => r.activity === a.id);
    const accepted = snapshot.receipts.filter(r => r.activity === a.id).length;
    assert.deepEqual([row.total, row.remaining, row.frozen, row.sold, row.allocation, row.available, row.verified, row.contributions],
      [a.stock, a.stock - accepted, 0, accepted, a.stock, 0, 1, accepted]);
    assert.ok(row.remaining > 0, 'Measurement requires remaining sellable quota');
  }
}

const receiptKey = ({ activity, user, key }) => [activity, user, key].join('/');
const firstBuyLanes = ['load', 'ack-before-fault', 'lost-before-fault', 'pre-before-fault', 'fresh-candidate'];

function reconcileFirstPurchases(events, snapshot, allowedLanes = firstBuyLanes) {
  const rows = new Map(snapshot.receipts.map(r => [receiptKey(r), r]));
  assert.equal(rows.size, snapshot.receipts.length, 'Duplicate authoritative buyer and request key');
  const seen = new Set();
  const retries = new Map();
  for (const event of events) {
    if (event.lane !== 'pre-retry-buy' || event.operation !== 'buy' || event.kind !== 'reply') continue;
    const key = receiptKey(event);
    assert.ok(durable(event.response) && !retries.has(key), 'Expected one durable controlled retry for ' + key);
    retries.set(key, event);
  }
  const counts = { acknowledged: 0, unknownCommitted: [], retriedAcknowledged: 0,
    noReceipt: [], holes: 0, acknowledgedOrders: [], retriedAcknowledgedOrders: [] };
  for (const reply of events) {
    if (!allowedLanes.includes(reply.lane) || reply.operation !== 'buy') continue;
    if (reply.kind === 'hole') { counts.holes++; continue; }
    if (reply.kind !== 'reply') continue;
    const key = receiptKey(reply);
    assert.ok(!seen.has(key), 'Multiple first attempts for ' + key);
    seen.add(key);
    const receipt = rows.get(key);
    rows.delete(key);
    const acknowledged = durable(reply.response);
    if (!acknowledged) {
      assert.ok(reply.response?.http !== 202 && !['PROVISIONAL', 'DURABLY_ACCEPTED'].includes(reply.response?.data?.state),
        'Unexpected or malformed v2 receipt for ' + key);
    }
    const retry = retries.get(key);
    if (retry) {
      assert.equal(reply.lane, 'pre-before-fault');
      assert.ok(!acknowledged && retry.at >= reply.at, 'Invalid first response or retry chronology for ' + key);
      assert.equal(receipt?.order, retry.response.data.orderId, 'Client retry ACK does not match SQL for ' + key);
      counts.retriedAcknowledged++;
      counts.retriedAcknowledgedOrders.push({ activity: reply.activity, user: reply.user, key: reply.key, order: receipt.order });
      retries.delete(key);
      continue;
    }
    if (acknowledged) {
      assert.equal(receipt?.order, reply.response.data.orderId, 'Client ACK does not match SQL for ' + key);
      counts.acknowledged++;
      counts.acknowledgedOrders.push({ activity: reply.activity, user: reply.user, key: reply.key, order: receipt.order });
      continue;
    }
    const observation = reply.transport ?? [reply.response?.http, reply.response?.code];
    if (receipt) counts.unknownCommitted.push({ ...receipt, observation });
    else counts.noReceipt.push({ activity: reply.activity, user: reply.user, key: reply.key, observation });
  }
  assert.equal(retries.size, 0, 'Retry ACK without an independent first attempt');
  assert.equal(rows.size, 0, 'SQL receipts without an independent buyer attempt');
  return counts;
}

module.exports = { durable, p99, loadRows, scoreWindow, scoreRecovery, summarizeFault, stockCheck, reconcileFirstPurchases,
  crossingVisibilityDeadline, backlogScore, receiptKey, redisConfig };
