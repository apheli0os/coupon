const fs = require('node:fs');
const { join } = require('node:path');
const { randomUUID } = require('node:crypto');

const maximum = 2500;
const id = value => typeof value === 'string' && /^[1-9][0-9]{0,19}$/.test(value);
const key = value => typeof value === 'string' && /^[a-zA-Z0-9._-]{1,64}$/.test(value);
const releaseReasons = new Set(['RESERVATION_EXPIRED', 'DISPATCH_UNCONFIRMED']);

function openJournal(directory, activityId, stock) {
  if (!id(activityId) || !Number.isSafeInteger(stock) || stock < 1) throw new Error('Invalid activity');
  const file = join(directory, 'receipts-' + activityId + '-' + randomUUID() + '.jsonl');
  const fd = fs.openSync(file, 'wx');
  let attempts = 0;
  function append(event) {
    fs.writeFileSync(fd, JSON.stringify(event) + '\n');
    fs.fsyncSync(fd);
  }
  append({ event: 'open', version: 1, activityId, stock });
  return {
    file,
    begin(userId) {
      if (!id(userId) || attempts >= maximum) throw new Error('Invalid or oversized receipt cohort');
      const requestId = randomUUID();
      append({ event: 'begin', userId, requestId });
      attempts++;
      return requestId;
    },
    finish(requestId, result) {
      if (result.http === 200 && result.json.code === 0 && id(result.json.data)) {
        append({ event: 'accepted', requestId, orderId: result.json.data });
      } else if (result.retryAfter === '1' && result.json.code === result.http &&
          ((result.http === 503 && result.json.message === '订单处理暂时繁忙') ||
           (result.http === 429 && result.json.message === '当前请求过多，请稍后再试'))) {
        append({ event: 'gate-rejected', requestId });
      } else {
        append({ event: 'unknown', requestId });
      }
    },
    seal() { append({ event: 'seal', attempts }); },
    close() { fs.closeSync(fd); },
  };
}

function readJournal(file) {
  if (fs.statSync(file).size > 2 * 1024 ** 2) throw new Error('Receipt journal exceeds drill limit');
  const rows = fs.readFileSync(file, 'utf8').trimEnd().split('\n').map(row => JSON.parse(row));
  const header = rows.shift();
  if (header.event !== 'open' || header.version !== 1 || !id(header.activityId) ||
      !Number.isSafeInteger(header.stock) || header.stock < 1) throw new Error('Invalid receipt journal header');
  const attempts = new Map();
  let sealed = false;
  for (const row of rows) {
    if (sealed) throw new Error('Events after seal');
    if (row.event === 'seal') {
      if (row.attempts !== attempts.size) throw new Error('Incomplete receipt journal');
      sealed = true;
      continue;
    }
    if (!key(row.requestId)) throw new Error('Invalid request identity');
    const previous = attempts.get(row.requestId);
    if (row.event === 'begin') {
      if (previous || !id(row.userId) || attempts.size >= maximum) throw new Error('Invalid receipt intent');
      attempts.set(row.requestId, { requestId: row.requestId, userId: row.userId, outcome: 'unanswered' });
    } else {
      if (!previous || previous.outcome !== 'unanswered' || !['accepted', 'gate-rejected', 'unknown'].includes(row.event) ||
          (row.event === 'accepted' && !id(row.orderId))) throw new Error('Invalid receipt result');
      Object.assign(previous, { outcome: row.event, orderId: row.orderId });
    }
  }
  return { activityId: header.activityId, stock: header.stock, sealed, attempts: [...attempts.values()] };
}

function audit(journal, snapshot) {
  const findings = [];
  const issue = (reason, identity) => findings.push({ reason, identity });
  if (journal.activityId !== snapshot.activityId || journal.stock !== snapshot.stock) throw new Error('Activity identity/stock mismatch');
  if (!journal.sealed) issue('unsealed_client_journal', journal.activityId);
  if (snapshot.inventory) return auditAdmissions(journal, snapshot, findings);
  const orders = new Map();
  const releases = new Map();
  const intents = new Map();
  const held = new Map();
  const expected = Array.from({ length: 16 }, (_, n) => Math.floor(journal.stock / 16) + Number(n < journal.stock % 16));
  const users = new Set(snapshot.users);
  const due = new Set(snapshot.due);
  const groups = { activeOrders: [], cancelledOrders: [], inFlight: [], released: [], missing: [] };
  for (const [orderId, userId, status, quantity, restored, bucket] of snapshot.orders) {
    if (!id(orderId) || !id(userId) || ![0,1,2].includes(status) || quantity !== 1 || ![0,1].includes(restored) ||
        !Number.isInteger(bucket) || bucket < 0 || bucket >= 16 || orders.has(orderId)) throw new Error('Invalid order evidence');
    orders.set(orderId, userId);
    if (status === 2) {
      groups.cancelledOrders.push(orderId);
      if (!restored) issue('cancel_restore_unconfirmed', orderId);
    } else {
      groups.activeOrders.push(orderId);
      if (restored) issue('active_order_marked_restored', orderId);
      hold(orderId, userId, bucket);
    }
  }
  function hold(orderId, userId, bucket) {
    if (held.has(userId) && held.get(userId) !== orderId) issue('multiple_held_orders', userId);
    held.set(userId, orderId);
    expected[bucket]--;
  }
  for (const [orderId, userId, reason] of snapshot.releases) {
    if (!id(orderId) || !id(userId) || !releaseReasons.has(reason) || releases.has(orderId)) throw new Error('Invalid release evidence');
    releases.set(orderId, { userId, reason });
    groups.released.push(orderId);
    if (orders.has(orderId)) issue('order_and_release_conflict', orderId);
  }
  for (const attempt of journal.attempts) {
    const stored = snapshot.receipts[attempt.requestId];
    if (attempt.outcome !== 'accepted') {
      if (attempt.outcome !== 'gate-rejected' || stored != null) issue('unresolved_client_request', attempt.requestId);
      continue;
    }
    const { orderId, userId } = attempt;
    if (stored !== orderId) issue('retry_key_drift', attempt.requestId);
    if (intents.has(orderId)) issue('order_reused_across_requests', orderId);
    intents.set(orderId, userId);
    if ((orders.has(orderId) && orders.get(orderId) !== userId) ||
        (releases.has(orderId) && releases.get(orderId).userId !== userId)) issue('durable_user_mismatch', orderId);
    if (!orders.has(orderId) && !releases.has(orderId) && !due.has(orderId)) {
      groups.missing.push(orderId);
      issue('accepted_without_order_release_or_due', orderId);
    }
  }
  for (const orderId of due) {
    const [state, userId, bucket] = snapshot.reservations[orderId] || [];
    if (!id(orderId) || !id(userId)) { issue('invalid_due_reservation', orderId); continue; }
    if (intents.get(orderId) !== userId) issue('reservation_without_matching_client_receipt', orderId);
    if (releaseReasons.has(state)) {
      if (releases.get(orderId)?.reason !== state || releases.get(orderId)?.userId !== userId) issue('release_not_archived', orderId);
    } else if ((state === 'PENDING' || state === 'PROCESSING') && /^[0-9]$|^1[0-5]$/.test(bucket)) {
      if (orders.has(orderId) || releases.has(orderId)) issue('due_overlaps_durable_result', orderId);
      else {
        groups.inFlight.push(orderId);
        hold(orderId, userId, Number(bucket));
      }
    } else issue('invalid_reservation_state', orderId);
  }
  for (const orderId of [...orders.keys(), ...releases.keys()]) {
    if (!intents.has(orderId)) issue('durable_result_outside_witnessed_cohort', orderId);
  }
  for (const userId of new Set([...held.keys(), ...Object.keys(snapshot.owners), ...users])) {
    if (!held.has(userId) || held.get(userId) !== snapshot.owners[userId] || !users.has(userId)) issue('owner_or_membership_drift', userId);
  }
  if (snapshot.buckets.length !== 16) throw new Error('Invalid stock bucket count');
  for (let n = 0; n < expected.length; n++) {
    if (snapshot.buckets[n] !== expected[n]) issue('bucket_stock_drift', String(n));
  }
  if (!intents.size) issue('no_witnessed_acceptances', journal.activityId);
  return { activityId: journal.activityId, scope: 'isolated-client-cohort', salesAction: 'none', productionRpo: 'unknown',
    result: findings.length ? 'needs_investigation' : 'cohort_matches_observation', groups, findings };
}

function auditAdmissions(journal, snapshot, findings) {
  const issue = (reason, identity) => findings.push({ reason, identity });
  const groups = { activeOrders: [], cancelledOrders: [], inFlight: [], released: [], missing: [], recoveredUnknown: [] };
  const { remaining, revision, frozen } = snapshot.inventory;
  if (!Number.isSafeInteger(remaining) || remaining < 0 || !/^\d+$/.test(revision) || typeof frozen !== 'boolean') {
    throw new Error('Invalid durable inventory');
  }
  const byOrder = new Map();
  const byKey = new Map();
  const holders = new Set();
  for (const row of snapshot.ledger) {
    if (!id(row.orderId) || !id(row.userId) || typeof row.active !== 'boolean' || typeof row.pending !== 'boolean' || byOrder.has(row.orderId)) {
      throw new Error('Invalid durable admission');
    }
    byOrder.set(row.orderId, row);
    if (row.requestKey !== null) {
      const identity = row.userId + ':' + row.requestKey;
      if (byKey.has(identity)) issue('duplicate_request_receipt', identity);
      byKey.set(identity, row);
    }
    if (row.active && holders.has(row.userId)) issue('multiple_held_orders', row.userId);
    if (row.active) holders.add(row.userId);
  }
  if (snapshot.ledger.filter(r => r.active).length + remaining !== journal.stock) issue('durable_stock_drift', journal.activityId);
  if (snapshot.projection !== 'D:' + revision + ':' + remaining) issue('projection_version_drift', journal.activityId);
  if (snapshot.buckets.length !== 16) throw new Error('Invalid stock bucket count');
  snapshot.buckets.forEach((bucket, n) => {
    if (bucket !== Math.floor(remaining / 16) + Number(n < remaining % 16)) issue('bucket_stock_drift', String(n));
  });
  const materialized = new Set();
  for (const [orderId, userId, status, quantity, restored, bucket] of snapshot.orders) {
    if (!id(orderId) || !id(userId) || ![0,1,2].includes(status) || quantity !== 1 || ![0,1].includes(restored) ||
        !Number.isInteger(bucket) || bucket < -1 || bucket >= 16 || materialized.has(orderId)) throw new Error('Invalid materialized order');
    materialized.add(orderId);
    const receipt = byOrder.get(orderId);
    if (!receipt || receipt.userId !== userId) issue('order_without_matching_admission', orderId);
    if (status === 2) {
      groups.cancelledOrders.push(orderId);
      if (!restored || receipt?.active) issue('cancel_restore_unconfirmed', orderId);
    } else {
      groups.activeOrders.push(orderId);
      if (restored || !receipt?.active) issue('active_order_without_hold', orderId);
    }
  }
  const witnessed = new Set();
  for (const attempt of journal.attempts) {
    const row = byKey.get(attempt.userId + ':' + attempt.requestId);
    if (row) witnessed.add(row.orderId);
    if (attempt.outcome === 'accepted') {
      if (!row || row.orderId !== attempt.orderId) {
        issue('accepted_without_original_durable_receipt', attempt.orderId);
        groups.missing.push(attempt.orderId);
      }
    } else if (attempt.outcome === 'gate-rejected') {
      if (row) issue('rejected_request_was_admitted', row.orderId);
    } else if (row) {
      groups.recoveredUnknown.push(row.orderId);
    } else {
      issue('unresolved_client_request', attempt.requestId);
    }
  }
  for (const row of snapshot.ledger) {
    if (!witnessed.has(row.orderId)) issue('durable_result_outside_witnessed_cohort', row.orderId);
    if (!materialized.has(row.orderId)) {
      if (row.active && row.pending) groups.inFlight.push(row.orderId);
      else issue('admission_without_order_or_dispatch', row.orderId);
    }
  }
  if (witnessed.size === 0) issue('no_witnessed_acceptances', journal.activityId);
  return { activityId: journal.activityId, scope: 'isolated-client-cohort', salesAction: 'none', productionRpo: 'unknown', frozen,
    result: findings.length ? 'needs_investigation' : 'cohort_matches_observation', groups, findings };
}

module.exports = { openJournal, readJournal, audit, maximum };
