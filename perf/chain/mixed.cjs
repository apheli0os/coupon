const { setTimeout: wait } = require('node:timers/promises');
const { freemem } = require('node:os');
const { setMaxListeners } = require('node:events');
const { performance } = require('node:perf_hooks');
const { join } = require('node:path');
const { writeFileSync } = require('node:fs');
const { classifyPurchase, classifyTransport } = require('./capacity-audit.cjs');

const userBase = 95_000_000;
const ranges = {
  rate: [10, 1, 1500], seconds: [960, 1, 3600], inflight: [80, 1, 512],
  pay: [60, 0, 100], cancel: [20, 0, 100], 'poll-ms': [500, 50, 30000],
  'visibility-ms': [15000, 100, 120000], 'settle-seconds': [990, 0, 1800],
};

function options(argv, reserve = process.env.BENCH_FREE_GIB ?? '4.5') {
  const config = Object.fromEntries(Object.entries(ranges).map(([key, range]) => [key, range[0]]));
  for (const arg of argv) {
    const match = /^--([a-z-]+)=(\d+)$/.exec(arg);
    if (!match || !Object.hasOwn(ranges, match[1])) throw new Error('Unknown option: ' + arg);
    const [, name, raw] = match;
    const [, min, max] = ranges[name];
    const value = Number(raw);
    if (value < min || value > max) throw new Error('Outside allowed range for ' + name);
    config[name] = value;
  }
  config.reserveGiB = Number(reserve);
  if (!Number.isFinite(config.reserveGiB) || config.reserveGiB <= 0 || config.pay + config.cancel > 100
      || config.rate * config.seconds > 1_000_000) throw new Error('Invalid reserve, user proportions or workload size');
  return config;
}

function action(index, config) {
  const slot = (index * 37) % 100;
  if (slot < config.pay) return 'pay';
  return slot < config.pay + config.cancel ? 'cancel' : 'expire';
}

function ok(response) {
  return response.http === 200 && response.json?.code === 0;
}

function transport(error, signal) {
  if (signal.aborted) return 'interrupted';
  return ['ABORT_ERR', 'ETIMEDOUT'].includes(error.code) || error.message === 'timeout' ? 'timeout' : 'network_error';
}

function count(table, key) {
  table[key] = (table[key] ?? 0) + 1;
}

const latencyBounds = [10, 25, 50, 100, 250, 500, 1000, 2000, 5000, 10000, 30000, 120000];
function observe(table, ms) {
  const upper = latencyBounds.find(limit => ms <= limit);
  count(table, upper ?? 'above');
}

function makeReport(config) {
  return { started_at: new Date().toISOString(), config, planned: config.rate * config.seconds, launched: 0,
    dropped_inflight: 0, dropped_late: 0, unscheduled: 0, peak_inflight: 0, minimum_free_gib: null,
    accepted: 0, rejected: 0, buy_unknown: 0, buy_unsent: 0, buy_response_classes: {}, buy_outcomes: {}, poll_outcomes: {}, poll_requests: 0,
    visible: 0, released_on_poll: 0, visibility_timeout: 0, flow_errors: 0, actions: {}, transitions: {},
    latency_ms_upper_buckets: { admission: {}, visibility: {} }, timeline: [], phase: 'preflight', status: 'running' };
}

async function journey(index, b) {
  const { c, r, deps, signal, ids } = b;
  const operation = action(index, c);
  count(r.actions, operation);
  const jwt = deps.credential(userBase + index);
  const now = deps.now ?? (() => performance.now());
  const pause = deps.pause ?? wait;
  const started = now();
  const send = (path, method, key, deadlineMs = 3000) => deps.gatewayRequest(path, jwt, method, key,
    AbortSignal.any([signal, AbortSignal.timeout(Math.max(1, Math.ceil(Math.min(3000, deadlineMs))))]));
  let response;
  try {
    response = await send('/api/seckill/' + r.activity_id + '/buy', 'POST', 'mixed-' + r.activity_id + '-' + index);
  } catch (e) {
    const kind = classifyTransport(e);
    count(r.buy_response_classes, kind);
    if (kind.startsWith('client_unsent_')) r.buy_unsent++;
    else r.buy_unknown++;
    count(r.buy_outcomes, transport(e, signal));
    return;
  }
  observe(r.latency_ms_upper_buckets.admission, now() - started);
  count(r.buy_outcomes, response.http + '/' + (response.json?.code ?? 'invalid'));
  const id = response.json?.data;
  const kind = classifyPurchase(response);
  count(r.buy_response_classes, kind);
  if (kind !== 'accepted') {
    if (kind.endsWith('_rejected')) r.rejected++;
    else r.buy_unknown++;
    return;
  }
  ids[index] = BigInt(id);
  r.accepted++;
  const deadline = started + c['visibility-ms'];
  const path = '/api/seckill/result?activityId=' + r.activity_id + '&orderId=' + id;
  while (!signal.aborted && now() < deadline) {
    let found = false;
    r.poll_requests++;
    try {
      const result = await send(path, 'GET', undefined, deadline - now());
      const data = result.json?.data;
      if (ok(result) && data?.orderId === id) {
        count(r.poll_outcomes, 'visible');
        found = true;
      } else if (ok(result) && data?.receiptOrderId === id && data.releaseReason) {
        count(r.poll_outcomes, 'released');
        r.released_on_poll++;
        return;
      } else if (ok(result) && data && data.orderId == null && data.receiptOrderId == null) {
        count(r.poll_outcomes, 'pending');
      } else {
        count(r.poll_outcomes, 'unexpected_' + result.http + '/' + (result.json?.code ?? 'invalid'));
      }
    } catch (error) {
      count(r.poll_outcomes, transport(error, signal));
    }
    if (found) {
      r.visible++;
      observe(r.latency_ms_upper_buckets.visibility, now() - started);
      if (operation === 'expire' || signal.aborted) return;
      try {
        const transition = await send('/api/orders/' + id + '/' + operation, 'POST');
        count(r.transitions, operation + '_' + (ok(transition) ? 'ok' : transition.http + '/' + (transition.json?.code ?? 'invalid')));
        if (!ok(transition)) r.flow_errors++;
      } catch {
        count(r.transitions, operation + '_unconfirmed');
        r.flow_errors++;
      }
      return;
    }
    const remaining = deadline - now();
    if (remaining > 0 && !signal.aborted) await pause(Math.min(c['poll-ms'], remaining), undefined, { signal });
  }
  if (!signal.aborted) r.visibility_timeout++;
}

async function drive(b) {
  const { r, c, signal } = b;
  const active = new Set();
  const started = performance.now();
  let next = 0;
  try {
    while (next < r.planned && !signal.aborted) {
      const elapsed = performance.now() - started;
      const due = Math.min(r.planned, Math.floor(elapsed * c.rate / 1000) + 1);
      const stale = Math.max(0, Math.min(due, Math.ceil((elapsed - 100) * c.rate / 1000)) - next);
      r.dropped_late += stale;
      next += stale;
      for (; next < due; next++) {
        if (active.size >= c.inflight) {
          r.dropped_inflight++;
          continue;
        }
        r.launched++;
        const job = journey(next, b).catch(error => {
          if (!signal.aborted) b.stop('client_error', error);
        }).finally(() => active.delete(job));
        active.add(job);
        r.peak_inflight = Math.max(r.peak_inflight, active.size);
      }
      if (next < r.planned) await wait(5, undefined, { signal });
    }
    const remaining = started + c.seconds * 1000 - performance.now();
    if (remaining > 0 && !signal.aborted) await wait(remaining, undefined, { signal });
  } finally {
    r.unscheduled = r.planned - next;
    r.arrival_elapsed_s = (performance.now() - started) / 1000;
    const activeAtCutoff = active.size;
    const cutoff = !signal.aborted && b.snapshot ? b.snapshot('arrival_cutoff') : null;
    await Promise.allSettled(active);
    if (cutoff) r.arrival_cutoff = { ...await cutoff, active_user_flows: activeAtCutoff };
    r.client_elapsed_s = (performance.now() - started) / 1000;
  }
}

function integers(raw, size) {
  const parts = raw.split('\t');
  if (parts.length !== size || parts.some(s => !/^\d+$/.test(s))) throw new Error('Unexpected DB aggregate');
  return parts.map(Number);
}

async function summary(query, id) {
  const where = ' WHERE activity_id=' + id;
  const sql = 'SELECT COUNT(*), COALESCE(SUM(status=0),0), COALESCE(SUM(status=2 AND stock_restored=0),0), '
    + 'COALESCE(SUM(event_flags<>0),0), (SELECT COUNT(*) FROM mall_order.seckill_release_receipt' + where + '), COALESCE(SUM(status=1),0) '
    + 'FROM mall_order.seckill_order' + where;
  const [rows, unpaid, unrestored, outbox, releases, paid] = integers(await query(sql), 6);
  return { rows, unpaid, unrestored, outbox, releases, paid };
}

async function auditSettlement(deps, id, initialStock, expectedOrders, paid) {
  const sql = 'SELECT COUNT(*),COALESCE(SUM(active),0),COALESCE(SUM(retry_at IS NOT NULL),0) '
    + 'FROM mall_seckill.seckill_admission_receipt WHERE activity_id=' + id
    + '; SELECT remaining,frozen FROM mall_seckill.seckill_admission_inventory WHERE activity_id=' + id
    + '; SELECT sold_count FROM mall_seckill.seckill_activity WHERE id=' + id
    + '; SELECT COUNT(*) FROM mall_order.seckill_order o LEFT JOIN mall_seckill.seckill_admission_receipt r '
    + 'ON r.order_id=o.order_id AND r.user_id=o.user_id AND r.activity_id=o.activity_id '
    + 'LEFT JOIN mall_order.local_channel_charge c ON c.order_id=o.order_id AND c.user_id=o.user_id '
    + 'LEFT JOIN mall_order.order_payment_ledger l ON l.order_id=o.order_id AND l.user_id=o.user_id '
    + 'WHERE o.activity_id=' + id + ' AND (r.order_id IS NULL OR r.active<>(o.status=1) OR '
    + "(o.status=1 AND (c.order_id IS NULL OR l.order_id IS NULL OR l.state<>'PAID' OR l.paid_at IS NULL "
    + 'OR l.refunded_amount<>0 OR c.refunded_at IS NOT NULL OR l.captured_amount<>c.captured_amount '
    + 'OR c.captured_amount<>COALESCE(o.pay_amount,o.total_amount))) '
    + 'OR (o.status=2 AND (l.order_id IS NOT NULL OR c.order_id IS NOT NULL)))';
  const [aggregates, buckets] = await Promise.all([deps.query(sql), deps.redisStock(id)]);
  const lines = aggregates.split(/\r?\n/);
  if (lines.length !== 4) throw new Error('Incomplete settlement audit');
  const [receipts, active, pending] = integers(lines[0], 3);
  const [remaining, frozen] = integers(lines[1], 2);
  const [sold] = integers(lines[2], 1);
  const [mismatches] = integers(lines[3], 1);
  const projected = buckets.reduce((total, n) => total + n, 0);
  return { receipts, active, pending, remaining, projected, frozen, sold, mismatches,
    passed: receipts === expectedOrders && active === paid && !pending && !frozen && sold === paid
      && projected === remaining && remaining + paid === initialStock && mismatches === 0 };
}

async function verifyRows(b) {
  const { deps, c, r, ids, signal } = b;
  const db = { checked: 0, paid: 0, cancelled: 0, expired: 0, released: 0, missing: 0, discrepancies: 0, examples: [] };
  function issue(reason, user, id) {
    db.discrepancies++;
    if (db.examples.length < 15) db.examples.push({ reason, user, id });
  }
  const span = r.planned - r.unscheduled;
  for (let i = 0; i < span; i += 1000) {
    signal.throwIfAborted();
    const end = Math.min(span, i + 1000);
    const where = ' WHERE activity_id=' + r.activity_id + ' AND user_id BETWEEN ' + (userBase + i) + ' AND ' + (userBase + end - 1);
    const rows = await deps.query('SELECT user_id,order_id,status,stock_restored FROM mall_order.seckill_order' + where
      + " UNION ALL SELECT user_id,order_id,'release',reason FROM mall_order.seckill_release_receipt" + where);
    const seen = new Set();
    for (const row of rows ? rows.split(/\r?\n/) : []) {
      const [user, id, status, extra] = row.split('\t');
      const index = Number(user) - userBase;
      db.checked++;
      if (!Number.isInteger(index) || index < i || index >= end || ids[index] === 0n || ids[index].toString() !== id) {
        issue('unmatched_db_record', user, id);
        continue;
      }
      if (seen.has(index)) issue('multiple_db_records', user, id);
      seen.add(index);
      if (status === 'release') { db.released++; continue; }
      const op = action(index, c);
      if (op === 'pay' && status === '1' && extra === '0') db.paid++;
      else if (op !== 'pay' && status === '2' && extra === '1') db[op === 'cancel' ? 'cancelled' : 'expired']++;
      else issue('wrong_final_state_' + status + '_' + extra, user, id);
    }
    for (let j = i; j < end; j++) {
      if (ids[j] && !seen.has(j)) { db.missing++; issue('accepted_missing', String(userBase + j), ids[j].toString()); }
    }
  }
  return db;
}

async function run(c, deps, externalSignal) {
  const r = makeReport(c);
  const control = new AbortController();
  const signal = control.signal;
  setMaxListeners(0, signal);
  const stop = (reason, error) => {
    if (signal.aborted) return;
    r.status = reason;
    if (error) r.error = error.code || error.name;
    control.abort();
  };
  const interrupt = () => stop('interrupted');
  externalSignal?.addEventListener('abort', interrupt, { once: true });
  const memory = extra => {
    const free = deps.freeGiB();
    r.minimum_free_gib = Math.min(r.minimum_free_gib ?? free, free);
    if (free <= c.reserveGiB + extra) stop('memory_stopped');
  };
  const timer = setInterval(() => memory(0.5), 250);
  const start = performance.now();
  async function snapshot(phase) {
    const row = { elapsed_s: Math.round((performance.now() - start) / 1000), phase, launched: r.launched,
      accepted: r.accepted, rejected: r.rejected, polls: r.poll_requests, visible: r.visible,
      pay_ok: r.transitions.pay_ok || 0, cancel_ok: r.transitions.cancel_ok || 0, free_gib: Number(deps.freeGiB().toFixed(2)) };
    if (r.activity_id && deps.partitionSample && !signal.aborted) {
      try {
        const [lag, db] = await Promise.all([deps.partitionSample(), summary(deps.query, r.activity_id)]);
        if (!Object.keys(lag).length) throw new Error('Partition lag not available');
        Object.assign(row, { partition_lag: lag, committed_orders: db.rows, unpaid: db.unpaid, outbox_pending: db.outbox });
      } catch (e) { row.telemetry_error = e.message; }
    }
    return row;
  }
  let sample;
  const timeline = setInterval(() => {
    if (!sample) sample = snapshot(r.phase).then(row => r.timeline.push(row)).finally(() => { sample = undefined; });
  }, 30000);
  try {
    if (externalSignal?.aborted) interrupt();
    memory(0.5);
    signal.throwIfAborted();
    const ids = new BigUint64Array(r.planned);
    r.activity_id = await deps.stockActivity(r.planned, signal);
    if (!/^[1-9]\d{0,18}$/.test(r.activity_id)) throw new Error('Invalid test activity');
    const b = { c, r, deps, signal, ids, stop, snapshot };
    r.phase = 'arrivals';
    await drive(b);
    signal.throwIfAborted();
    r.phase = 'wait_for_db';
    const deadline = performance.now() + c['settle-seconds'] * 1000;
    do {
      signal.throwIfAborted();
      r.aggregate = await summary(deps.query, r.activity_id);
      const s = r.aggregate;
      if (s.rows + s.releases >= r.accepted && !s.unpaid && !s.unrestored && !s.outbox) {
        r.settlement = await auditSettlement(deps, r.activity_id, r.planned, r.accepted, s.paid);
        if (r.settlement.passed) break;
      }
      const remaining = deadline - performance.now();
      if (remaining <= 0) break;
      await wait(Math.min(30000, remaining), undefined, { signal });
    } while (true);
    r.phase = 'verify_receipts';
    r.database = await verifyRows(b);
    signal.throwIfAborted();
    const s = r.aggregate;
    const d = r.database;
    r.completed = d.paid + d.cancelled + d.expired;
    r.status = r.accepted > 0 && !r.dropped_inflight && !r.dropped_late && !r.unscheduled && !r.buy_unknown && !r.buy_unsent && !r.flow_errors && !r.visibility_timeout
      && !r.released_on_poll && r.accepted === r.visible && !s.unpaid && !s.unrestored && !s.outbox && !d.discrepancies
      && s.rows + s.releases === d.checked && r.settlement?.passed && r.completed === r.accepted ? 'completed' : 'needs_investigation';
  } catch (e) {
    if (!signal.aborted) stop('failed', e);
  } finally {
    clearInterval(timer);
    clearInterval(timeline);
    if (sample) await sample;
    externalSignal?.removeEventListener('abort', interrupt);
    if (r.activity_id == null) r.unscheduled = r.planned;
    r.finished_at = new Date().toISOString();
  }
  return r;
}

async function main() {
  const config = options(process.argv.slice(2));
  const deps = require('./capacity.cjs');
  const interrupt = new AbortController();
  process.once('SIGINT', () => interrupt.abort());
  process.once('SIGTERM', () => interrupt.abort());
  try {
    const result = await run(config, { ...deps, freeGiB: () => freemem() / 1024 ** 3 }, interrupt.signal);
    const file = join(deps.state, 'mixed-' + (result.activity_id || 'preflight') + '-' + Date.now() + '.json');
    writeFileSync(file, JSON.stringify(result, null, 2), { flag: 'wx' });
    console.log(result.status + ' ' + file);
    if (result.status !== 'completed') process.exitCode = 1;
  } finally {
    deps.closeClients();
  }
}

if (require.main === module) main().catch(error => { console.error(error.message); process.exitCode = 1; });
module.exports = { options, action, run, verifyRows, auditSettlement, journey, makeReport };
