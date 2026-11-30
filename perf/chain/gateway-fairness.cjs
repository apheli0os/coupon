const { writeFileSync } = require('node:fs');
const { freemem } = require('node:os');
const { join } = require('node:path');
const { performance } = require('node:perf_hooks');
const { setTimeout: sleep } = require('node:timers/promises');
const { audit } = require('./receipt-audit.cjs');
const { capture } = require('./receipt-check.cjs');

const ports = [33180, 33188];
const jain = values => {
  const sum = values.reduce((a, b) => a + b, 0);
  const squares = values.reduce((a, b) => a + b * b, 0);
  return squares ? +(sum * sum / (values.length * squares)).toFixed(4) : null;
};

function opportunities(mode, count, base) {
  return Array.from({ length: count }, (_, n) => {
    const repeater = mode !== 'skew' && n % 4 !== 3;
    const slot = mode === 'skew' ? n % 2 : Math.floor(n / 4) % 2;
    return { port: mode === 'single' ? ports[0] : ports[slot],
      user: repeater ? base : base + n + 1, group: repeater ? 'repeated_user' : 'independent_users',
      activity: mode === 'skew' && Math.floor(n / 2) % 5 === 4 ? 1 : 0, cohort: Math.floor(n / 2) % 8 };
  });
}

const gaugeNames = ['limit', 'inflight', 'kafka_admitting'];
const metricPrefix = 'mall_gateway_adaptive_';
const scrapePath = '/actuator/prometheus?includedNames=' + gaugeNames.map(name => metricPrefix + name).join(',');

function readGauges(body) {
  const gauges = {};
  for (const line of body.split(/\r?\n/)) {
    const sample = /^(mall_gateway_adaptive_\w+)(\{[^}]*\})?\s+(\S+)/.exec(line);
    if (!sample) continue;
    const name = sample[1].slice(metricPrefix.length);
    if (!gaugeNames.includes(name) || name !== 'kafka_admitting' && !/(?:[{,])route="seckill-buy"(?:[,}])/.test(sample[2] || '')) continue;
    if (Object.hasOwn(gauges, name)) throw new Error('Ambiguous gateway gauge ' + name);
    gauges[name] = Number(sample[3]);
  }
  if (!gaugeNames.every(name => Number.isSafeInteger(gauges[name]) && gauges[name] >= 0)
      || !gauges.limit || gauges.kafka_admitting > 1) throw new Error('Incomplete gateway gauges');
  return gauges;
}

async function waitForGateways(probe, memory, { timeout = 90000, now = Date.now, pause = sleep } = {}) {
  const start = now();
  let consecutive = 0;
  let last;
  do {
    memory();
    last = await Promise.all(ports.map(async port => {
      try { return { port, ready: true, ...await probe(port) }; }
      catch (error) { return { port, ready: false, error: error.message }; }
    }));
    memory();
    consecutive = last.every(result => result.ready) ? consecutive + 1 : 0;
    if (consecutive === 2) return { waited_ms: now() - start, gateways: last };
    await pause(500);
  } while (now() - start < timeout);
  throw new Error('Gateways did not become ready: ' + JSON.stringify(last));
}

function summarizeSamples(samples, routingPorts) {
  if (!samples.length) throw new Error('No paired gateway samples');
  const active = new Set(routingPorts);
  const sum = (s, field, selected) => s.pair.reduce((total, gauge) =>
    total + (selected && !active.has(gauge.port) ? 0 : gauge[field]), 0);
  return {
    sample_count: samples.length,
    maximum_scrape_duration_ms: Math.max(...samples.map(s => s.finished_ms - s.started_ms)),
    gateways: ports.map((port, i) => ({ port, maximum_observed_limit: Math.max(...samples.map(s => s.pair[i].limit)),
      maximum_sampled_inflight: Math.max(...samples.map(s => s.pair[i].inflight)) })),
    maximum_sampled_cluster_inflight: Math.max(...samples.map(s => sum(s, 'inflight', false))),
    maximum_sampled_cluster_limit: Math.max(...samples.map(s => sum(s, 'limit', false))),
    minimum_sampled_routed_limit: Math.min(...samples.map(s => sum(s, 'limit', true))),
    maximum_sampled_routed_limit: Math.max(...samples.map(s => sum(s, 'limit', true))),
    paired_samples: samples,
  };
}

function checkActivity(id, stock, receipts, snapshot) {
  if (!snapshot.inventory) throw new Error('Missing durable inventory for activity ' + id);
  const attempts = [];
  for (const [orderId, owner] of receipts) {
    const [activity, userId] = owner.split('/');
    if (activity === id) attempts.push({ userId, orderId, requestId: 'fair-' + id + '-' + userId, outcome: 'accepted' });
  }
  const result = audit({ activityId: id, stock, attempts, sealed: true }, snapshot);
  const orders = new Map(snapshot.orders.map(([orderId, userId]) => [orderId, userId]));
  const missing = attempts.filter(a => orders.get(a.orderId) !== a.userId).length;
  const unreported = snapshot.orders.filter(([orderId, userId]) => receipts.get(orderId) !== id + '/' + userId).length;
  const pending = snapshot.ledger.filter(row => row.pending).length;
  return { activity: id, expected_stock: stock, confirmed_client_receipts: attempts.length, db_orders: orders.size,
    durable_receipts: snapshot.ledger.length, unconfirmed_dispatch: pending, remaining: snapshot.inventory.remaining,
    positive_receipts_missing: missing, unreported_db_orders: unreported, buckets: snapshot.buckets,
    projection: snapshot.projection, frozen: result.frozen, findings: result.findings,
    conserved: !result.frozen && attempts.length > 0 && pending === 0 && !missing && !unreported && !result.findings.length
      && result.groups.activeOrders.length === attempts.length };
}

function tokenPolicy(headers) {
  const read = name => {
    const raw = headers.get('x-ratelimit-' + name);
    return raw && /^\d+$/.test(raw) && Number.isSafeInteger(Number(raw)) ? Number(raw) : null;
  };
  const burst = read('burst-capacity'), refill = read('replenish-rate'), cost = read('requested-tokens');
  return burst > 0 && refill > 0 && cost > 0 ? { burst, refill, cost } : null;
}

function sharedUserBudget(cells, duration, requiredPorts) {
  const rows = Object.entries(cells).filter(([key]) => key.includes('/repeated_user/'));
  if (!rows.length) return null;
  const observed = new Set(rows.flatMap(([, row]) => [...row.policies]));
  const policy = observed.size === 1 ? JSON.parse([...observed][0]) : null;
  const attempts = rows.reduce((sum, [, row]) => sum + row.sent, 0);
  const accounted = rows.reduce((sum, [, row]) => sum + row.bucket_responses, 0);
  const rejected = rows.reduce((sum, [, row]) => sum + row.redis_token_rejections, 0);
  const boundary = policy && Math.floor((policy.burst + Math.ceil(duration / 1000) * policy.refill) / policy.cost);
  const complete = policy != null && attempts === accounted
    && requiredPorts.every(port => rows.some(([key, row]) => key.startsWith(port + '/') && row.bucket_responses > 0));
  return { attempts, bucket_responses: accounted, redis_token_rejections: rejected, observed_policy: policy,
    conservative_token_budget: boundary, overload_observed_within_budget: complete && attempts > boundary
        && rejected > 0 && accounted - rejected <= boundary };
}

function reportOutcomes(outcomes) {
  return Object.fromEntries(Object.entries(outcomes).map(([key, row]) =>
    [key, { ...row, policies: [...row.policies].map(raw => JSON.parse(raw)) }]));
}

async function run(dependencies = require('./capacity.cjs'), env = process.env) {
  const { stockActivity, credential, closeClients, state } = dependencies;
  const count = Number(env.BENCH_FAIR_REQUESTS || 400);
  const rate = Number(env.BENCH_FAIR_RATE || 240);
  const reserve = Number(env.BENCH_FREE_GIB || 4.5);
  const abort = new AbortController();
  let minimum = Infinity;
  const memory = () => {
    minimum = Math.min(minimum, freemem() / 2 ** 30);
    if (minimum < reserve) abort.abort(new Error('Host RAM reserve reached'));
    abort.signal.throwIfAborted();
  };
  async function get(port, path, init = {}) {
    const response = await fetch('http://127.0.0.1:' + port + path, { ...init,
      signal: AbortSignal.any([abort.signal, AbortSignal.timeout(4000)]) });
    const text = await response.text();
    let json;
    try { json = JSON.parse(text); } catch { json = {}; }
    return { status: response.status, json, body: text, remaining: response.headers.get('x-ratelimit-remaining'),
      policy: tokenPolicy(response.headers) };
  }
  const gauges = async port => {
    const { status, body } = await get(port, scrapePath);
    if (status !== 200) throw new Error('Gauge scrape on ' + port + ' returned ' + status);
    return { port, ...readGauges(body) };
  };
  const report = { started_at: new Date().toISOString(), target_qps: rate, planned_per_phase: count,
    status: 'running', receipt_and_inventory_verified: false, phases: [] };
  async function scenario(progress, index) {
    const { mode, activity_ids: ids, outcomes, paired_samples: samples } = progress;
    ids.push(await stockActivity(count + 8, abort.signal));
    if (mode === 'skew') ids.push(await stockActivity(count + 8, abort.signal));
    const tasks = opportunities(mode, count, 70_000_000 + index * 10_000);
    const jwts = new Map(tasks.map(row => [row.user, null]));
    for (const user of jwts.keys()) jwts.set(user, credential(user));
    const receipts = new Map(), ownerReceipts = new Map(), pending = new Set();
    const cohort = Array.from({ length: 8 }, () => ({ offered: 0, accepted: 0 }));
    const latencies = new Map();
    let sampling = true;
    const sample = async () => {
      while (sampling) {
        memory();
        const startedMs = Date.now();
        const pair = await Promise.all(ports.map(gauges));
        samples.push({ started_ms: startedMs, finished_ms: Date.now(), pair });
        if (sampling) await sleep(100);
      }
    };
    const observe = sample().catch(error => { abort.abort(error); });
    async function issue(task) {
      const id = ids[task.activity];
      const k = [task.port, task.group, task.activity === 0 ? 'hot' : 'cold'].join('/');
      const row = outcomes[k] ??= { sent: 0, accepted: 0, http429: 0, redis_token_rejections: 0,
        bucket_responses: 0, policies: new Set(), outcomes: {} };
      row.sent++;
      if (mode === 'skew') cohort[task.cohort].offered++;
      if (!latencies.has(k)) latencies.set(k, []);
      const sentAt = performance.now();
      let result;
      try {
        result = await get(task.port, '/api/seckill/' + id + '/buy', { method: 'POST',
          headers: { Authorization: 'Bearer ' + jwts.get(task.user), 'Idempotency-Key': 'fair-' + id + '-' + task.user } });
      } catch (error) {
        abort.signal.throwIfAborted();
        row.outcomes.transport = (row.outcomes.transport || 0) + 1;
        return;
      }
      latencies.get(k).push(performance.now() - sentAt);
      const key = result.status + '/' + (result.json.code ?? 'empty');
      row.outcomes[key] = (row.outcomes[key] || 0) + 1;
      if (result.status === 429) row.http429++;
      if (result.status === 429 && result.json.code == null && result.remaining !== null) row.redis_token_rejections++;
      if (result.policy && result.remaining !== null) {
        row.bucket_responses++;
        row.policies.add(JSON.stringify(result.policy));
      }
      if (result.status === 200 && result.json.code === 0) {
        const receipt = result.json.data;
        if (typeof receipt !== 'string' || !/^\d{1,19}$/.test(receipt)) throw new Error('Invalid order receipt');
        const owner = id + '/' + task.user;
        if (receipts.has(receipt) && receipts.get(receipt) !== owner) throw new Error('Receipt owner changed');
        if (ownerReceipts.has(owner) && ownerReceipts.get(owner) !== receipt) throw new Error('Identical request returned different receipts');
        receipts.set(receipt, owner);
        progress.unique_positive_receipts = receipts.size;
        ownerReceipts.set(owner, receipt);
        row.accepted++;
        if (mode === 'skew') cohort[task.cohort].accepted++;
      }
    }
    const start = performance.now();
    let duration;
    progress.step = 'dispatch';
    try {
      for (const [i, task] of tasks.entries()) {
        const delay = start + 1000 * i / rate - performance.now();
        if (delay > 0) await sleep(delay);
        memory();
        if (pending.size >= 96 || delay < -200) {
          progress.client_drops++;
          continue;
        }
        progress.launched++;
        const work = issue(task).catch(error => abort.abort(error)).finally(() => pending.delete(work));
        pending.add(work);
        progress.peak_client_inflight = Math.max(progress.peak_client_inflight, pending.size);
      }
      await Promise.all(pending);
      duration = performance.now() - start;
    } finally {
      sampling = false;
      await Promise.all([observe, ...pending]);
    }
    abort.signal.throwIfAborted();
    progress.step = 'reconcile';
    const until = Date.now() + 30000;
    do {
      memory();
      progress.inventory = [];
      for (const id of ids) {
        const stock = count + 8;
        progress.inventory.push(checkActivity(id, stock, receipts, capture({ activityId: id, stock, attempts: [] })));
      }
      if (progress.inventory.every(item => item.conserved)) break;
      await sleep(300);
    } while (Date.now() < until);
    const { launched, client_drops, peak_client_inflight, inventory: stocks } = progress;
    const routed = mode === 'single' ? [ports[0]] : ports;
    const sampled = summarizeSamples(samples, routed);
    for (const [cell, times] of latencies) {
      times.sort((a, b) => a - b);
      outcomes[cell].response_count = times.length;
      outcomes[cell].response_p99_ms = times.length ? +times[Math.ceil(times.length * 0.99) - 1].toFixed(2) : null;
    }
    const rates = cohort.filter(c => c.offered).map(c => c.accepted / c.offered);
    const repeated = sharedUserBudget(outcomes, duration, routed);
    return { mode, activity_ids: ids, offered: count, launched, client_drops, peak_client_inflight,
      measured_client_qps: +(1000 * launched / duration).toFixed(2), shared_source_address: '127.0.0.1',
      outcomes: reportOutcomes(outcomes),
      unique_positive_receipts: receipts.size, db_orders: stocks.reduce((n, x) => n + x.db_orders, 0),
      positive_receipts_missing: stocks.reduce((n, x) => n + x.positive_receipts_missing, 0),
      unreported_db_orders: stocks.reduce((n, x) => n + x.unreported_db_orders, 0), inventory: stocks,
      gauges: sampled.gateways, maximum_sampled_cluster_inflight: sampled.maximum_sampled_cluster_inflight,
      concurrency: sampled, independent_cohorts: rates.length ? cohort : [], independent_cohort_jain: rates.length ? jain(rates) : null,
      repeated_user: repeated };
  }
  let progress;
  try {
    if (!Number.isInteger(count) || count < 160 || count > 3000 || !Number.isInteger(rate)
        || rate < 40 || rate > 750 || !Number.isFinite(reserve) || reserve <= 0) throw new Error('Invalid fairness workload');
    report.readiness = await waitForGateways(async port => {
      const [health, gauge] = await Promise.all([get(port, '/actuator/health'), gauges(port)]);
      if (health.status !== 200 || health.json.status !== 'UP') throw new Error('Gateway health is not UP');
      if (gauge.kafka_admitting !== 1) throw new Error('Gateway Kafka guard is not admitting');
      return { health: health.json.status, limit: gauge.limit, kafka_admitting: gauge.kafka_admitting };
    }, memory);
    for (const [idx, mode] of ['single', 'dual', 'skew'].entries()) {
      progress = { mode, step: 'fixtures', activity_ids: [], offered: count, launched: 0, client_drops: 0,
        peak_client_inflight: 0, unique_positive_receipts: 0, outcomes: {}, paired_samples: [], inventory: [] };
      report.phases.push(await scenario(progress, idx));
      progress = null;
    }
    report.receipt_and_inventory_verified = report.phases.every(phase =>
      phase.launched > 0 && phase.unique_positive_receipts > 0 && phase.positive_receipts_missing === 0
      && phase.unreported_db_orders === 0 && phase.inventory.length === phase.activity_ids.length && phase.inventory.every(i => i.conserved));
    if (!report.receipt_and_inventory_verified) throw new Error('Fairness run failed receipt or inventory verification');
    report.status = 'observed';
  } catch (error) {
    report.status = 'interrupted';
    report.failure = error.message;
    if (progress) report.interrupted_phase = { ...progress, outcomes: reportOutcomes(progress.outcomes) };
    throw error;
  } finally {
    report.finished_at = new Date().toISOString();
    report.minimum_available_gib = Number.isFinite(minimum) ? +minimum.toFixed(2) : null;
    try {
      writeFileSync(join(state, 'gateway-fairness.json'), JSON.stringify(report, null, 2) + '\n');
    } finally {
      closeClients();
    }
  }
  writeFileSync(join(__dirname, 'gateway-fairness-results.json'), JSON.stringify(report, null, 2) + '\n');
  console.log(JSON.stringify({ proof: report.receipt_and_inventory_verified,
    phases: report.phases.map(p => ({ mode: p.mode, qps: p.measured_client_qps, unique: p.unique_positive_receipts })) }));
}

if (require.main === module) run().catch(error => { console.error(error.message); process.exitCode = 1; });
module.exports = { opportunities, jain, run };
