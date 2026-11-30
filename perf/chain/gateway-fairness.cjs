const { writeFileSync } = require('node:fs');
const { freemem } = require('node:os');
const { join } = require('node:path');
const { performance } = require('node:perf_hooks');
const { setTimeout: sleep } = require('node:timers/promises');
const { audit } = require('./receipt-audit.cjs');
const { capture } = require('./receipt-check.cjs');

const ports = [33180, 33188];
const scarceStock = 8;
const scarceRequests = 24;
const jain = values => {
  const sum = values.reduce((a, b) => a + b, 0);
  const squares = values.reduce((a, b) => a + b * b, 0);
  return squares ? +(sum * sum / (values.length * squares)).toFixed(4) : null;
};

function opportunities(mode, count, base) {
  return Array.from({ length: count }, (_, n) => {
    const independent = mode === 'skew' || mode === 'scarce';
    const repeater = !independent && n % 4 !== 3;
    const slot = independent ? (n + Math.floor(n / 2)) % 2 : Math.floor(n / 4) % 2;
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
    conservative_token_budget: boundary, exceeded_shared_budget: complete && accounted - rejected > boundary,
    overload_observed_within_budget: complete && attempts > boundary
        && rejected > 0 && accounted - rejected <= boundary };
}

function sharedDebit(first, read, second, fresh) {
  const samples = [first, second, fresh];
  const policy = first.policy;
  if (!policy || !samples.every(s => s.http === 200 && s.code === 0 && s.order
      && s.policy?.burst === policy.burst && s.policy?.refill === policy.refill && s.policy?.cost === policy.cost)) return false;
  const isolatedRead = read.http === 200 && read.code === 0 && read.order === first.order
    && read.port === second.port && read.user === first.user && read.policy?.burst > policy.burst
    && read.remaining === read.policy.burst - read.policy.cost;
  return isolatedRead && first.port !== second.port && second.port === fresh.port && first.user === second.user && fresh.user !== second.user
    && first.order === second.order && fresh.order !== first.order && first.remaining === policy.burst - policy.cost
    && second.remaining === first.remaining - policy.cost && fresh.remaining === first.remaining;
}

function reportOutcomes(outcomes) {
  return Object.fromEntries(Object.entries(outcomes).map(([key, row]) =>
    [key, { ...row, policies: [...row.policies].map(raw => JSON.parse(raw)) }]));
}

function cellKey(task) {
  return [task.port, task.group, task.activity === 0 ? 'hot' : 'cold'].join('/');
}

const responseKinds = new Map([
  ['200/0', 'accepted'], ['429/empty', 'redis_token_rejection'], ['429/429', 'gateway_concurrency_rejection'],
  ['200/429', 'service_rate_rejection'], ['200/2004', 'sold_out'], ['200/2006', 'service_busy'],
  ['503/503', 'service_unavailable'], ['transport', 'transport'],
]);

function phaseEvidence(phase) {
  const routed = phase.mode === 'single' ? [ports[0]] : ports;
  const skew = phase.mode === 'skew';
  const scarce = phase.mode === 'scarce';
  const repeated = !skew && !scarce;
  const incomplete = [], failed = [];
  const responseCounts = {}, probeResponseCounts = {};
  function classify(outcome, count, where, counts) {
    if (!count) return;
    const kind = responseKinds.get(outcome) ?? 'unexpected';
    counts[kind] = (counts[kind] || 0) + count;
    if (kind === 'unexpected') failed.push('unexpected_response:' + where + ':' + outcome);
    if (['service_busy', 'service_unavailable', 'transport'].includes(kind)) incomplete.push(kind + ':' + where + ':' + outcome);
  }
  const conserved = phase.inventory.length === (skew ? 2 : 1) && phase.inventory.every(row => row.conserved)
    && (phase.mode !== 'dual' || phase.shared_debit?.inventory?.conserved === true);
  if (!conserved) failed.push('receipt_or_inventory_mismatch');
  if (phase.launched !== phase.offered || phase.client_drops !== 0) incomplete.push('client_drops');
  const groups = repeated ? ['repeated_user', 'independent_users'] : ['independent_users'];
  let soldOut = 0;
  let successfulRetries = 0;
  for (const port of routed) {
    for (const group of groups) {
      for (const activity of skew ? ['hot', 'cold'] : ['hot']) {
        const key = [port, group, activity].join('/');
        const row = phase.outcomes[key];
        if (row) {
          for (const [outcome, count] of Object.entries(row.outcomes)) classify(outcome, count, key, responseCounts);
          const reported = Object.values(row.outcomes).reduce((n, count) => n + count, 0);
          if (reported !== row.sent || (row.outcomes['200/0'] || 0) !== row.accepted
              || (row.outcomes['429/empty'] || 0) !== row.redis_token_rejections) incomplete.push('unverified_outcome_count:' + key);
        }
        if (!row || !row.planned || row.sent !== row.planned || row.response_count !== row.sent
            || row.bucket_responses !== row.sent || row.policies.length !== 1) {
          incomplete.push('incomplete_cell:' + key);
          continue;
        }
        if (!row.accepted) failed.push('no_accepted_request:' + key);
        if (group === 'repeated_user') successfulRetries += row.accepted;
        if (group === 'independent_users' && row.redis_token_rejections > 0) failed.push('fresh_user_token_rejected:' + key);
        const exhausted = row.outcomes['200/2004'] || 0;
        soldOut += exhausted;
        if (scarce && (!exhausted || row.accepted + exhausted !== row.sent)) incomplete.push('missing_clean_sellout:' + key);
        if (!scarce && exhausted > 0) failed.push('early_sellout:' + key);
      }
    }
  }
  if (phase.repeated_user?.exceeded_shared_budget) failed.push('shared_token_budget_exceeded');
  if (repeated && successfulRetries < 2) incomplete.push('idempotent_retry_unobserved');
  if (repeated && !phase.repeated_user?.overload_observed_within_budget) incomplete.push('shared_token_budget_unproven');
  if (phase.mode === 'dual') {
    const attempts = phase.shared_debit?.attempts ?? [];
    if (phase.shared_debit?.witnessed !== true || !attempts.some(a => a.first && a.receipt_read && a.second && a.fresh
        && sharedDebit(a.first, a.receipt_read, a.second, a.fresh))) {
      incomplete.push('cross_gateway_debit_unproven');
    }
    for (const [index, attempt] of attempts.entries()) {
      for (const part of ['first', 'receipt_read', 'second', 'fresh']) {
        const sample = attempt[part];
        const where = 'shared_debit/' + index + '/' + part;
        if (!sample) { incomplete.push('missing_probe:' + where); continue; }
        const outcome = sample.http + '/' + (sample.code ?? 'empty');
        classify(outcome, 1, where, probeResponseCounts);
        if (outcome !== '200/0') incomplete.push('unclean_probe:' + where);
      }
    }
  }
  if (skew && (phase.independent_cohorts.length !== 8 || phase.independent_cohort_jain == null
      || phase.independent_cohorts.some(c => !c.offered || !c.accepted))) incomplete.push('independent_cohort_coverage');
  if (scarce && (phase.inventory[0]?.expected_stock !== scarceStock || phase.inventory[0]?.remaining !== 0
      || phase.unique_positive_receipts !== scarceStock || phase.db_orders !== scarceStock
      || soldOut !== phase.offered - scarceStock)) incomplete.push('sellout_boundary_unproven');
  return { accounting_verified: conserved, status: failed.length ? 'failed' : incomplete.length ? 'insufficient_evidence' : 'observed',
    failed, incomplete, sold_out_responses: soldOut, response_counts: responseCounts, probe_response_counts: probeResponseCounts };
}

async function run(dependencies = require('./capacity.cjs'), env = process.env) {
  const { stockActivity, credential, query, closeClients, state } = dependencies;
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
    const remaining = response.headers.get('x-ratelimit-remaining');
    return { status: response.status, json, body: text, remaining: remaining !== null && /^\d+$/.test(remaining) ? Number(remaining) : null,
      policy: tokenPolicy(response.headers) };
  }
  const gauges = async port => {
    const { status, body } = await get(port, scrapePath);
    if (status !== 200) throw new Error('Gauge scrape on ' + port + ' returned ' + status);
    return { port, ...readGauges(body) };
  };
  const ready = () => waitForGateways(async port => {
    const [health, gauge] = await Promise.all([get(port, '/actuator/health'), gauges(port)]);
    if (health.status !== 200 || health.json.status !== 'UP') throw new Error('Gateway health is not UP');
    if (gauge.kafka_admitting !== 1) throw new Error('Gateway Kafka guard is not admitting');
    return { health: health.json.status, limit: gauge.limit, kafka_admitting: gauge.kafka_admitting };
  }, memory);
  async function reconcile(ids, stock, receipts) {
    const until = Date.now() + 30000;
    let inventory;
    do {
      memory();
      inventory = [];
      for (const id of ids) {
        const item = checkActivity(id, stock, receipts, capture({ activityId: id, stock, attempts: [] }));
        const sold = await query('SELECT sold_count FROM mall_seckill.seckill_activity WHERE id=' + id);
        item.db_sold_count = /^\d+$/.test(sold) ? Number(sold) : null;
        item.conserved = item.conserved && item.db_sold_count === item.db_orders && item.db_sold_count + item.remaining === stock;
        inventory.push(item);
      }
      if (inventory.every(item => item.conserved)) break;
      await sleep(300);
    } while (Date.now() < until);
    return inventory;
  }
  async function probeSharedDebit(progress) {
    const stock = 8, id = await stockActivity(stock, abort.signal);
    const receipts = new Map(), ownerReceipts = new Map();
    const probe = progress.shared_debit = { activity: id, witnessed: false, attempts: [] };
    function headers(user) {
      return { Authorization: 'Bearer ' + credential(user), 'Idempotency-Key': 'fair-' + id + '-' + user };
    }
    async function debit(port, user) {
      memory();
      const r = await get(port, '/api/seckill/' + id + '/buy', { method: 'POST', headers: headers(user) });
      const confirmed = r.status === 200 && r.json.code === 0;
      const order = confirmed ? r.json.data : null;
      if (confirmed) {
        if (typeof order !== 'string' || !/^[1-9]\d{0,18}$/.test(order)) throw new Error('Invalid shared-bucket probe receipt');
        const owner = id + '/' + user;
        if (receipts.has(order) && receipts.get(order) !== owner) throw new Error('Shared-bucket probe receipt owner changed');
        if (ownerReceipts.has(owner) && ownerReceipts.get(owner) !== order) throw new Error('Shared-bucket retry returned a different order');
        receipts.set(order, owner);
        ownerReceipts.set(owner, order);
      }
      return { port, user, http: r.status, code: r.json.code, order, policy: r.policy, remaining: r.remaining };
    }
    for (let i = 0; i < 4 && !probe.witnessed; i++) {
      const user = 79_000_000 + i * 2;
      const attempt = {};
      probe.attempts.push(attempt);
      attempt.first = await debit(ports[i % 2], user);
      const peer = ports[1 - i % 2];
      memory();
      const read = await get(peer, '/api/seckill/' + id + '/receipt', { headers: headers(user) });
      attempt.receipt_read = { port: peer, user, http: read.status, code: read.json.code, order: read.json.data,
        policy: read.policy, remaining: read.remaining };
      attempt.second = await debit(peer, user);
      attempt.fresh = await debit(attempt.second.port, user + 1);
      probe.witnessed = attempt.witnessed = sharedDebit(attempt.first, attempt.receipt_read, attempt.second, attempt.fresh);
    }
    [probe.inventory] = await reconcile([id], stock, receipts);
  }
  const report = { started_at: new Date().toISOString(), target_qps: rate, planned_per_phase: count,
    status: 'running', receipt_and_inventory_verified: false, fairness_evidence_complete: false, phases: [] };
  async function scenario(progress, index) {
    const { mode, activity_ids: ids, outcomes, paired_samples: samples } = progress;
    if (mode === 'dual') {
      progress.step = 'shared_token_debit';
      await probeSharedDebit(progress);
      progress.step = 'fixtures';
    }
    const stock = mode === 'scarce' ? scarceStock : count + 8;
    const targetRate = mode === 'scarce' ? 8 : rate;
    ids.push(await stockActivity(stock, abort.signal));
    if (mode === 'skew') ids.push(await stockActivity(stock, abort.signal));
    const tasks = opportunities(mode, progress.offered, 70_000_000 + index * 10_000);
    const jwts = new Map(tasks.map(row => [row.user, null]));
    for (const user of jwts.keys()) jwts.set(user, credential(user));
    const receipts = new Map(), ownerReceipts = new Map(), pending = new Set();
    const cohort = Array.from({ length: 8 }, () => ({ offered: 0, launched: 0, accepted: 0, transport: 0 }));
    for (const task of tasks) {
      const row = outcomes[cellKey(task)] ??= { planned: 0, sent: 0, client_drops: 0, accepted: 0, http429: 0,
        redis_token_rejections: 0, bucket_responses: 0, policies: new Set(), outcomes: {} };
      row.planned++;
      if (mode === 'skew') cohort[task.cohort].offered++;
    }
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
      const k = cellKey(task);
      const row = outcomes[k];
      row.sent++;
      if (mode === 'skew') cohort[task.cohort].launched++;
      if (!latencies.has(k)) latencies.set(k, []);
      const sentAt = performance.now();
      let result;
      try {
        result = await get(task.port, '/api/seckill/' + id + '/buy', { method: 'POST',
          headers: { Authorization: 'Bearer ' + jwts.get(task.user), 'Idempotency-Key': 'fair-' + id + '-' + task.user } });
      } catch (error) {
        abort.signal.throwIfAborted();
        row.outcomes.transport = (row.outcomes.transport || 0) + 1;
        if (mode === 'skew') cohort[task.cohort].transport++;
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
        const delay = start + 1000 * i / targetRate - performance.now();
        if (delay > 0) await sleep(delay);
        memory();
        if (pending.size >= 96 || delay < -200) {
          progress.client_drops++;
          outcomes[cellKey(task)].client_drops++;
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
    progress.inventory = await reconcile(ids, stock, receipts);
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
    return { mode, activity_ids: ids, target_qps: targetRate, offered: tasks.length, launched, client_drops, peak_client_inflight,
      measured_client_qps: +(1000 * launched / duration).toFixed(2), shared_source_address: '127.0.0.1',
      outcomes: reportOutcomes(outcomes),
      unique_positive_receipts: receipts.size, db_orders: stocks.reduce((n, x) => n + x.db_orders, 0),
      positive_receipts_missing: stocks.reduce((n, x) => n + x.positive_receipts_missing, 0),
      unreported_db_orders: stocks.reduce((n, x) => n + x.unreported_db_orders, 0), inventory: stocks,
      gauges: sampled.gateways, maximum_sampled_cluster_inflight: sampled.maximum_sampled_cluster_inflight,
      concurrency: sampled, independent_cohorts: rates.length ? cohort : [], independent_cohort_jain: rates.length ? jain(rates) : null,
      readiness: progress.readiness, shared_debit: progress.shared_debit, repeated_user: repeated };
  }
  let progress;
  try {
    if (!Number.isInteger(count) || count < 160 || count > 3000 || !Number.isInteger(rate)
        || rate < 40 || rate > 750 || !Number.isFinite(reserve) || reserve <= 0) throw new Error('Invalid fairness workload');
    report.readiness = await ready();
    for (const [idx, mode] of ['single', 'dual', 'skew', 'scarce'].entries()) {
      progress = { mode, step: 'fixtures', activity_ids: [], offered: mode === 'scarce' ? scarceRequests : count, launched: 0, client_drops: 0,
        peak_client_inflight: 0, unique_positive_receipts: 0, outcomes: {}, paired_samples: [], inventory: [] };
      progress.readiness = idx === 0 ? report.readiness : await ready();
      const phase = await scenario(progress, idx);
      phase.evidence = phaseEvidence(phase);
      report.phases.push(phase);
      progress = null;
    }
    report.receipt_and_inventory_verified = report.phases.every(p => p.evidence.accounting_verified);
    report.fairness_evidence_complete = report.phases.every(p => p.evidence.status === 'observed');
    if (!report.fairness_evidence_complete) {
      const rejected = report.phases.filter(p => p.evidence.status !== 'observed');
      report.status = rejected.some(p => p.evidence.status === 'failed') ? 'failed' : 'insufficient_evidence';
      throw new Error(rejected.map(p => p.mode + ': ' + [...p.evidence.failed, ...p.evidence.incomplete].join(', ')).join(' / '));
    }
    report.status = 'observed';
  } catch (error) {
    if (report.status === 'running') report.status = 'interrupted';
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
  console.log(JSON.stringify({ receipt_and_inventory_verified: report.receipt_and_inventory_verified,
    fairness_evidence_complete: report.fairness_evidence_complete,
    phases: report.phases.map(p => ({ mode: p.mode, qps: p.measured_client_qps, unique: p.unique_positive_receipts })) }));
}

if (require.main === module) run().catch(error => { console.error(error.message); process.exitCode = 1; });
module.exports = { opportunities, sharedDebit, phaseEvidence, jain, run };
