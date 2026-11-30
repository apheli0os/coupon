const http = require('node:http');
const { execFile } = require('node:child_process');
const { createHmac } = require('node:crypto');
const { readFileSync, writeFileSync } = require('node:fs');
const { performance } = require('node:perf_hooks');
const { freemem } = require('node:os');
const { promisify } = require('node:util');
const { join } = require('node:path');
const state = require('./state-path.cjs');
const { auditStage, receiptId } = require('./capacity-audit.cjs');
const { startClientMetrics } = require('./capacity-client-metrics.cjs');
const { readHistogram, histogramDelta } = require('./capacity-histograms.cjs');
const { setTimeout: delay } = require('node:timers/promises');

const runCommand = promisify(execFile);
const secrets = Object.fromEntries(readFileSync(join(state, 'local.env'), 'ascii').trim().split(/\r?\n/)
  .map((line) => line.split('=')));
const gateway = 33180;
const orderPort = 33183;
const maxClientInFlight = Number(process.env.BENCH_CLIENT_INFLIGHT || 768);
if (!Number.isInteger(maxClientInFlight) || maxClientInFlight < 256 || maxClientInFlight > 4096) throw new Error('Invalid client in-flight limit');
const agent = new http.Agent({ keepAlive: true, maxSockets: maxClientInFlight });
const probeAgent = new http.Agent({ keepAlive: true, maxSockets: 80 });
const mysql = process.env.BENCH_MYSQL_CLI || 'mysql';
const admissionBudget = 100;
const visibilityBudget = 2000;
const diagnose = process.env.BENCH_DIAGNOSTICS === '1';
let userBase = 89_000_000;
const resume = process.argv.includes('--resume');
const report = resume ? JSON.parse(readFileSync(join(state, 'capacity.json'), 'utf8'))
  : { started_at: new Date().toISOString(), stages: [] };
const reserveGiB = Number(process.env.BENCH_FREE_GIB || 4);
if (!Number.isFinite(reserveGiB) || reserveGiB <= 0) throw new Error('Invalid BENCH_FREE_GIB');
const freeGiB = () => freemem() / 1024 ** 3;

function credential(userId, role = 'USER') {
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
  const now = Math.floor(Date.now() / 1000);
  const head = encode({ alg: 'HS512' });
  const claims = encode({ sub: String(userId), userId, role, iat: now, exp: now + 7200, jti: 'bench-' + userId });
  const unsigned = head + '.' + claims;
  return unsigned + '.' + createHmac('sha512', secrets.BENCH_JWT_SECRET).update(unsigned).digest('base64url');
}

function request(port, path, jwt, body, pool = agent, method = 'GET', requestId, signal) {
  return new Promise((resolve, reject) => {
    const payload = body == null ? null : Buffer.from(JSON.stringify(body));
    const headers = jwt ? { Authorization: 'Bearer ' + jwt } : {};
    if (requestId) headers['Idempotency-Key'] = requestId;
    if (payload) {
      headers['Content-Type'] = 'application/json';
      headers['Content-Length'] = payload.length;
    }
    const req = http.request({ hostname: '127.0.0.1', port, path, method, headers, agent: pool, signal }, (res) => {
      if (res.headers['content-type']?.startsWith('application/octet-stream')) {
        const blocks = [];
        res.on('data', block => blocks.push(block));
        res.on('error', reject);
        res.on('end', () => resolve({ http: res.statusCode, bytes: Buffer.concat(blocks) }));
        return;
      }
      let text = '';
      res.setEncoding('utf8');
      res.on('data', (chunk) => { text += chunk; });
      res.on('error', reject);
      res.on('end', () => {
        let json;
        try { json = JSON.parse(text); } catch { json = {}; }
        resolve({ http: res.statusCode, json, text, traceId: res.headers['x-trace-id'], retryAfter: res.headers['retry-after'] });
      });
    });
    req.setTimeout(3000, () => req.destroy(new Error('timeout')));
    req.on('error', reject);
    req.end(payload);
  });
}

function percentile(values, percent) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return +sorted[Math.ceil(sorted.length * percent / 100) - 1].toFixed(2);
}

async function metric(name, tags = '', port = gateway) {
  const { json } = await request(port, '/actuator/metrics/' + name + tags, null, null, probeAgent);
  return json.measurements?.[0]?.value ?? null;
}

async function admissionRejections() {
  const reasons = ['concurrency', 'backlog'];
  return Object.fromEntries(await Promise.all(reasons.map(async reason => {
    const tags = '?tag=route:seckill-buy&tag=reason:' + reason;
    return [reason, await metric('mall.gateway.adaptive.rejected', tags)];
  })));
}

async function stockActivity(stock, signal) {
  const stamp = Date.now().toString();
  const token = credential(userBase++, 'ADMIN');
  const time = (delta) => new Date(Date.now() + (8 * 3600 + delta) * 1000).toISOString().slice(0, 19).replace('T', ' ');
  const created = await request(gateway, '/api/seckill/activities', token, {
    name: 'Capacity ' + stamp, productCode: 'BENCH-' + stamp, productName: 'Benchmark item',
    seckillPrice: 1, originalPrice: 10, totalStock: stock, startTime: time(-60), endTime: time(7200),
  }, probeAgent, 'POST', undefined, signal);
  const id = String(created.json.data);
  if (created.json.code !== 0 || !/^\d+$/.test(id)) {
    throw new Error('Activity creation failed: HTTP ' + created.http + ', code ' + created.json.code);
  }
  const published = await request(gateway, '/api/seckill/activities/' + id + '/publish', token, {}, probeAgent, 'POST', undefined, signal);
  if (published.json.code !== 0) {
    throw new Error('Activity publish failed: ' + JSON.stringify(published));
  }
  return id;
}

async function query(sql) {
  const { stdout } = await runCommand(mysql,
    ['--host=127.0.0.1', '--port=33406', '--user=root', '--batch', '--skip-column-names', '--connect-timeout=2', '-e', sql],
    { env: { ...process.env, MYSQL_PWD: secrets.BENCH_DB_PASSWORD }, timeout: 10000, windowsHide: true });
  return stdout.trim();
}

async function dbActivity(id, withTimings = false) {
  const sql = 'SELECT COUNT(*),COUNT(DISTINCT user_id),COUNT(DISTINCT order_id) '
    + 'FROM mall_order.seckill_order WHERE activity_id=' + id
    + '; SELECT sold_count FROM mall_seckill.seckill_activity WHERE id=' + id
    + '; SELECT COUNT(*),COALESCE(SUM(retry_at IS NOT NULL),0) FROM mall_seckill.seckill_admission_receipt WHERE activity_id=' + id
    + '; SELECT remaining,frozen FROM mall_seckill.seckill_admission_inventory WHERE activity_id=' + id;
  const statements = "; SELECT IF(DIGEST_TEXT LIKE 'INSERT%', 'insert', 'lookup'),SUM(COUNT_STAR),SUM(SUM_TIMER_WAIT)/1e12 "
    + "FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='mall_order' AND "
    + "(REPLACE(DIGEST_TEXT,CHAR(96),'') LIKE 'INSERT INTO seckill_order (%' OR "
    + "REPLACE(DIGEST_TEXT,CHAR(96),'') LIKE 'SELECT %FROM seckill_order WHERE order_id = %') GROUP BY 1";
  const [orderRow, sales, receiptRow, inventoryRow, ...digests] = (await query(withTimings ? sql + statements : sql)).split(/\r?\n/);
  const [rows, users, ids] = orderRow.split(/\s+/).map(Number);
  const [receipts, unsettled_receipts] = receiptRow.split(/\s+/).map(Number);
  const [remaining, frozen] = (inventoryRow || '').split(/\s+/).map(Number);
  const database = { rows, users, ids, sold: Number(sales), receipts, unsettled_receipts, remaining, frozen };
  if (withTimings) database.sql = Object.fromEntries(digests.map(row => {
    const [name, count, seconds] = row.split('\t');
    return [name, { count: Number(count), seconds: Number(seconds) }];
  }));
  return database;
}

async function consumerSample() {
  const timers = ['mall_order_consumer_to_commit_seconds', 'jvm_gc_pause_seconds', 'hikaricp_connections_acquire_seconds'];
  const families = [...timers.flatMap(name => [name + '_count', name + '_sum']),
    'kafka_consumer_commit_sync_time_ns_total', 'kafka_consumer_coordinator_rebalance_total',
    'kafka_consumer_coordinator_commit_total', 'process_cpu_usage', 'system_cpu_usage'];
  const response = await request(orderPort, '/actuator/prometheus?includedNames=' + families.join(','), null, null, probeAgent);
  if (response.http !== 200) throw new Error('Missing diagnostic metrics');
  const sums = {};
  for (const line of response.text.split('\n')) {
    const name = line.slice(0, line.indexOf('{'));
    if (name.startsWith('kafka_consumer_') && !/\bclient_id="consumer-order-admission-v2-group-\d+"/.test(line)) continue;
    const value = Number(line.slice(line.lastIndexOf(' ') + 1));
    if (!Number.isFinite(value)) continue;
    if (families.includes(name)) {
      sums[name] = (sums[name] ?? 0) + value;
    }
  }
  return sums;
}

async function partitionSample() {
  const name = 'mall_gateway_adaptive_kafka_partition_lag';
  const response = await request(gateway, '/actuator/prometheus?includedNames=' + name, null, null, probeAgent);
  if (response.http !== 200) throw new Error('Missing partition metrics');
  return Object.fromEntries(response.text.split('\n').filter(line => line.startsWith(name + '{')).map(line =>
    [line.match(/\bpartition="(\d+)"/)[1], Number(line.slice(line.lastIndexOf(' ') + 1))]));
}

async function redisStock(id) {
  const keys = Array.from({ length: 16 }, (_, index) => 'seckill:{' + id + '}:stock:' + index);
  const { stdout } = await runCommand('docker',
    ['exec', 'mall-chain-bench-redis-1', 'redis-cli', '--raw', 'MGET', ...keys],
    { timeout: 4000, windowsHide: true });
  const values = stdout.replace(/\r/g, '').replace(/\n$/, '').split('\n');
  if (values.length !== 16 || values.some((value) => !/^\d+$/.test(value))) {
    throw new Error('Expected 16 written Redis bucket keys');
  }
  return values.map(Number);
}

async function visible(orderId, jwt, sentAt) {
  while (performance.now() - sentAt < 6000) {
    try {
      const { json } = await request(gateway, '/api/orders/' + encodeURIComponent(orderId), jwt, null, probeAgent);
      if (json.code === 0 && json.data.orderId === orderId) {
        const elapsed = performance.now() - sentAt;
        observe('visible', elapsed);
        return elapsed;
      }
    } catch {
      await delay(100);
      continue;
    }
    await delay(80);
  }
  missingVisible++;
  return null;
}

const commitTimers = ['mall_order_send_to_commit', 'mall_order_send_to_consumer', 'mall_order_consumer_to_commit'];
const admissionStages = ['transaction_begin', 'inventory_lock', 'purchase_context', 'sql_writes',
  'redis_projection', 'transaction_end', 'inventory_hold_proxy'];

async function admissionHistogramSnapshot() {
  const name = 'mall_seckill_admission_path';
  const included = [name + '_seconds_bucket', name + '_seconds_sum'].join(',');
  const response = await request(33182, '/actuator/prometheus?includedNames=' + included, null, null, probeAgent);
  if (response.http !== 200) throw new Error('Missing seckill admission metrics');
  const lines = response.text.split('\n');
  return Object.fromEntries(admissionStages.map(stage => [stage, readHistogram(lines, name, stage)]));
}

async function timingSnapshot() {
  const response = await request(orderPort, '/actuator/prometheus', null, null, probeAgent);
  if (response.http !== 200) throw new Error('Missing order metrics');
  const lines = response.text.split('\n');
  const timers = Object.fromEntries(commitTimers.map(name => [name, readHistogram(lines, name)]));
  const clients = {};
  const topicClients = {};
  const values = {};
  const metrics = new Set(['kafka_consumer_commit_sync_time_ns_total', 'kafka_consumer_coordinator_commit_total',
    'kafka_consumer_fetch_manager_records_consumed_total', 'hikaricp_connections_acquire_seconds_sum',
    'hikaricp_connections_acquire_seconds_count', 'mall_order_consumer_to_commit_seconds_sum']);
  for (const line of lines) {
    const name = line.slice(0, line.indexOf('{'));
    if (!metrics.has(name)) continue;
    const client = line.match(/\bclient_id="(consumer-order-admission-v2-group-\d+)"/)?.[1];
    if (name.startsWith('kafka_') && !client) continue;
    const value = Number(line.slice(line.lastIndexOf(' ') + 1));
    if (!Number.isFinite(value)) throw new Error('Invalid diagnostic counter ' + name);
    if (name === 'kafka_consumer_fetch_manager_records_consumed_total') {
      if (line.includes('topic="seckill-admission-v2"')) topicClients[client] = value;
      else if (!line.includes('topic="')) clients[client] = value;
      continue;
    }
    values[name] = (values[name] || 0) + value;
  }
  const fetched = { ...clients, ...topicClients };
  values.kafka_consumer_fetch_manager_records_consumed_total = Object.values(fetched)
    .reduce((total, records) => total + records, 0);
  const [commits, autoCommitChanges, lookups] = (await query("SELECT COALESCE(SUM(IF(DIGEST_TEXT='COMMIT',COUNT_STAR,0)),0),"
    + "COALESCE(SUM(IF(DIGEST_TEXT LIKE 'SET %autocommit%',COUNT_STAR,0)),0),"
    + "COALESCE(SUM(IF(REPLACE(DIGEST_TEXT,CHAR(96),'') LIKE 'SELECT %FROM seckill_order WHERE order_id = %',COUNT_STAR,0)),0) "
    + "FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='mall_order'"))
    .split(/\s+/).map(Number);
  values.order_schema_explicit_commits = commits;
  values.order_schema_set_autocommit = autoCommitChanges;
  values.order_primary_key_lookups = lookups;
  const lockSamples = await query(
    "SELECT LOWER(VARIABLE_NAME),VARIABLE_VALUE FROM performance_schema.global_status "
    + "WHERE VARIABLE_NAME IN ('Innodb_row_lock_time','Innodb_row_lock_waits') "
    + "UNION ALL SELECT 'inventory_for_update_count',COALESCE(SUM(COUNT_STAR),0) "
    + "FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='mall_seckill' "
    + "AND DIGEST_TEXT LIKE 'SELECT%seckill_admission_inventory%FOR UPDATE%' "
    + "UNION ALL SELECT 'inventory_for_update_microseconds',FLOOR(COALESCE(SUM(SUM_TIMER_WAIT),0)/1000000) "
    + "FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='mall_seckill' "
    + "AND DIGEST_TEXT LIKE 'SELECT%seckill_admission_inventory%FOR UPDATE%'");
  const locks = Object.fromEntries(lockSamples.split(/\r?\n/).map(line => {
    const [name, value] = line.split('\t');
    if (!/^\d+$/.test(value)) throw new Error('Invalid MySQL lock diagnostic ' + name);
    return [name, Number(value)];
  }));
  return { timers, values, clients: fetched, locks };
}

function counterDelta(before, after) {
  for (const name of Object.keys(before)) {
    if (before[name] > 0 && !Object.hasOwn(after, name)) throw new Error('Counter disappeared during stage: ' + name);
  }
  return Object.fromEntries(Object.entries(after).map(([name, value]) => {
    const delta = value - (before[name] ?? 0);
    if (delta < 0) throw new Error('Counter reset during stage: ' + name);
    return [name, delta];
  }));
}

async function stage(rate, seconds, phase, sampleVisibility = true) {
  if (freeGiB() < reserveGiB + 0.5) throw new Error('Insufficient free host RAM to start stage');
  const planned = rate * seconds;
  const initialStock = planned + 300;
  const delayArg = process.argv.find(arg => arg.startsWith('--insert-delay-ms='));
  const insertDelay = delayArg ? Number(delayArg.split('=')[1]) : 0;
  if (!Number.isInteger(insertDelay) || insertDelay < 0 || insertDelay > 25 || (insertDelay && phase !== 'calibration')) {
    throw new Error('Insert delay requires calibration mode and an integer from 0 to 25 ms');
  }
  const activityId = await stockActivity(initialStock);
  try {
    return await measureActivity(rate, seconds, phase, sampleVisibility, activityId, initialStock, insertDelay);
  } finally {
    if (insertDelay) await query('DROP TRIGGER IF EXISTS mall_order.bench_delay_' + activityId);
  }
}

async function measureActivity(rate, seconds, phase, sampleVisibility, activityId, initialStock, insertDelay) {
  const planned = rate * seconds;
  const buyPath = '/api/seckill/' + activityId + '/buy';
  const firstUser = userBase;
  const acknowledged = new BigUint64Array(planned);
  const unknown = new Uint8Array(planned);
  const identities = Array.from({ length: planned }, () => credential(userBase++));
  const sampleEvery = Math.max(1, Math.floor(rate / 10));
  const counters = {};
  const latencies = [];
  const visibility = [];
  const visibleWindows = new Map();
  const timeline = [];
  let accepted = 0;
  let scheduled = 0;
  let active = 0;
  let maxActive = 0;
  let pulses;
  let nextMemoryCheck = 0;
  let memoryStopped = false;
  let minFreeGiB = freeGiB();
  const timingBefore = await timingSnapshot();
  const admissionBefore = diagnose ? await admissionHistogramSnapshot() : null;
  const rejectedBefore = diagnose ? await admissionRejections() : null;
  const receiptRejectedBefore = diagnose ? await metric('mall.seckill.admission.backlog.rejected', '', 33182) : null;
  if (freeGiB() < reserveGiB + 0.5) throw new Error('Insufficient free host RAM after preparing the stage');
  let injected;
  if (insertDelay) {
    const [from, until] = (await query('SELECT UTC_TIMESTAMP(6) + INTERVAL 4 SECOND, UTC_TIMESTAMP(6) + INTERVAL 14 SECOND')).split('\t');
    await query('USE mall_order; CREATE TRIGGER bench_delay_' + activityId + ' BEFORE INSERT ON seckill_order '
      + "FOR EACH ROW DO IF(NEW.activity_id=" + activityId + " AND UTC_TIMESTAMP(6) BETWEEN '" + from + "' AND '"
      + until + "', SLEEP(" + insertDelay / 1000 + '), 0)');
    injected = { insert_delay_ms: insertDelay, from_utc: from, until_utc: until };
  }
  const clientMeter = startClientMetrics(rate, planned, () => ({
    scheduled, skipped: counters.client_skipped ?? 0, active,
  }));
  const start = clientMeter.start;

  async function sample() {
    const [lag, admitting, limit, database, consumer, partitions] = await Promise.all([
      metric('mall.gateway.adaptive.kafka.lag'),
      metric('mall.gateway.adaptive.kafka.admitting'),
      metric('mall.gateway.adaptive.limit', '?tag=route:seckill-buy'),
      dbActivity(activityId, diagnose),
      diagnose ? consumerSample() : undefined,
      diagnose ? partitionSample() : undefined,
    ]);
    return { t_s: +((performance.now() - start) / 1000).toFixed(3), lag, admitting, limit, ...database,
      scheduled, accepted, consumer, partitions };
  }

  const monitor = new AbortController();
  const monitorRun = (async () => {
    while (!monitor.signal.aborted) {
      try {
        timeline.push(await sample());
        await delay(1000, undefined, { signal: monitor.signal });
      } catch (error) {
        if (error.name !== 'AbortError') {
          timeline.push({ t_s: (performance.now() - start) / 1000, error: error.message });
          await delay(1000);
        }
      }
    }
  })();

  const windowEnd = new AbortController();
  const windowSnapshot = delay(seconds * 1000, undefined, { signal: windowEnd.signal })
    .catch(error => { if (error.name !== 'AbortError') throw error; }).then(sample);
  const { finish, clientMetrics } = await new Promise((resolve) => {
    const increment = (label) => { counters[label] = (counters[label] ?? 0) + 1; };
    const finished = () => {
      active--;
      if (!pulses && active === 0) resolve(performance.now());
    };
    pulses = setInterval(() => {
      const elapsed = performance.now() - start;
      if (elapsed >= nextMemoryCheck) {
        minFreeGiB = Math.min(minFreeGiB, freeGiB());
        memoryStopped = minFreeGiB < reserveGiB;
        nextMemoryCheck = elapsed + 500;
      }
      const due = Math.min(planned, Math.floor(elapsed * rate / 1000));
      while (!memoryStopped && scheduled < due) {
        const requestNumber = scheduled++;
        const jwt = identities[requestNumber];
        if (active >= maxClientInFlight) {
          increment('client_skipped');
          continue;
        }
        active++;
        const sentAt = performance.now();
        request(gateway, buyPath, jwt, null, agent, 'POST', 'cap-' + activityId + '-' + requestNumber).then(({ http: status, json }) => {
          if (status === 200 && json.code === 0 && receiptId(json.data)) {
            acknowledged[requestNumber] = BigInt(json.data);
            accepted++;
            const elapsed = performance.now() - sentAt;
            latencies.push(elapsed);
            observe('admission', elapsed);
            increment('accepted');
            if (sampleVisibility && requestNumber % sampleEvery === 0) {
              const probe = visible(String(json.data), jwt, sentAt);
              visibility.push(probe);
              const from = Math.floor((sentAt - start) / 5000) * 5;
              if (!visibleWindows.has(from)) visibleWindows.set(from, []);
              visibleWindows.get(from).push(probe);
            }
          } else {
            if (status >= 500 || json.code === 500 || (status === 200 && json.code == null)) unknown[requestNumber] = 1;
            increment(status === 200 && json.code === 0 ? 'invalid_positive_receipt' : 'http_' + status + '_biz_' + (json.code ?? 'none'));
          }
        }, (error) => {
          unknown[requestNumber] = 1;
          increment('transport_' + (error.code ?? error.message));
        }).finally(finished);
      }
      maxActive = Math.max(maxActive, active);
      clientMeter.markInflight(active);
      if (memoryStopped || scheduled === planned) {
        if (memoryStopped) windowEnd.abort();
        clearInterval(pulses);
        pulses = undefined;
        if (active === 0) resolve(performance.now());
      }
    }, 5);
  }).then(finish => ({ finish, clientMetrics: clientMeter.finish(finish) })).finally(clientMeter.close);

  monitor.abort();
  await monitorRun;
  const atFinish = await windowSnapshot;
  const visibleTimes = await Promise.all(visibility);
  let settled = await dbActivity(activityId);
  const settleDeadline = performance.now() + 15000;
  while ((settled.rows < accepted || settled.sold < accepted || settled.unsettled_receipts > 0) && performance.now() < settleDeadline) {
    await delay(400);
    settled = await dbActivity(activityId);
  }
  const buckets = await redisStock(activityId);
  const left = buckets.reduce((sum, current) => sum + current, 0);
  const elapsed = (finish - start) / 1000;
  const lagPoints = [...timeline, atFinish].filter((point) => point.lag != null);
  const visibilityP99 = percentile(visibleTimes.filter(Number.isFinite), 99);
  const admissionP99 = percentile(latencies, 99);
  const timingAfter = await timingSnapshot();
  const admissionAfter = diagnose ? await admissionHistogramSnapshot() : null;
  const receiptAudit = await auditStage(query, activityId, firstUser, acknowledged, unknown, settled);
  const components = Object.fromEntries(commitTimers.map((name) =>
    [name, histogramDelta(timingBefore.timers[name], timingAfter.timers[name])]));
  const row = {
    consumer_counters: counterDelta(timingBefore.values, timingAfter.values),
    mysql_lock_counters: counterDelta(timingBefore.locks, timingAfter.locks),
    fetched_by_client: counterDelta(timingBefore.clients, timingAfter.clients),
    components, phase, activity_id: activityId, rate, duration_s: +elapsed.toFixed(3), planned, outcomes: counters, injected,
    memory_stopped: memoryStopped, scheduled, minimum_free_gib: +minFreeGiB.toFixed(2),
    accepted_rps: +(accepted / elapsed).toFixed(2), committed_during_window: atFinish.rows,
    committed_window_rps: +(atFinish.rows / atFinish.t_s).toFixed(2),
    admission_p99_ms: admissionP99, visible_sample: visibleTimes.length,
    visible_p99_ms: visibilityP99, visible_missing: visibleTimes.filter((value) => value == null).length,
    settled, receipt_audit: receiptAudit, stock_left: left, initial_stock: initialStock, max_client_inflight: maxActive,
    client_metrics: clientMetrics,
    max_lag: lagPoints.length ? Math.max(...lagPoints.map((point) => point.lag)) : null,
    final_sampled_lag: atFinish.lag, timeline,
  };
  if (diagnose) {
    row.admission_path = Object.fromEntries(admissionStages.map(stage =>
      [stage, histogramDelta(admissionBefore[stage], admissionAfter[stage])]));
    const rejectedAfter = await admissionRejections();
    const receiptRejectedAfter = await metric('mall.seckill.admission.backlog.rejected', '', 33182);
    row.receipt_backlog_rejections = receiptRejectedAfter == null || receiptRejectedBefore == null ? null
      : receiptRejectedAfter - receiptRejectedBefore;
    row.gateway_rejections = Object.fromEntries(Object.keys(rejectedAfter).map(reason => [
      reason, rejectedBefore[reason] == null || rejectedAfter[reason] == null ? null
        : rejectedAfter[reason] - rejectedBefore[reason]
    ]));
  }
  row.visibility_by_send_window = [];
  const finalSendWindow = Math.max(Math.floor((seconds - 1) / 5) * 5, ...visibleWindows.keys());
  for (let from = 0; from <= finalSendWindow; from += 5) {
    const times = await Promise.all(visibleWindows.get(from) ?? []);
    const observed = times.filter(Number.isFinite);
    row.visibility_by_send_window.push({ from_s: from, probes: times.length, missing: times.length - observed.length,
      over_2s: observed.filter(ms => ms > visibilityBudget).length, p99_ms: percentile(observed, 99) });
  }
  row.full_windows_within_budget = row.visibility_by_send_window.filter(w => w.from_s + 5 <= seconds)
    .every(w => w.probes > 0 && w.missing === 0 && w.p99_ms != null && w.p99_ms <= visibilityBudget);
  row.accounting_passed = receiptAudit.passed && !counters.invalid_positive_receipt && settled.unsettled_receipts === 0
    && settled.rows === settled.sold && settled.ids === settled.rows && settled.users === settled.rows
    && settled.frozen === 0 && settled.remaining === left && settled.rows + left === initialStock;
  row.passes = row.accounting_passed && !memoryStopped && accepted >= planned * 0.99 && !counters.client_skipped && admissionP99 != null
    && admissionP99 <= admissionBudget && visibilityP99 != null && visibilityP99 <= visibilityBudget
    && row.visible_missing === 0 && row.full_windows_within_budget && atFinish.rows >= accepted * 0.99
    && settled.rows === accepted
    && atFinish.admitting === 1 && atFinish.lag != null && atFinish.lag <= rate * 2;
  report.stages.push(row);
  const reportFile = phase === 'calibration' ? 'calibration-' + rate + '.json'
    : phase === 'smoke' ? 'smoke.json' : 'capacity.json';
  const reportDirectory = phase === 'calibration' && process.env.BENCH_CALIBRATION_DIR
    ? process.env.BENCH_CALIBRATION_DIR : state;
  writeFileSync(join(reportDirectory, reportFile), JSON.stringify(report, null, 2) + '\n');
  const { timeline: omitted, ...summary } = row;
  console.log(JSON.stringify(summary));
  if (memoryStopped) throw new Error('Host RAM reserve reached; completed rounds can be resumed');
  return row;
}

const bounds = [0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 4, 8, 16];
const histograms = { admission: bounds.map(() => 0), visible: bounds.map(() => 0) };
const counts = { admission: 0, visible: 0 };
const sums = { admission: 0, visible: 0 };
let missingVisible = 0;
function observe(kind, milliseconds) {
  counts[kind]++;
  sums[kind] += milliseconds / 1000;
  bounds.forEach((upper, i) => { if (milliseconds <= upper * 1000) histograms[kind][i]++; });
}
const metricsServer = http.createServer((req, res) => {
  if (req.url !== '/metrics') { res.writeHead(404).end(); return; }
  let metrics = '';
  for (const kind of Object.keys(histograms)) {
    const name = 'mall_bench_' + kind + '_seconds';
    metrics += '# TYPE ' + name + ' histogram\n';
    bounds.forEach((upper, i) => { metrics += name + '_bucket{le="' + upper + '"} ' + histograms[kind][i] + '\n'; });
    metrics += name + '_bucket{le="+Inf"} ' + counts[kind] + '\n' + name + '_count ' + counts[kind] + '\n';
    metrics += name + '_sum ' + sums[kind] + '\n';
  }
  metrics += '# TYPE mall_bench_visible_missed_total counter\nmall_bench_visible_missed_total ' + missingVisible + '\n';
  res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4' }).end(metrics);
});

async function lifecycle() {
  const seconds = 960;
  const initial = seconds + 100;
  const id = await stockActivity(initial);
  const evidence = { activity_id: id, initial, accepted: 0, paid: 0, cancelled: 0, failures: [], samples: [] };
  const start = performance.now();
  let firstUnpaid;
  for (let i = 0; i < seconds; i++) {
    await delay(Math.max(0, start + i * 1000 - performance.now()));
    const jwt = credential(userBase++);
    const sentAt = performance.now();
    const buy = await request(gateway, '/api/seckill/' + id + '/buy', jwt, null, agent, 'POST');
    if (!buy.json.data || buy.json.code !== 0) { evidence.failures.push([i, buy.http, buy.json.code]); continue; }
    const oid = String(buy.json.data);
    observe('admission', performance.now() - sentAt);
    evidence.accepted++;
    if (!firstUnpaid) firstUnpaid = oid;
    if (i % 3 !== 0) {
      if (await visible(oid, jwt, sentAt) == null) throw new Error('Mixed order not visible');
      const pay = i % 3 === 1;
      const change = await request(gateway, '/api/orders/' + oid + (pay ? '/pay' : '/cancel'), jwt, null, agent, 'POST');
      if (change.json.code !== 0) throw new Error('Mixed transition failed: ' + change.json.code);
      evidence[pay ? 'paid' : 'cancelled']++;
    }
    if (i % 30 === 0) evidence.samples.push({ second: i, ...await dbActivity(id) });
  }
  for (let attempt = 0; attempt < 30; attempt++) {
    const [db, left, aggregate] = await Promise.all([dbActivity(id), redisStock(id), query(
      'SELECT SUM(status=1), SUM(status=2), SUM(status=0), SUM(status=2 AND stock_restored=1), SUM(event_flags<>0), '
      + 'MAX(IF(order_id=\'' + firstUnpaid + '\',status,NULL)) FROM mall_order.seckill_order WHERE activity_id=' + id)]);
    const [paid, cancelled, unpaid, restored, outbox, canary] = aggregate.split(/\s+/).map(Number);
    const stock = left.reduce((a, b) => a + b, 0);
    evidence.final = { ...db, paid, cancelled, unpaid, restored, outbox, canary, stock,
      automatic_closures: cancelled - evidence.cancelled };
    evidence.passes = !evidence.failures.length && db.rows === seconds && db.ids === db.rows && db.users === db.rows
      && paid === evidence.paid && cancelled > evidence.cancelled && restored === cancelled && canary === 2
      && outbox === 0 && db.sold === paid + unpaid && stock + db.sold === initial;
    if (evidence.passes) break;
    await delay(1000);
  }
  evidence.duration_s = (performance.now() - start) / 1000;
  writeFileSync(join(state, 'lifecycle.json'), JSON.stringify(evidence, null, 2));
  console.log(JSON.stringify(evidence.final));
  if (!evidence.passes) throw new Error('Lifecycle reconciliation failed');
}

async function main() {
  const readyDeadline = Date.now() + 90000;
  for (;;) {
    if (freeGiB() < reserveGiB) throw new Error('Host RAM reserve reached during service startup');
    const ready = await Promise.all([
      metric('mall.gateway.adaptive.kafka.admitting'),
      request(33182, '/actuator/health', null, null, probeAgent),
      request(orderPort, '/actuator/health', null, null, probeAgent),
      metric(process.env.BENCH_RAW == null ? 'mall.seckill.admission.backlog.admitting' : 'mall.seckill.admission.backlog.healthy', '', 33182),
    ]).catch(() => null);
    if (ready && ready[0] === 1 && ready[1].json.status === 'UP' && ready[2].json.status === 'UP' && ready[3] === 1) {
      const orderMetrics = await request(orderPort, '/actuator/prometheus', null, null, probeAgent);
      const assigned = orderMetrics.text.split('\n').filter(line =>
        line.startsWith('kafka_consumer_coordinator_assigned_partitions{')
        && /\bclient_id="consumer-order-admission-v2-group-\d+"/.test(line)
        && Number(line.slice(line.lastIndexOf(' ') + 1)) === 1);
      const lag = await metric('mall.gateway.adaptive.kafka.lag');
      if (assigned.length === 8 && lag === 0) break;
    }
    if (Date.now() > readyDeadline) throw new Error('Benchmark services or Kafka backlog guard did not become ready');
    await delay(1000);
  }

  if (process.env.BENCH_RAW != null) {
    const expected = process.env.BENCH_RAW === '1' ? 0 : 1;
    const values = await Promise.all([metric('mall.seckill.admission.backlog.enforcing', '', 33182),
      metric('mall.gateway.adaptive.enforcing', '?tag=route:seckill-buy')]);
    if (values.some(v => v !== expected)) throw new Error('Admission policy differs from requested benchmark mode: ' + JSON.stringify(values));
  }
  if (process.argv.includes('--ready')) return;
  if (process.argv.includes('--ha-load')) {
    const rate = Number(process.argv.find(v => v.startsWith('--rate='))?.slice(7) || 500);
    const result = await require('./ha-load.cjs').haLoad({ rate, state, stockActivity, credential, query, redisStock, metric,
      headroom: () => freeGiB() - reserveGiB,
      request: (port, path, jwt, method = 'GET', key) => request(port, path, jwt, null, method === 'GET' ? probeAgent : agent, method, key) });
    writeFileSync(join(state, 'ha-load-' + result.activity_id + '.json'), JSON.stringify(result, null, 2));
    if (!result.passed) throw new Error('HA drill did not reconcile');
    return;
  }
  if (process.argv.includes('--faults')) {
    const result = await require('./faults.cjs')({ stockActivity, query, dbActivity, buy: async (id) => {
      const response = await request(gateway, '/api/seckill/' + id + '/buy', credential(userBase++), null, agent, 'POST');
      if (response.json.code !== 0) throw new Error('Fault fixture was not accepted');
      return String(response.json.data);
    } });
    writeFileSync(join(state, 'faults.json'), JSON.stringify(result, null, 2));
    console.log(JSON.stringify(result));
    return;
  }
  if (process.argv.includes('--failover')) {
    const result = await require('./failover.cjs')({ stockActivity, query, dbActivity, redisStock, metric,
      openJournal: (id, stock) => require('./receipt-audit.cjs').openJournal(state, id, stock),
      headroom: () => freeGiB() - reserveGiB,
      scrape: async port => (await request(port, '/actuator/prometheus?includedNames=kafka_consumer_coordinator_assigned_partitions', null, null, probeAgent)).text,
      buy: async (id, journal) => {
        const userId = userBase++;
        const token = credential(userId);
        const requestId = journal.begin(String(userId));
        const result = await request(gateway, '/api/seckill/' + id + '/buy', token, null, agent, 'POST', requestId);
        journal.finish(requestId, result);
        return { ...result, detail: () => request(gateway, '/api/orders/' + result.json.data, token, null, probeAgent) };
      } });
    writeFileSync(join(state, 'consumer-failover.json'), JSON.stringify(result, null, 2));
    if (!result.passed) throw new Error('Consumer failover did not reconcile');
    return;
  }
  if (process.argv.includes('--lifecycle')) {
    await lifecycle();
    return;
  }
  if (process.argv.includes('--smoke')) {
    const row = await stage(10, 3, 'smoke');
    if (!row.accounting_passed || row.receipt_audit.matched !== row.planned || row.visible_sample !== row.planned
        || row.visible_missing !== 0) throw new Error('Smoke accounting failed: ' + JSON.stringify(row.outcomes));
    return;
  }
  const calibrate = process.argv.find(arg => arg.startsWith('--rate='));
  if (calibrate) {
    const rate = Number(calibrate.slice(7));
    if (!Number.isInteger(rate) || rate < 1 || rate > 1500) throw new Error('Choose an integer calibration rate from 1 to 1500');
    const seconds = Number(process.argv.find(arg => arg.startsWith('--seconds='))?.slice(10) ?? 60);
    if (!Number.isInteger(seconds) || seconds < 1 || seconds > 180) throw new Error('Choose 1 to 180 seconds');
    if (rate * seconds > 94500) throw new Error('Choose at most 94500 requests per calibration');
    await stage(rate, seconds, 'calibration');
    return;
  }
  if (!resume) await stage(100, 8, 'warmup');
  for (let round = 1; round <= 3; round++) {
    for (const rate of round % 2 ? [500, 525] : [525, 500]) {
      if (report.stages.some(row => !row.memory_stopped && row.phase === 'round-' + round && row.rate === rate)) continue;
      await stage(rate, 60, 'round-' + round);
      await delay(4000);
    }
  }
}

function closeClients() {
  agent.destroy();
  probeAgent.destroy();
}

if (require.main === module) {
  metricsServer.listen(33184, process.env.BENCH_METRICS_BIND || '127.0.0.1');
  main().catch((error) => {
    if (process.argv.includes('--ready') || process.argv.includes('--smoke')) console.log(error.message);
    else console.error(error.message);
    process.exitCode = 1;
  }).finally(() => {
    metricsServer.close();
    closeClients();
  });
}

module.exports = { stockActivity, credential, query, redisStock, partitionSample, closeClients, state,
  gatewayRequest: (path, jwt, method, requestId, signal) => request(gateway, path, jwt, null, agent, method, requestId, signal) };
