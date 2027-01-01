const http = require('node:http');
const { execFile } = require('node:child_process');
const { createHmac } = require('node:crypto');
const { readFileSync, writeFileSync } = require('node:fs');
const { performance } = require('node:perf_hooks');
const { freemem } = require('node:os');
const { promisify } = require('node:util');
const { join } = require('node:path');
const state = require('./state-path.cjs');
const { addCount, auditStage, classifyPurchase, classifyTransport } = require('./capacity-audit.cjs');
const { startClientMetrics } = require('./capacity-client-metrics.cjs');
const { readHistogram, histogramDelta } = require('./capacity-histograms.cjs');
const { auditQuietLedger, readProbe, readFields, readCutoff, recoveryReceipts } = require('./capacity-observation.cjs');
const { setTimeout: delay } = require('node:timers/promises');

const runCommand = promisify(execFile);
const secrets = Object.fromEntries(readFileSync(join(state, 'local.env'), 'ascii').trim().split(/\r?\n/)
  .map((line) => line.split('=')));
const { chainPorts } = require('./chain-ports.cjs');
const { gateway, seckill: seckillPort, order: orderPort } = chainPorts(process.env);
const maxClientInFlight = Number(process.env.BENCH_CLIENT_INFLIGHT || 768);
const buyerDeadlineMs = 3000;
if (!Number.isInteger(maxClientInFlight) || maxClientInFlight < 256 || maxClientInFlight > 4096) throw new Error('Invalid client in-flight limit');
const agent = new http.Agent({ keepAlive: true, maxSockets: maxClientInFlight });
const probeAgent = new http.Agent({ keepAlive: true, maxSockets: 80 });
const observationAgent = new http.Agent({ keepAlive: true, maxSockets: 16 });
const mysql = process.env.BENCH_MYSQL_CLI || 'mysql';
const admissionBudget = 100;
const visibilityBudget = 2000;
const diagnose = process.env.BENCH_DIAGNOSTICS === '1';
let userBase = 89_000_000;
const resume = process.argv.includes('--resume');
const smoke = process.argv.includes('--smoke');
const smokePhases = new Set(['smoke-preflight', 'smoke']);
const report = resume ? JSON.parse(readFileSync(join(state, 'capacity.json'), 'utf8'))
  : { started_at: new Date().toISOString(), stages: [] };
const reserveGiB = Number(process.env.BENCH_FREE_GIB || 4);
if (!Number.isFinite(reserveGiB) || reserveGiB <= 0) throw new Error('Invalid BENCH_FREE_GIB');
const freeGiB = () => process.platform === 'linux'
  ? Number(readFileSync('/proc/meminfo', 'ascii').match(/^MemAvailable:\s+(\d+) kB$/m)[1]) / 1024 ** 2
  : freemem() / 1024 ** 3;

function credential(userId, role = 'USER') {
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
  const now = Math.floor(Date.now() / 1000);
  const head = encode({ alg: 'HS512' });
  const claims = encode({ sub: String(userId), userId, role, iat: now, exp: now + 7200, jti: 'bench-' + userId });
  const unsigned = head + '.' + claims;
  return unsigned + '.' + createHmac('sha512', secrets.BENCH_JWT_SECRET).update(unsigned).digest('base64url');
}

function request(port, path, jwt, body, pool = agent, method = 'GET', requestId, signal, timeout = buyerDeadlineMs) {
  return new Promise((resolve, reject) => {
    const purchase = method === 'POST' && path.endsWith('/buy');
    const started = purchase ? performance.now() : 0;
    let connected = false, flushed = false, responseStarted = false, deadline;
    function finish(result) {
      clearTimeout(deadline);
      if (purchase && performance.now() - started >= timeout) fail(new Error('timeout'));
      else resolve(result);
    }
    function fail(error) {
      clearTimeout(deadline);
      if (purchase) {
        error.purchasePhase = responseStarted ? 'response_started' : flushed ? 'flushed'
          : connected || req.reusedSocket ? 'connected' : 'before_connect';
        error.purchaseSocket = req.reusedSocket ? 'reused' : req.socket ? 'new' : 'unassigned';
      }
      reject(error);
    }
    const payload = body == null ? null : Buffer.from(JSON.stringify(body));
    const headers = jwt ? { Authorization: 'Bearer ' + jwt } : {};
    if (requestId) headers['Idempotency-Key'] = requestId;
    if (payload) {
      headers['Content-Type'] = 'application/json';
      headers['Content-Length'] = payload.length;
    }
    const req = http.request({ hostname: '127.0.0.1', port, path, method, headers, agent: pool, signal }, (res) => {
      responseStarted = true;
      if (res.headers['content-type']?.startsWith('application/octet-stream')) {
        const blocks = [];
        res.on('data', block => blocks.push(block));
        res.on('error', fail);
        res.on('end', () => finish({ http: res.statusCode, bytes: Buffer.concat(blocks) }));
        return;
      }
      let text = '';
      res.setEncoding('utf8');
      res.on('data', (chunk) => { text += chunk; });
      res.on('error', fail);
      res.on('end', () => {
        let json;
        try { json = JSON.parse(text) ?? {}; } catch { json = {}; }
        finish({ http: res.statusCode, json, text, traceId: res.headers['x-trace-id'], retryAfter: res.headers['retry-after'],
          rateLimitRemaining: res.headers['x-ratelimit-remaining'], reusedSocket: req.reusedSocket });
      });
    });
    if (purchase) {
      deadline = setTimeout(() => req.destroy(new Error('timeout')), timeout);
      req.once('socket', socket => {
        if (socket.connecting) socket.once('connect', () => { connected = true; });
        else if (socket.remoteAddress) connected = true;
      });
      req.once('finish', () => { flushed = true; });
    } else {
      req.setTimeout(timeout, () => req.destroy(new Error('timeout')));
    }
    req.on('error', fail);
    req.end(payload);
  });
}

function measurementGet(port, path) {
  const timeout = 6000;
  return readProbe('GET ' + port + path + ' [' + timeout + 'ms]', async () => {
    const response = await request(port, path, null, null, observationAgent, 'GET', undefined,
      AbortSignal.timeout(timeout), timeout);
    if (response.http !== 200) throw new Error('HTTP ' + response.http);
    return response;
  });
}

function percentile(values, percent) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return +sorted[Math.ceil(sorted.length * percent / 100) - 1].toFixed(2);
}

async function metric(name, tags = '', port = gateway) {
  const { json } = await measurementGet(port, '/actuator/metrics/' + name + tags);
  const value = json.measurements?.[0]?.value;
  return Number.isFinite(value) ? value : null;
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
  }, probeAgent, 'POST', undefined, signal).catch(error => { throw new Error('Create activity via gateway ' + gateway + ': ' + error.message); });
  const id = String(created.json.data);
  if (created.json.code !== 0 || !/^\d+$/.test(id)) {
    throw new Error('Activity creation failed: HTTP ' + created.http + ', code ' + created.json.code);
  }
  const published = await request(gateway, '/api/seckill/activities/' + id + '/publish', token, {}, probeAgent, 'POST', undefined, signal)
    .catch(error => { throw new Error('Publish activity ' + id + ' via gateway ' + gateway + ': ' + error.message); });
  if (published.json.code !== 0) {
    throw new Error('Activity publish failed: ' + JSON.stringify(published));
  }
  return id;
}

async function query(sql) {
  const inCompose = process.env.BENCH_MYSQL_IN_COMPOSE === '1';
  const args = ['--host=127.0.0.1', inCompose ? '--port=3306' : '--port=33406', '--user=root', '--batch',
    '--skip-column-names', '--connect-timeout=2', '-e', sql];
  const { stdout } = await runCommand(inCompose ? 'docker' : mysql,
    inCompose ? ['exec', '-e', 'MYSQL_PWD', 'mall-chain-bench-mysql-1', 'mysql', ...args] : args,
    { env: { ...process.env, MYSQL_PWD: secrets.BENCH_DB_PASSWORD }, timeout: 10000, windowsHide: true });
  return stdout.trim();
}

async function prepareSmokeCountQuery(isSmoke, env, containerQuery = query, run = runCommand) {
  if (!isSmoke || !env.BENCH_CI_PORT_PREFIX) return containerQuery;
  const { mysql: mysqlPort } = chainPorts(env);
  const hostQuery = async sql => {
    try {
      const { stdout } = await run('mysql', ['--no-defaults', '--protocol=TCP', '--host=127.0.0.1', '--port=' + mysqlPort,
        '--user=root', '--batch', '--skip-column-names', '--connect-timeout=2', '-e', sql],
        { env: { ...env, MYSQL_PWD: secrets.BENCH_DB_PASSWORD }, timeout: 10000, windowsHide: true });
      return stdout.trim();
    } catch {
      throw new Error('Hosted smoke MySQL count query failed');
    }
  };
  const sql = 'SELECT @@server_uuid';
  const [container, host] = await Promise.allSettled([containerQuery(sql), hostQuery(sql)]);
  if (container.status !== 'fulfilled' || host.status !== 'fulfilled') {
    throw new Error('Smoke MySQL server identity probe failed');
  }
  const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
  if (typeof container.value !== 'string' || container.value.length !== 36 || !uuid.test(container.value)
      || container.value !== host.value) {
    throw new Error('Smoke MySQL server identity mismatch');
  }
  return hostQuery;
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
  const snapshot = 'SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; START TRANSACTION WITH CONSISTENT SNAPSHOT; '
    + sql + '; COMMIT';
  const [orderRow, sales, receiptRow, inventoryRow, ...digests] = (await query(withTimings ? snapshot + statements : snapshot)).split(/\r?\n/);
  const [rows, users, ids] = orderRow.split(/\s+/).map(Number);
  const [receipts, unsettled_receipts] = receiptRow.split(/\s+/).map(Number);
  const [remaining, frozen] = (inventoryRow || '').split(/\s+/).map(Number);
  const database = { rows, users, ids, sold: Number(sales), receipts, unsettled_receipts, remaining, frozen };
  if (!sales || !inventoryRow || Object.values(database).some(number => !Number.isSafeInteger(number) || number < 0)) {
    throw new Error('Invalid or missing SQL totals for activity ' + id);
  }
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
  const response = await measurementGet(orderPort, '/actuator/prometheus?includedNames=' + families.join(','));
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
  const response = await measurementGet(gateway, '/actuator/prometheus?includedNames=' + name);
  if (response.http !== 200) throw new Error('Missing partition metrics');
  const partitions = Object.fromEntries(response.text.split('\n').filter(line => line.startsWith(name + '{')).map(line =>
    [line.match(/\bpartition="(\d+)"/)[1], Number(line.slice(line.lastIndexOf(' ') + 1))]));
  if (!Object.keys(partitions).length || Object.values(partitions).some(n => !Number.isSafeInteger(n) || n < 0)) {
    throw new Error('Missing or invalid Kafka partition lag samples from gateway ' + gateway);
  }
  return partitions;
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
const poolTimer = 'hikaricp_connections_acquire';
const poolGaugeNames = ['pending', 'active', 'max'];
const poolGaugeMetrics = poolGaugeNames.map(name => 'hikaricp_connections_' + name);
const poolCounterMetrics = ['count', 'sum', 'bucket'].map(name => poolTimer + '_seconds_' + name);

function readSeckillPool(lines, includeAcquire) {
  const pools = new Map();
  for (const line of lines) {
    const sample = line.match(/^([a-z_]+)\{(.*)\}\s+(\S+)/);
    if (!sample) continue;
    const [, metricName, labels, rawValue] = sample;
    const gaugeIndex = poolGaugeMetrics.indexOf(metricName);
    const counterIndex = includeAcquire ? poolCounterMetrics.indexOf(metricName) : -1;
    if (gaugeIndex < 0 && counterIndex < 0) continue;
    const pool = labels.match(/(?:^|,)pool="((?:[^"\\]|\\.)*)"(?:,|$)/)?.[1];
    if (!pool) continue;
    if (!pools.has(pool)) pools.set(pool, {
      gauges: { pending: null, active: null, max: null }, count: null, sum: null, histogram: null, timerLines: [],
    });
    const data = pools.get(pool);
    const value = Number(rawValue);
    if (gaugeIndex >= 0 && Number.isSafeInteger(value) && value >= 0) data.gauges[poolGaugeNames[gaugeIndex]] = value;
    if (counterIndex === 0 && Number.isSafeInteger(value) && value >= 0) data.count = value;
    if (counterIndex === 1 && Number.isFinite(value) && value >= 0) data.sum = value;
    if (counterIndex === 1 || counterIndex === 2) data.timerLines.push(line);
  }
  return Object.fromEntries([...pools].map(([pool, { timerLines, ...data }]) => {
    if (timerLines.some(line => line.startsWith(poolCounterMetrics[2] + '{'))) {
      try {
        const histogram = readHistogram(timerLines, poolTimer);
        if (histogram.buckets.get(Infinity) === data.count) data.histogram = histogram;
      } catch {
        data.histogram = null;
      }
    }
    return [pool, data];
  }));
}

async function seckillDiagnostics(includeAdmission) {
  const name = 'mall_seckill_admission_path';
  const included = includeAdmission
    ? [name + '_seconds_bucket', name + '_seconds_sum', ...poolCounterMetrics, ...poolGaugeMetrics]
    : poolGaugeMetrics;
  const scrape = '/actuator/prometheus?includedNames=' + included.join(',');
  if (includeAdmission) {
    const response = await measurementGet(seckillPort, scrape);
    const lines = response.text.split('\n');
    return { admission: Object.fromEntries(admissionStages.map(stage => [stage, readHistogram(lines, name, stage)])),
      pools: readSeckillPool(lines, true) };
  }
  try {
    const response = await request(seckillPort, scrape, null, null, observationAgent, 'GET', undefined, AbortSignal.timeout(800), 800);
    if (response.http !== 200) return null;
    const pools = Object.entries(readSeckillPool(response.text.split('\n'), false));
    return pools.length ? Object.fromEntries(pools.map(([pool, data]) => [pool, data.gauges])) : null;
  } catch {
    return null;
  }
}

function summarizeSeckillPool(before, after, timeline) {
  const names = new Set([...Object.keys(before ?? {}), ...Object.keys(after ?? {}),
    ...timeline.flatMap(point => Object.keys(point.seckill_pool ?? {}))]);
  if (!names.size) return null;
  return Object.fromEntries([...names].map(pool => {
    const start = before?.[pool];
    const end = after?.[pool];
    const countDelta = end?.count != null && start?.count != null ? end.count - start.count : -1;
    const sumDelta = end?.sum != null && start?.sum != null ? end.sum - start.sum : -1;
    const count = countDelta >= 0 ? countDelta : null;
    const acquire = { count, mean_ms: count > 0 && sumDelta >= 0 ? +(1000 * sumDelta / count).toFixed(3) : null,
      p99_ms: null, bucket_upper_ms: null };
    if (start?.histogram && end?.histogram) {
      try {
        const { p99_ms, bucket_upper_ms } = histogramDelta(start.histogram, end.histogram);
        Object.assign(acquire, { p99_ms, bucket_upper_ms });
      } catch {
        acquire.p99_ms = null;
      }
    }
    const peaks = Object.fromEntries(poolGaugeNames.map(name => [name + '_peak', null]));
    let gauge_samples = 0;
    for (const point of timeline) {
      const gauges = point.seckill_pool?.[pool];
      if (!gauges || !poolGaugeNames.some(name => gauges[name] != null)) continue;
      gauge_samples++;
      for (const name of poolGaugeNames) {
        const peak = name + '_peak';
        if (gauges[name] != null && (peaks[peak] == null || gauges[name] > peaks[peak][name])) {
          peaks[peak] = { t_s: point.seckill_pool_t_s, ...gauges };
        }
      }
    }
    return [pool, { acquire, gauge_samples, ...peaks }];
  }));
}

async function timingSnapshot(baseline) {
  if (baseline) baseline.probe = 'order_prometheus';
  const counterNames = ['kafka_consumer_commit_sync_time_ns_total', 'kafka_consumer_coordinator_commit_total',
    'kafka_consumer_fetch_manager_records_consumed_total', 'hikaricp_connections_acquire_seconds_sum',
    'hikaricp_connections_acquire_seconds_count', 'mall_order_consumer_to_commit_seconds_sum'];
  const included = [...new Set([...commitTimers.flatMap(name => [name + '_seconds_bucket', name + '_seconds_sum']), ...counterNames])];
  const response = await measurementGet(orderPort, '/actuator/prometheus?includedNames=' + included.join(','));
  if (response.http !== 200) throw new Error('Missing order metrics');
  const lines = response.text.split('\n');
  if (baseline) baseline.probe = 'order_histograms';
  const timers = Object.fromEntries(commitTimers.map(name => [name, readHistogram(lines, name)]));
  const clients = {};
  const topicClients = {};
  const values = {};
  const metrics = new Set(counterNames);
  if (baseline) baseline.probe = 'order_counters';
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
  const fetchClients = Object.keys(fetched).length;
  if (baseline) Object.assign(baseline, { probe: 'kafka_fetch_counters', kafka_fetch_clients: fetchClients });
  if (fetchClients !== 8) throw new Error('Order fetch counters did not cover all eight Kafka consumers');
  values.kafka_consumer_fetch_manager_records_consumed_total = Object.values(fetched)
    .reduce((total, records) => total + records, 0);
  if (baseline) baseline.probe = 'mysql_order_digests';
  const [commits, autoCommitChanges, lookups] = (await readProbe('order SQL digests', () => query("SELECT COALESCE(SUM(IF(DIGEST_TEXT='COMMIT',COUNT_STAR,0)),0),"
    + "COALESCE(SUM(IF(DIGEST_TEXT LIKE 'SET %autocommit%',COUNT_STAR,0)),0),"
    + "COALESCE(SUM(IF(REPLACE(DIGEST_TEXT,CHAR(96),'') LIKE 'SELECT %FROM seckill_order WHERE order_id = %',COUNT_STAR,0)),0) "
    + "FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='mall_order'")))
    .split(/\s+/).map(Number);
  if (![commits, autoCommitChanges, lookups].every(n => Number.isSafeInteger(n) && n >= 0)) throw new Error('Incomplete order SQL digests');
  values.order_schema_explicit_commits = commits;
  values.order_schema_set_autocommit = autoCommitChanges;
  values.order_primary_key_lookups = lookups;
  if (baseline) baseline.probe = 'mysql_inventory_locks';
  const lockSamples = await readProbe('inventory lock SQL digests', () => query(
    "SELECT LOWER(VARIABLE_NAME),VARIABLE_VALUE FROM performance_schema.global_status "
    + "WHERE VARIABLE_NAME IN ('Innodb_row_lock_time','Innodb_row_lock_waits') "
    + "UNION ALL SELECT 'inventory_for_update_count',COALESCE(SUM(COUNT_STAR),0) "
    + "FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='mall_seckill' "
    + "AND DIGEST_TEXT LIKE 'SELECT%seckill_admission_inventory%FOR UPDATE%' "
    + "UNION ALL SELECT 'inventory_for_update_microseconds',FLOOR(COALESCE(SUM(SUM_TIMER_WAIT),0)/1000000) "
    + "FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='mall_seckill' "
    + "AND DIGEST_TEXT LIKE 'SELECT%seckill_admission_inventory%FOR UPDATE%'"));
  const locks = Object.fromEntries(lockSamples.split(/\r?\n/).map(line => {
    const [name, value] = line.split('\t');
    if (!/^\d+$/.test(value)) throw new Error('Invalid MySQL lock diagnostic ' + name);
    return [name, Number(value)];
  }));
  return { timers, values, clients: fetched, locks };
}

async function readSmokeTimingBaseline(baseline, snapshot = timingSnapshot, pause = delay) {
  const deadline = performance.now() + 15000;
  for (let attempt = 1; ; attempt++) {
    baseline.timing_samples = attempt;
    try { return await snapshot(baseline); }
    catch (error) {
      if (baseline.probe !== 'kafka_fetch_counters' || baseline.kafka_fetch_clients >= 8
          || attempt >= 16 || performance.now() >= deadline) throw error;
      await pause(1000);
    }
  }
}

function baselineFailure(error) {
  const message = error.message;
  const mysql = message.match(/\bERROR (\d{4,5}) \([A-Z0-9]{5}\):/);
  if (mysql) return { failure: 'mysql_error', mysql_errno: Number(mysql[1]) };
  const http = message.match(/\bHTTP ([1-5]\d\d)\b/);
  if (http) return { failure: 'http_error', http_status: Number(http[1]) };
  if (message === 'Activity has pre-existing orders') return { failure: 'activity_already_has_orders' };
  if (message === 'Insufficient free host RAM after preparing the stage') return { failure: 'memory_reserve' };
  if (message === 'Order fetch counters did not cover all eight Kafka consumers') return { failure: 'unexpected_fetch_client_count' };
  if (message.startsWith('Missing histogram:')) return { failure: 'missing_histogram' };
  if (/^(Invalid histogram sample|Duplicate histogram sum|Invalid or duplicate histogram bucket):/.test(message)) {
    return { failure: 'invalid_histogram' };
  }
  if (/ETIMEDOUT|\btimeout\b|The operation was aborted/i.test(message)) return { failure: 'read_timeout' };
  return { failure: 'invalid_or_unavailable_sample' };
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

async function stage(rate, seconds, phase, sampleVisibility = true, countQuery = query) {
  const planned = rate * seconds;
  const row = { phase, rate, planned, requested_duration_s: seconds, step: 'prepare', scheduled: 0,
    outcomes: {}, measurement_errors: {}, measurement_complete: false, accounting_passed: false, passes: false };
  const initialStock = planned + 300;
  const delayArg = process.argv.find(arg => arg.startsWith('--insert-delay-ms='));
  const insertDelay = delayArg ? Number(delayArg.split('=')[1]) : 0;
  if (!Number.isInteger(insertDelay) || insertDelay < 0 || insertDelay > 25 || (insertDelay && phase !== 'calibration')) {
    throw new Error('Insert delay requires calibration mode and an integer from 0 to 25 ms');
  }
  const context = {};
  try {
    if (freeGiB() < reserveGiB + 0.5) throw new Error('Insufficient free host RAM to start stage');
    row.step = 'create_publish_activity';
    row.activity_id = await stockActivity(initialStock);
    await measureActivity(rate, seconds, sampleVisibility, row, initialStock, insertDelay, context, countQuery);
    if (row.memory_stopped) throw new Error('Host RAM reserve reached');
    if (!row.measurement_complete) {
      const errors = Object.entries(row.measurement_errors).map(([field, cause]) => field + ': ' + cause);
      throw new Error('Incomplete measurement: ' + errors.join('; '));
    }
    if (!row.accounting_passed || Object.keys(row.buy_response_classes).some(kind => kind !== 'accepted')) {
      row.client_receipts_on_error = context.recovery();
    }
    row.step = 'complete';
    const { timeline: omittedSamples, client_receipts_on_error: omittedReceipts, ...summary } = row;
    console.log(JSON.stringify(summary));
    return row;
  } catch (error) {
    row.failure = row.step + ': ' + error.message;
    row.passes = false;
    if (context.recovery) row.client_receipts_on_error = context.recovery();
    throw new Error(row.failure, { cause: error });
  } finally {
    try { saveStage(row); }
    finally { if (insertDelay && row.activity_id) await query('DROP TRIGGER IF EXISTS mall_order.bench_delay_' + row.activity_id); }
  }
}

function saveStage(row) {
  report.stages.push(row);
  const file = row.phase === 'calibration' ? 'calibration-' + row.rate + '.json'
    : smokePhases.has(row.phase) ? 'smoke.json' : 'capacity.json';
  const directory = row.phase === 'calibration' && process.env.BENCH_CALIBRATION_DIR
    ? process.env.BENCH_CALIBRATION_DIR : state;
  writeReport(directory, file);
}

function writeReport(directory, file) {
  writeFileSync(join(directory, file), JSON.stringify(report, null, 2) + '\n');
}

async function measureActivity(rate, seconds, sampleVisibility, row, initialStock, insertDelay, context, countQuery) {
  const activityId = row.activity_id;
  row.step = 'baseline';
  const planned = rate * seconds;
  const buyPath = '/api/seckill/' + activityId + '/buy';
  const firstUser = userBase;
  const acknowledged = new BigUint64Array(planned);
  const unknown = new Uint8Array(planned);
  const origins = new Array(planned);
  const classes = row.buy_response_classes = {};
  const responseSamples = row.buy_response_examples = {};
  const socketEvidence = row.buy_socket_evidence = { response_new_socket: 0, response_reused_socket: 0, failure_phases: {}, failure_sockets: {} };
  const skipped = [];
  const identities = Array.from({ length: planned }, () => credential(userBase++));
  const sampleEvery = Math.max(1, Math.floor(rate / 10));
  const counters = row.outcomes;
  const latencies = [];
  const visibility = [];
  const visibleWindows = new Map();
  const timeline = row.timeline = [];
  let accepted = 0;
  let scheduled = 0;
  let active = 0;
  let maxActive = 0;
  let pulses;
  let nextMemoryCheck = 0;
  let memoryStopped = false;
  let minFreeGiB = freeGiB();
  context.recovery = () => {
    Object.assign(row, { scheduled, launched: scheduled - skipped.length, accepted, max_client_inflight: maxActive,
      minimum_free_gib: +minFreeGiB.toFixed(2), memory_stopped: memoryStopped });
    return recoveryReceipts(firstUser, activityId, acknowledged, unknown, skipped, origins);
  };
  const countOrders = () => countQuery('SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id=' + activityId);
  const baseline = smokePhases.has(row.phase) ? { probe: 'activity_order_count' } : null;
  if (baseline) row.baseline = baseline;
  let timingBefore, seckillBefore, rejectedBefore, receiptRejectedBefore;
  try {
    if (await readProbe('baseline activity order count', countOrders) !== '0') throw new Error('Activity has pre-existing orders');
    timingBefore = await (baseline && process.env.BENCH_MYSQL_IN_COMPOSE === '1'
      ? readSmokeTimingBaseline(baseline) : timingSnapshot(baseline));
    if (baseline) baseline.probe = 'admission_metrics';
    seckillBefore = diagnose ? await seckillDiagnostics(true) : null;
    rejectedBefore = diagnose ? await admissionRejections() : null;
    receiptRejectedBefore = diagnose ? await metric('mall.seckill.admission.backlog.rejected', '', seckillPort) : null;
    if (baseline) baseline.probe = 'host_headroom';
    if (freeGiB() < reserveGiB + 0.5) throw new Error('Insufficient free host RAM after preparing the stage');
    if (baseline) baseline.probe = 'complete';
  } catch (error) {
    if (baseline) Object.assign(baseline, baselineFailure(error));
    throw error;
  }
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
  row.dispatch_started_utc = new Date(performance.timeOrigin + start).toISOString();
  row.buyer_deadline_ms = buyerDeadlineMs;

  const elapsedMs = () => performance.now() - start;
  const kafkaReads = { lag: () => metric('mall.gateway.adaptive.kafka.lag'),
    admitting: () => metric('mall.gateway.adaptive.kafka.admitting') };
  async function sample() {
    const result = await readFields({ ...kafkaReads,
      limit: () => metric('mall.gateway.adaptive.limit', '?tag=route:seckill-buy'),
      database: () => dbActivity(activityId, diagnose),
      ...diagnose && { consumer: consumerSample, partitions: partitionSample, seckill: async () => {
        const pools = await seckillDiagnostics(false);
        return { seckill_pool_t_s: +(elapsedMs() / 1000).toFixed(3), seckill_pool: pools };
      } } });
    const { database, seckill, ...gauges } = result.values;
    return { t_s: +(elapsedMs() / 1000).toFixed(3), ...gauges, ...database,
      ...seckill, scheduled, accepted, ...(Object.keys(result.errors).length && { errors: result.errors }) };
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
  const windowSnapshot = readCutoff(start, seconds * 1000, windowEnd.signal, countOrders, kafkaReads);
  row.step = 'dispatch';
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
          skipped.push(requestNumber);
          continue;
        }
        active++;
        const sentAt = performance.now();
        request(gateway, buyPath, jwt, null, agent, 'POST', 'cap-' + activityId + '-' + requestNumber).then(response => {
          const { http: status, json = {} } = response;
          const kind = origins[requestNumber] = classifyPurchase(response);
          addCount(classes, kind);
          addCount(socketEvidence, response.reusedSocket ? 'response_reused_socket' : 'response_new_socket');
          if (kind === 'accepted') {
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
            if (kind.startsWith('unknown_')) unknown[requestNumber] = 1;
            const examples = responseSamples[kind] ??= [];
            if (examples.length < 3) examples.push({ index: requestNumber, http: status, code: json.code ?? null,
              retry_after: response.retryAfter ?? null, service: json.service === 'seckill' ? 'seckill' : null,
              rate_limit_remaining: response.rateLimitRemaining ?? null, trace_id: response.traceId ?? null });
            increment(status === 200 && json.code === 0 ? 'invalid_positive_receipt' : 'http_' + status + '_biz_' + (json.code ?? 'none'));
          }
        }, (error) => {
          const kind = origins[requestNumber] = classifyTransport(error);
          addCount(classes, kind);
          addCount(socketEvidence.failure_phases, (error.code ?? error.message) + '/' + (error.purchasePhase ?? 'unobserved'));
          addCount(socketEvidence.failure_sockets, error.purchaseSocket ?? 'unobserved');
          if (kind.startsWith('unknown_')) unknown[requestNumber] = 1;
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
  row.step = 'reconcile_and_observe';
  const elapsed = (finish - start) / 1000;
  row.last_buyer_finished_utc = new Date(performance.timeOrigin + finish).toISOString();
  Object.assign(row, { initial_stock: initialStock, injected, memory_stopped: memoryStopped,
    scheduled, launched: scheduled - skipped.length, accepted, minimum_free_gib: +minFreeGiB.toFixed(2),
    max_client_inflight: maxActive, client_metrics: clientMetrics, duration_s: +elapsed.toFixed(3),
    accepted_rps: +(accepted / elapsed).toFixed(2), admission_p99_ms: percentile(latencies, 99) });
  async function observation(label, read) {
    try { return await read(); }
    catch (error) { row.measurement_errors[label] = error.message; return null; }
  }
  const deadline = await windowSnapshot;
  Object.assign(row.measurement_errors, deadline.errors);
  row.committed_window = deadline.values.commit ?? null;
  row.kafka_at_cutoff = deadline.values.kafka ?? null;
  const cutoff = row.committed_window;
  const kafka = row.kafka_at_cutoff;
  if (!cutoff?.within_cutoff_tolerance) row.measurement_errors.commit_cutoff = cutoff?.error
    ?? 'Deadline count missing or outside recorded timing tolerance';
  if (kafka) Object.assign(row.measurement_errors, kafka.errors);
  if (!Number.isSafeInteger(kafka?.lag) || kafka.lag < 0 || ![0, 1].includes(kafka.admitting)) {
    row.measurement_errors.kafka_cutoff = 'Missing or invalid Kafka guard or lag sample';
  }
  row.committed_during_window = cutoff?.rows ?? null;
  row.committed_window_rps = cutoff?.rate_lower_rps ?? null;
  row.final_sampled_lag = kafka?.lag ?? null;
  const visibleTimes = await Promise.all(visibility);
  row.visible_p99_ms = percentile(visibleTimes.filter(Number.isFinite), 99);
  row.visible_sample = visibleTimes.length;
  row.visible_missing = visibleTimes.filter(value => value == null).length;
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
  const after = await readFields({ timing: timingSnapshot,
    ...diagnose && { seckill: () => seckillDiagnostics(true), rejected: admissionRejections,
      receiptRejected: () => metric('mall.seckill.admission.backlog.rejected', '', seckillPort) } });
  Object.assign(row.measurement_errors, after.errors);
  const { timing, seckill, rejected, receiptRejected } = after.values;
  row.receipt_audit = {};
  row.stock_left = null;
  row.settlement = await observation('settled', () => auditQuietLedger({ accepted, quietMs: unknown.some(Boolean) ? 3000 : 1000,
    totals: async () => {
      minFreeGiB = Math.min(minFreeGiB, freeGiB());
      if (minFreeGiB < reserveGiB) { memoryStopped = row.memory_stopped = true; throw new Error('Host RAM reserve reached'); }
      row.settled = await readProbe('settled activity SQL totals', () => dbActivity(activityId));
      return row.settled;
    },
    audit: async before => {
      row.receipt_audit = {};
      await observation('receipt_audit', () => auditStage(sql => readProbe('receipt/order page SQL', () => query(sql)),
        activityId, firstUser, acknowledged, unknown, before, row.receipt_audit, origins));
      const buckets = await observation('buckets', () => readProbe('Redis stock projection', () => redisStock(activityId)));
      row.stock_left = buckets ? buckets.reduce((a, b) => a + b, 0) : null;
    } }));
  if (!row.settlement?.verified) {
    row.receipt_audit.passed = false;
    row.measurement_errors.stable_ledger = 'Settlement or stable SQL totals bracketing the receipt pages and Redis were not observed';
  }
  const settled = row.settled, left = row.stock_left;
  row.minimum_free_gib = +minFreeGiB.toFixed(2);
  if (timing) await observation('timing_delta', () => {
    row.components = Object.fromEntries(commitTimers.map(name => [name, histogramDelta(timingBefore.timers[name], timing.timers[name])]));
    row.consumer_counters = counterDelta(timingBefore.values, timing.values);
    row.mysql_lock_counters = counterDelta(timingBefore.locks, timing.locks);
    row.fetched_by_client = counterDelta(timingBefore.clients, timing.clients);
  });
  if (diagnose) {
    if (seckill) await observation('admission_delta', () => {
      row.admission_path = Object.fromEntries(admissionStages.map(stage =>
        [stage, histogramDelta(seckillBefore.admission[stage], seckill.admission[stage])]));
    });
    row.receipt_backlog_rejections = receiptRejected != null && receiptRejectedBefore != null ? receiptRejected - receiptRejectedBefore : null;
    row.gateway_rejections = Object.fromEntries(['concurrency', 'backlog'].map(reason => [reason,
      rejected?.[reason] != null && rejectedBefore[reason] != null ? rejected[reason] - rejectedBefore[reason] : null]));
    if ([row.receipt_backlog_rejections, ...Object.values(row.gateway_rejections)].some(n => n == null || n < 0)) {
      row.measurement_errors.guard_counters = 'Missing or reset admission rejection counters';
    }
  }
  await monitorRun;
  if (diagnose) row.seckill_connection_pool = summarizeSeckillPool(seckillBefore.pools, seckill?.pools, timeline);
  const lags = [row.final_sampled_lag, ...timeline.map(point => point.lag)].filter(Number.isFinite);
  row.max_lag = lags.length ? Math.max(...lags) : null;
  row.measurement_complete = Object.keys(row.measurement_errors).length === 0;
  row.accounting_passed = Boolean(row.receipt_audit.passed && !row.measurement_errors.settled && left != null
    && !counters.invalid_positive_receipt && settled.unsettled_receipts === 0
    && settled.rows === settled.sold && settled.ids === settled.rows && settled.users === settled.rows
    && settled.frozen === 0 && settled.remaining === left && settled.rows + left === initialStock);
  row.passes = row.measurement_complete && row.accounting_passed && !memoryStopped && accepted >= planned * 0.99
    && !counters.client_skipped && !classes.client_unsent_before_connect && !classes.client_unsent_port_exhausted
    && row.admission_p99_ms != null && row.admission_p99_ms <= admissionBudget
    && row.visible_p99_ms != null && row.visible_p99_ms <= visibilityBudget
    && row.visible_missing === 0 && row.full_windows_within_budget && cutoff.rows >= accepted * 0.99
    && settled.rows === accepted
    && kafka.admitting === 1 && kafka.lag <= rate * 2 && kafka.returned_after_start_ms <= seconds * 1000 + cutoff.allowed_lateness_ms;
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

async function waitForServices() {
  const readyDeadline = Date.now() + 90000;
  if (smoke) report.readiness = {};
  for (;;) {
    if (freeGiB() < reserveGiB) {
      if (smoke) report.readiness.blocker = 'memory_reserve';
      throw new Error('Host RAM reserve reached during service startup');
    }
    const health = async port => (await measurementGet(port, '/actuator/health')).json.status;
    const readiness = await readFields({ guard: () => metric('mall.gateway.adaptive.kafka.admitting'),
      seckill: () => health(seckillPort), order: () => health(orderPort),
      backlog: () => metric(process.env.BENCH_RAW == null ? 'mall.seckill.admission.backlog.admitting' : 'mall.seckill.admission.backlog.healthy', '', seckillPort) });
    const ready = readiness.values;
    if (smoke) {
      const healthStatus = status => ['UP', 'DOWN', 'OUT_OF_SERVICE', 'UNKNOWN'].includes(status) ? status : null;
      report.readiness = { guard: ready.guard, seckill: healthStatus(ready.seckill), order: healthStatus(ready.order),
        backlog: ready.backlog, failed_checks: Object.keys(readiness.errors) };
    }
    if (ready.guard === 1 && ready.seckill === 'UP' && ready.order === 'UP' && ready.backlog === 1) {
      const kafka = await readFields({ assigned: async () => {
        const metrics = await measurementGet(orderPort, '/actuator/prometheus?includedNames=kafka_consumer_coordinator_assigned_partitions');
        return metrics.text.split('\n').filter(line => line.startsWith('kafka_consumer_coordinator_assigned_partitions{')
          && /\bclient_id="consumer-order-admission-v2-group-\d+"/.test(line)
          && Number(line.slice(line.lastIndexOf(' ') + 1)) === 1).length;
      }, lag: () => metric('mall.gateway.adaptive.kafka.lag') });
      if (smoke) report.readiness.kafka = { ...kafka.values, failed_checks: Object.keys(kafka.errors) };
      if (kafka.values.assigned === 8 && kafka.values.lag === 0) break;
      readiness.kafka = kafka;
    }
    if (Date.now() > readyDeadline) {
      if (smoke) report.readiness.blocker = 'service_or_kafka_timeout';
      throw new Error('Benchmark services or Kafka guard not ready: ' + JSON.stringify(readiness));
    }
    await delay(1000);
  }
}

async function runSmoke(preflight, runStage = stage, waitReady = waitForServices) {
  const verify = async (rate, seconds, phase) => {
    const row = await runStage(rate, seconds, phase);
    const planned = rate * seconds;
    if (!row || row.phase !== phase || row.planned !== planned || row.scheduled !== planned || row.launched !== planned
        || row.accepted !== planned || !row.accounting_passed || row.receipt_audit?.matched !== planned
        || row.visible_sample !== planned || row.visible_missing !== 0) {
      const label = phase === 'smoke' ? 'Smoke' : 'Smoke preflight';
      throw new Error(label + ' accounting failed: ' + JSON.stringify(row?.outcomes));
    }
    return row;
  };
  if (!preflight) {
    await verify(10, 3, 'smoke');
    return;
  }
  const cold = await verify(1, 1, 'smoke-preflight');
  if (!cold.activity_id) throw new Error('Smoke preflight activity was missing');
  report.preflight_verified = true;
  await waitReady();
  report.preflight_guards_reopened = true;
  const measured = await verify(10, 3, 'smoke');
  if (!measured.activity_id || measured.activity_id === cold.activity_id) {
    throw new Error('Smoke stages did not use distinct activities');
  }
}

async function main() {
  if (smoke && process.env.BENCH_MYSQL_IN_COMPOSE === '1') {
    report.mysql_cli_ready = false;
    await readProbe('MySQL CLI readiness', async () => {
      if (await query('SELECT 1') !== '1') throw new Error('Expected MySQL readiness probe to return 1');
    });
    report.mysql_cli_ready = true;
  }
  await waitForServices();

  if (process.env.BENCH_RAW != null) {
    const expected = process.env.BENCH_RAW === '1' ? 0 : 1;
    const values = await Promise.all([metric('mall.seckill.admission.backlog.enforcing', '', seckillPort),
      metric('mall.gateway.adaptive.enforcing', '?tag=route:seckill-buy')]);
    if (values.some(v => v !== expected)) {
      if (smoke) report.readiness.blocker = 'admission_policy_mismatch';
      throw new Error('Admission policy differs from requested benchmark mode: ' + JSON.stringify(values));
    }
  }
  if (process.argv.includes('--ready')) return;
  if (process.argv.includes('--ha-load')) {
    const rate = Number(process.argv.find(v => v.startsWith('--rate='))?.slice(7) || 500);
    const result = await require('./ha-load.cjs').haLoad({ rate, state, stockActivity, credential, query, redisStock, metric,
      headroom: () => freeGiB() - reserveGiB,
      request: (port, path, jwt, method = 'GET', key) => request(port, path, jwt, null, method === 'GET' ? probeAgent : agent, method, key) });
    writeFileSync(join(state, 'ha-load-' + result.activity_id + '.json'), JSON.stringify(result, null, 2));
    if (!result.passed) throw new Error(result.failure ? 'HA ' + result.phase + ': ' + result.failure : 'HA drill did not reconcile');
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
  if (smoke) {
    const countQuery = await prepareSmokeCountQuery(smoke, process.env).catch(error => {
      report.readiness.blocker = error.message === 'Smoke MySQL server identity mismatch'
        ? 'mysql_identity_mismatch' : 'mysql_identity_probe_failed';
      throw error;
    });
    await runSmoke(process.argv.includes('--smoke-preflight'), (rate, seconds, phase) =>
      stage(rate, seconds, phase, true, countQuery));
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
      if (report.stages.some(row => !row.failure && row.measurement_complete !== false && !row.memory_stopped
        && row.phase === 'round-' + round && row.rate === rate)) continue;
      await stage(rate, 60, 'round-' + round);
      await delay(4000);
    }
  }
}

function closeClients() {
  agent.destroy();
  probeAgent.destroy();
  observationAgent.destroy();
}

function metricsEndpoint(isSmoke, env) {
  if (isSmoke && env.GITHUB_ACTIONS === 'true' && env.RUNNER_ENVIRONMENT === 'github-hosted') {
    return { port: 0, host: '127.0.0.1' };
  }
  return { port: 33184, host: env.BENCH_METRICS_BIND || '127.0.0.1' };
}

if (require.main === module) {
  metricsServer.listen(metricsEndpoint(smoke, process.env));
  main().catch((error) => {
    const rate = Number(process.argv.find(arg => arg.startsWith('--rate='))?.slice(7));
    const seconds = Number(process.argv.find(arg => arg.startsWith('--seconds='))?.slice(10) ?? 60);
    if (!report.stages.length && Number.isInteger(rate) && rate >= 1 && rate <= 1500
        && Number.isInteger(seconds) && seconds >= 1 && seconds <= 180 && !process.argv.includes('--ha-load')) {
      saveStage({ phase: 'calibration', step: 'service_readiness_or_configuration', rate, planned: rate * seconds,
        requested_duration_s: seconds, scheduled: 0, launched: 0, accepted: 0, outcomes: {},
        failure: error.message, measurement_complete: false, accounting_passed: false, passes: false });
    }
    if (smoke) writeReport(state, 'smoke.json');
    if (process.argv.includes('--ready') || smoke) console.log(error.message);
    else console.error(error.message);
    process.exitCode = 1;
  }).finally(() => {
    metricsServer.close();
    closeClients();
  });
}

module.exports = { metricsEndpoint, stage, stockActivity, credential, query, redisStock, partitionSample, closeClients, state,
  readSeckillPool, summarizeSeckillPool, readSmokeTimingBaseline, baselineFailure, runSmoke, prepareSmokeCountQuery,
  gatewayRequest: (path, jwt, method, requestId, signal) => request(gateway, path, jwt, null, agent, method, requestId, signal) };
