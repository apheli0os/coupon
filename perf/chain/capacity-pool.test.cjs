const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { createRequire } = require('node:module');
const { compileFunction } = require('node:vm');
const test = require('node:test');

const path = require.resolve('./capacity.cjs');
const localRequire = createRequire(path);
const mod = { exports: {} };
compileFunction(readFileSync(path, 'utf8'), ['require', 'module', 'process'], { filename: path })(
  name => name === 'node:fs' ? { readFileSync: () => 'BENCH_JWT_SECRET=fixture' } : localRequire(name),
  mod, { env: {}, argv: [] });
const { readSeckillPool, summarizeSeckillPool, readAdmissionTotals, readAdmissionPath } = mod.exports;

test('identifies one complete admission layout and preserves unobserved stages', () => {
  const legacy = ['transaction_begin', 'inventory_lock', 'purchase_context', 'sql_writes',
    'redis_projection', 'transaction_end', 'inventory_hold_proxy'];
  const procedure = ['transaction_begin', 'ledger_call', 'redis_projection', 'transaction_end', 'transaction_total'];
  const samples = stages => stages.flatMap(stage => [
    'mall_seckill_admission_path_seconds_sum{stage="' + stage + '"} 0.001',
    'mall_seckill_admission_path_seconds_bucket{stage="' + stage + '",le="+Inf"} 1',
  ]);
  for (const stages of [legacy, procedure]) assert.deepEqual(Object.keys(readAdmissionPath(samples(stages))), stages);
  assert.throws(() => readAdmissionPath(samples(procedure.filter(stage => stage !== 'transaction_total'))), /inconsistent/);
  assert.throws(() => readAdmissionPath(samples([...procedure, 'inventory_lock'])), /inconsistent/);
});

test('periodic admission observations retain complete stage counters in seconds', () => {
  const timer = 'mall_seckill_admission_path_seconds_';
  const samples = [
    timer + 'sum{application="seckill",stage="inventory_lock"} 0.75',
    timer + 'count{stage="inventory_lock"} 25.0',
    timer + 'sum{stage="sql_writes"} 1.5',
    timer + 'count{stage="sql_writes"} NaN',
    timer + 'sum{stage="transaction_begin"} 0',
    timer + 'count{stage="transaction_begin"} 0',
  ];
  assert.deepEqual(readAdmissionTotals(samples), { inventory_lock: { sum: 0.75, count: 25 },
    transaction_begin: { sum: 0, count: 0 } });
});

const pool = 'HikariPool-1';
const otherPool = 'HikariPool-2';
const acquire = 'hikaricp_connections_acquire_seconds_';
const counter = (metric, value, name = pool) => acquire + metric + '{pool="' + name + '",application="mall-seckill-service"} ' + value;
const bucket = (upper, count) => acquire + 'bucket{application="mall-seckill-service",le="' + upper + '",pool="' + pool + '"} ' + count;
const gauge = (type, value, name = pool) => 'hikaricp_connections_' + type + '{pool="' + name + '"} ' + value;

test('seckill pool acquisition deltas exclude baseline and retain optional histogram estimates', () => {
  const before = readSeckillPool([counter('count', 100), counter('sum', 2), bucket('0.1', 100), bucket('+Inf', 100),
    counter('count', 12, otherPool), counter('sum', 1, otherPool)], true);
  const after = readSeckillPool([counter('count', 120), counter('sum', 2.5), bucket('0.1', 120), bucket('+Inf', 120),
    counter('count', 14, otherPool), counter('sum', 1.25, otherPool)], true);
  const stats = summarizeSeckillPool(before, after, []);
  assert.deepEqual(stats[pool].acquire, { count: 20, mean_ms: 25, p99_ms: 99, bucket_upper_ms: 100 });
  assert.deepEqual(stats[otherPool].acquire, { count: 2, mean_ms: 125, p99_ms: null, bucket_upper_ms: null });
  assert.equal(stats[pool].pending_peak, null);
});

test('pool peaks preserve the associated active, pending and max values from the same scrape', () => {
  const point = (t, ...samples) => ({ t_s: t + 0.5, seckill_pool_t_s: t, seckill_pool: Object.fromEntries(
    Object.entries(readSeckillPool(samples, false)).map(([name, data]) => [name, data.gauges])) });
  const timeline = [
    point(0.5, gauge('pending', 1), gauge('active', 6), gauge('max', 6), gauge('pending', 13, otherPool)),
    { t_s: 1.5, seckill_pool: null },
    point(2.5, gauge('pending', 3), gauge('active', 5), gauge('max', 8)),
  ];
  const stats = summarizeSeckillPool(null, null, timeline);
  assert.equal(stats[pool].gauge_samples, 2);
  assert.deepEqual(stats[pool].pending_peak, { t_s: 2.5, pending: 3, active: 5, max: 8 });
  assert.deepEqual(stats[pool].active_peak, { t_s: 0.5, pending: 1, active: 6, max: 6 });
  assert.deepEqual(stats[otherPool].pending_peak, { t_s: 0.5, pending: 13, active: null, max: null });
  assert.equal(stats[otherPool].active_peak, null);
});

test('absent and reset timers or unusable histogram buckets stay optional', () => {
  const before = readSeckillPool([counter('count', 100), counter('sum', 2), bucket('0.1', 100), bucket('+Inf', 100)], true);
  const after = readSeckillPool([counter('count', 120), counter('sum', 2.5), bucket('0.1', 110), bucket('+Inf', 119)], true);
  const reset = readSeckillPool([counter('count', 20), counter('sum', 0.5)], true);
  const empty = readSeckillPool(['# HELP hikaricp_connections_pending Unavailable'], true);
  const unavailable = { count: null, mean_ms: null, p99_ms: null, bucket_upper_ms: null };
  assert.deepEqual(summarizeSeckillPool(before, after, [])[pool].acquire, { ...unavailable, count: 20, mean_ms: 25 });
  assert.deepEqual(summarizeSeckillPool(before, reset, [])[pool].acquire, unavailable);
  assert.deepEqual(summarizeSeckillPool(empty, after, [])[pool].acquire, unavailable);
  assert.equal(summarizeSeckillPool(empty, empty, []), null);
});
