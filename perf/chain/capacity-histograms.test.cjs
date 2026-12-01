const assert = require('node:assert/strict');
const { test } = require('node:test');
const { readHistogram, histogramDelta, readActivityAdmission } = require('./capacity-histograms.cjs');

test('records the active policy and distinguishes missing counters from zero rejections', () => {
  const prefix = 'mall_seckill_admission_activity_';
  const counters = ['full', 'timeout', 'interrupted'].map((reason, i) =>
    prefix + 'rejected_total{application="seckill",reason="' + reason + '",} ' + i);
  const wait = [prefix + 'wait_seconds_sum 0.053', prefix + 'wait_seconds_bucket{le="+Inf"} 3'];
  for (const enabled of [0, 1]) {
    const lines = [prefix + 'enabled{application="seckill",} ' + enabled, ...counters, ...wait];
    const snapshot = readActivityAdmission(lines);
    assert.equal(snapshot.enabled, enabled);
    assert.deepEqual(snapshot.rejected, { full: 0, timeout: 1, interrupted: 2 });
    assert.equal(snapshot.wait.sum, 0.053);
    assert.throws(() => readActivityAdmission(lines.filter(line => !line.includes('reason="timeout"'))), /counter: timeout/);
  }
  assert.throws(() => readActivityAdmission([...counters, ...wait]), /mode/);
});

const name = 'mall_seckill_admission_path';

test('queue wait includes timeout and interruption and the legacy baseline has no gate', () => {
  const prefix = 'mall_seckill_admission_activity_';
  const lines = [prefix + 'enabled 1', ...['full', 'timeout', 'interrupted'].map(reason =>
    prefix + 'rejected_total{reason="' + reason + '"} 1')];
  for (const [outcome, count, sum] of [['acquired', 20, 0.01], ['timeout', 2, 0.12], ['interrupted', 1, 0.005]]) {
    lines.push(prefix + 'wait_seconds_bucket{outcome="' + outcome + '",le="+Inf"} ' + count,
      prefix + 'wait_seconds_sum{outcome="' + outcome + '"} ' + sum);
  }
  const gate = readActivityAdmission(lines);
  assert.equal(gate.wait.buckets.get(Infinity), 23);
  assert.equal(gate.byOutcome.timeout.buckets.get(Infinity), 2);
  assert.equal(gate.waitPopulation, 'entered_queue');
  assert.equal(readActivityAdmission([], true), null);
  assert.throws(() => readActivityAdmission(lines, true), /unexpectedly/);
  assert.throws(() => readActivityAdmission([]), /mode/);
  assert.throws(() => readActivityAdmission(lines.filter(line => !line.includes('outcome="timeout"'))), /Missing histogram/);
  assert.throws(() => readActivityAdmission([...lines, prefix + 'wait_seconds_sum 0']), /Unexpected activity wait outcome/);
});
const sample = (first, second, all, sum) => readHistogram([
  name + '_seconds_bucket{stage="inventory_lock",le="0.001",} ' + first,
  name + '_seconds_bucket{stage="inventory_lock",le="0.005",} ' + second,
  name + '_seconds_bucket{stage="inventory_lock",le="+Inf",} ' + all,
  name + '_seconds_sum{stage="inventory_lock",} ' + sum,
  name + '_seconds_bucket{stage="redis_projection",le="0.001",} 900',
  name + '_seconds_sum{stage="redis_projection",} 4.5',
], name, 'inventory_lock');

test('uses interval deltas after warm-up and preserves sub-millisecond resolution', () => {
  assert.deepEqual(histogramDelta(sample(100, 100, 100, 0.05), sample(100, 130, 130, 0.14)),
    { count: 30, mean_ms: 3, p99_ms: 4.96, bucket_upper_ms: 5 });
  assert.deepEqual(histogramDelta(sample(100, 100, 100, 0.05), sample(101, 101, 101, 0.0503)),
    { count: 1, mean_ms: 0.3, p99_ms: 0.99, bucket_upper_ms: 1 });
});

test('distinguishes empty intervals and p99 beyond the finite buckets', () => {
  const initial = sample(100, 100, 100, 0.05);
  assert.deepEqual(histogramDelta(initial, initial),
    { count: 0, mean_ms: null, p99_ms: null, bucket_upper_ms: null });
  assert.deepEqual(histogramDelta(initial, sample(100, 100, 101, 0.06)),
    { count: 1, mean_ms: 10, p99_ms: null, bucket_upper_ms: null });
});

test('rejects counter resets, inconsistent deltas and missing samples', () => {
  const initial = sample(100, 100, 100, 0.05);
  assert.throws(() => histogramDelta(initial, sample(12, 18, 20, 0.07)), /reset/);
  assert.throws(() => histogramDelta(initial, sample(104, 102, 105, 0.06)),
    /bucket delta.*mall_seckill_admission_path\/inventory_lock, le=0\.005, before=100, after=102, delta=2, previous_delta=4, count=5/);
  assert.throws(() => readHistogram([], name, 'inventory_lock'), /Missing histogram/);
});
