const assert = require('node:assert/strict');
const { test } = require('node:test');
const { readHistogram, histogramDelta } = require('./capacity-histograms.cjs');

const name = 'mall_seckill_admission_path';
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
