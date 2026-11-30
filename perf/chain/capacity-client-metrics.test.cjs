const assert = require('node:assert/strict');
const { performance } = require('node:perf_hooks');
const { test } = require('node:test');
const { startClientMetrics } = require('./capacity-client-metrics.cjs');

test('reports launched requests and in-flight peak without inventing event loop samples', () => {
  const meter = startClientMetrics(100, 10, () => ({ scheduled: 8, skipped: 3, active: 0 }));
  try {
    meter.markInflight(5);
    meter.markInflight(2);
    const result = meter.finish(meter.start + 125);
    assert.equal(result.launched, 5);
    assert.equal(result.event_loop_delay_samples, 0);
    assert.equal(result.event_loop_delay_p99_ms, null);
    assert.equal(result.event_loop_delay_max_ms, null);
    assert.ok(Number.isFinite(result.process_cpu_pct) && result.process_cpu_pct >= 0);
    assert.equal(result.windows.length, 1);
    const window = result.windows[0];
    assert.equal(window.from_s, 0);
    assert.equal(window.to_s, 0.125);
    assert.equal(window.planned, 10);
    assert.equal(window.scheduled, 8);
    assert.equal(window.launched, 5);
    assert.equal(window.max_client_inflight, 5);
  } finally {
    meter.close();
  }
});

test('records window deltas and keeps a pending request in the next window peak', async () => {
  let progress = { scheduled: 0, skipped: 0, active: 0 };
  let resolveFirstSample;
  const firstSample = new Promise(resolve => { resolveFirstSample = resolve; });
  const meter = startClientMetrics(1000, 2000, () => {
    resolveFirstSample();
    return progress;
  }, 60);
  const watchdog = setTimeout(resolveFirstSample, 1000);
  try {
    progress = { scheduled: 10, skipped: 2, active: 3 };
    meter.markInflight(8);
    await firstSample;
    progress = { scheduled: 16, skipped: 3, active: 0 };
    const result = meter.finish(performance.now());
    assert.equal(result.launched, 13);
    assert.equal(result.windows.length, 2);
    const [first, second] = result.windows;
    assert.equal(first.to_s, second.from_s);
    assert.deepEqual([first.scheduled, second.scheduled], [10, 6]);
    assert.deepEqual([first.launched, second.launched], [8, 5]);
    assert.deepEqual([first.max_client_inflight, second.max_client_inflight], [8, 3]);
  } finally {
    clearTimeout(watchdog);
    meter.close();
  }
});
