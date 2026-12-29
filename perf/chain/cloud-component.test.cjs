const test = require('node:test');
const assert = require('node:assert/strict');
const { capture, classify, hosted, paymentRate, paymentTrace, scheduleCost, timed, waitForSlot } = require('./cloud-component.cjs');

test('capture requires the same order and durable confirmation; merchant may be pending', () => {
  const r = { orderId: '33', paymentStatus: 'CAPTURED', merchantStatus: 'PENDING' };
  assert.equal(classify(r, '33'), 'PENDING');
  assert.equal(classify({ ...r, merchantStatus: 'PAID' }, '33'), 'PAID');
  assert.throws(() => classify(r, '34'));
  assert.throws(() => classify({ ...r, paymentStatus: 'PENDING' }, '33'));
  assert.throws(() => classify({ ...r, merchantStatus: 'FAILED' }, '33'));
});

test('only the capture worker comparison adds 1500 per second for 20 seconds', () => {
  assert.ok(paymentRate(4000, 20));
  assert.ok(!paymentRate(1500, 20));
  for (const workers of ['1', '2']) {
    for (const rate of [1, 20, 80, 160, 320, 640, 1000, 1500, 2000]) assert.ok(paymentRate(rate, 20, workers));
    assert.ok(!paymentRate(1500, 60, workers));
    assert.ok(!paymentRate(4000, 20, workers));
  }
  for (const workers of ['0', '3', '', 2]) assert.ok(!paymentRate(1500, 20, workers));
});

test('ten half-open bins distinguish launches, socket finishes and receipts across the cutoff and drain', () => {
  const trace = paymentTrace();
  trace.launch(0);
  trace.launch(20);
  trace.written(50, false);
  trace.outcome(99.999, true);
  trace.launch(100);
  trace.written(100, true);
  trace.markCutoff();
  trace.written(350, true);
  trace.outcome(360, true);
  trace.outcome(1000, true);
  const { first_second: bins, cutoff, total, bucket_ms: width } = trace.finish();
  assert.equal(width, 100);
  assert.equal(bins.length, 10);
  assert.deepEqual(bins[0], { from_ms: 0, to_ms: 100, launched: 2, finished: 1, fresh: 1, reused: 0,
    responses: 1, failures: 0, inflight_end: 1, inflight_peak: 2 });
  assert.deepEqual(bins[1], { from_ms: 100, to_ms: 200, launched: 1, finished: 1, fresh: 0, reused: 1,
    responses: 0, failures: 0, inflight_end: 2, inflight_peak: 2 });
  assert.deepEqual(bins[2], { from_ms: 200, to_ms: 300, launched: 0, finished: 0, fresh: 0, reused: 0,
    responses: 0, failures: 0, inflight_end: 2, inflight_peak: 2 });
  assert.equal(bins[3].reused, 1);
  assert.equal(bins[3].responses, 1);
  assert.equal(bins[3].inflight_peak, 2);
  assert.equal(bins[9].inflight_end, 1);
  assert.deepEqual(cutoff, { launched: 3, finished: 2, fresh: 1, reused: 1, responses: 1, failures: 0,
    inflight_end: 2, inflight_peak: 2 });
  assert.deepEqual(total, { launched: 3, finished: 3, fresh: 1, reused: 2, responses: 3, failures: 0,
    inflight_end: 0, inflight_peak: 2 });
});

test('512 pending clients stop launches even when writes and receipts arrive later', async t => {
  let clock = 0;
  t.mock.method(performance, 'now', () => clock);
  let release;
  const pending = new Promise(resolve => { release = resolve; });
  const task = timed(1, 2000, 20, async (user, sent, written) => {
    sent();
    if (user <= 400) written(user % 2 === 0);
    clock += 0.5;
    await pending;
    if (user > 400) written(true);
    return 'PENDING';
  }, paymentTrace());
  clock = 350;
  release();
  const row = await task;
  assert.deepEqual(row.stop_at, { reason: 'inflight', due_ms: 256, observed_ms: 256, remaining: 39488 });
  assert.equal(row.dropped, 1);
  assert.equal(row.pending, 512);
  const { first_second: bins, cutoff, total } = row.http_trace;
  assert.deepEqual(cutoff, { launched: 512, finished: 400, fresh: 200, reused: 200, responses: 0, failures: 0,
    inflight_end: 512, inflight_peak: 512 });
  assert.equal(cutoff.inflight_end, row.per_second.totals.cutoff_inflight);
  assert.equal(cutoff.responses, row.per_second.totals.window_paid);
  assert.equal(total.responses, row.per_second.totals.total_paid);
  assert.equal(total.inflight_end, row.per_second.totals.final_inflight);
  assert.equal(total.reused, 312);
  assert.equal(total.finished, 512);
  assert.deepEqual(bins.map(b => b.inflight_end), [200, 400, 512, 0, 0, 0, 0, 0, 0, 0]);
  assert.equal(bins[3].inflight_peak, 512);
  assert.equal(bins[3].finished, 112);
  assert.equal(bins[3].responses, 512);
});

test('failed captures retain only aggregate evidence with or without a request finish', async t => {
  const driver = require('./cloud-checkout.cjs');
  let clock = 0;
  t.mock.method(performance, 'now', () => clock);
  t.mock.method(driver, 'credential', () => 'private-identity');
  t.mock.method(driver, 'request', async (token, path, method, key, body, headers, written) => {
    if (path.includes('/2/')) throw new Error('private-error');
    written(false, { label: 'private-socket' });
    if (path.includes('/3/')) return { orderId: '3', paymentStatus: 'PENDING', merchantStatus: 'PENDING' };
    return { orderId: '1', paymentStatus: 'CAPTURED', merchantStatus: 'PENDING' };
  });
  const row = await timed(1, 4, 1, async (user, sent, written) => {
    sent();
    const result = capture(user, undefined, written);
    clock += 250;
    return result;
  }, paymentTrace());
  assert.deepEqual(row.failures, { other: 1, invalid_capture: 2 });
  assert.deepEqual(row.http_trace.total, { launched: 4, finished: 3, fresh: 3, reused: 0, responses: 1, failures: 3,
    inflight_end: 0, inflight_peak: 4 });
  assert.equal(row.http_trace.total.failures, row.per_second.totals.total_failures);
  assert.equal(row.http_trace.cutoff.inflight_end, 4);
  assert.ok(!JSON.stringify(row).includes('private-'));
});

test('separate CPU use from runnable wait and distinguish missing scheduler data', async () => {
  const before = { time: 10, cpu: {user: 2000, system: 1000}, runtime: 30000, runnable: 50000 };
  const after = { time: 110, cpu: {user: 22000, system: 6000}, runtime: 19030000, runnable: 41050000 };
  assert.deepEqual(scheduleCost(before, after), {
    elapsed_ms: 100, cpu_cores: 0.25, main_runtime_ms: 19, main_runnable_ms: 41,
  });
  assert.equal(scheduleCost(before, { ...after, runnable: undefined }).main_runnable_ms, null);
  assert.equal(scheduleCost(before, { ...after, runtime: 0 }).main_runtime_ms, null);
  const r = await timed(1, 1, 1, async () => 'PAID');
  assert.equal(r.completed, 1);
  assert.ok(!Object.hasOwn(r, 'http_trace'));
  assert.ok(r.client_to_cutoff.cpu_cores >= 0);
  assert.ok(r.client_to_cutoff.elapsed_ms >= 999);
});

test('slot pacing yields only near the boundary, never advances or backdates arrivals', async () => {
  let clock = 0;
  const pauses = [];
  const slots = [];
  const pause = async ms => { pauses.push(ms); clock += ms; };
  const tick = async () => { slots.push(clock); clock += 0.25; };
  assert.equal(await waitForSlot(60, 100, () => clock, pause, tick), 60);
  assert.deepEqual(pauses, [60]);
  assert.equal(await waitForSlot(99.75, 100, () => clock, pause, tick), 99.75);
  assert.ok(slots.length > 0 && slots.every(at => at >= 97));
  assert.equal(await waitForSlot(100, 100, () => clock, pause, tick), 100);
  clock = 99.7;
  assert.ok(await waitForSlot(99.75, 100, () => clock, pause, async () => { clock += 1; }) > 100);
});

test('no remote or gateway fallback', () => {
  const env = { GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    CHECKOUT_SCALE: 'true', CHECKOUT_ROUTE: 'direct', CHECKOUT_GATEWAY_PORT: '23180',
    CHECKOUT_SECOND_STACK: 'false', MODE: 'component-pay' };
  assert.equal(hosted(env), true);
  const second = { ...env, CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' };
  assert.equal(hosted(second), true);
  assert.throws(() => require('./cloud-checkout.cjs').pathPort('/api/coupon/claim/1', second, 0));
  assert.equal(hosted({ ...env, CHECKOUT_ROUTE: 'gateway' }), false);
  assert.throws(() => hosted({ ...env, RUNNER_ENVIRONMENT: 'self-hosted' }));
});
