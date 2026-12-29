const { setTimeout: sleep, setImmediate: yieldTurn } = require('node:timers/promises');
const fs = require('node:fs');
const driver = require('./cloud-checkout.cjs');
const { createTimeline, evaluateSteadyState } = require('./steady-state.cjs');

function classify(result, order) {
  if (result?.orderId !== order || result.paymentStatus !== 'CAPTURED' ||
      !['PENDING', 'PAID'].includes(result.merchantStatus)) throw new Error('invalid_capture');
  return result.merchantStatus;
}

function hosted(env) {
  return env.CHECKOUT_ROUTE === 'direct' && env.MODE === 'component-pay' &&
    driver.pathPort('/api/orders/1/pay-confirmed?receiptVersion=2', env, 0) ===
    (env.CHECKOUT_SECOND_STACK === 'true' ? 24183 : 23183);
}

async function capture(user, order = String(user), written) {
  const result = await driver.request(driver.credential(user), '/api/orders/' + order + '/pay-confirmed?receiptVersion=2',
    'POST', null, { expectedPayAmount: '1.00', expectedCouponId: 'NONE' }, undefined, written);
  return classify(result, order);
}

function paymentRate(rate, seconds, workers) {
  if (workers !== undefined && (!['1', '2'].includes(workers) || rate > 2000)) return false;
  if (rate === 1500) return workers !== undefined && seconds === 20;
  return [1, 20, 80, 160, 320, 640, 1000, 2000, 4000].includes(rate);
}

function paymentTrace() {
  const bucketMs = 100;
  const empty = () => ({ launched: 0, fresh: 0, reused: 0, responses: 0, failures: 0, inflight_peak: 0 });
  const first = Array.from({ length: 10 }, (_, i) =>
    ({ from_ms: i * bucketMs, to_ms: (i + 1) * bucketMs, ...empty() }));
  const total = empty();
  let cutoff;
  function record(elapsed, field) {
    total[field]++;
    if (elapsed >= 1000) return;
    const bucket = first[Math.floor(elapsed / bucketMs)];
    bucket[field]++;
    return bucket;
  }
  function snapshot(counts, previous = 0) {
    return { ...counts, finished: counts.fresh + counts.reused, inflight_peak: Math.max(previous, counts.inflight_peak),
      inflight_end: previous + counts.launched - counts.responses - counts.failures };
  }
  return {
    launch(elapsed) {
      const bucket = record(elapsed, 'launched');
      const active = total.launched - total.responses - total.failures;
      total.inflight_peak = Math.max(total.inflight_peak, active);
      if (bucket) bucket.inflight_peak = Math.max(bucket.inflight_peak, active);
    },
    written(elapsed, reused) { record(elapsed, reused ? 'reused' : 'fresh'); },
    outcome(elapsed, paid) { record(elapsed, paid ? 'responses' : 'failures'); },
    markCutoff() { cutoff = snapshot(total); },
    finish() {
      let active = 0;
      const buckets = first.map(counts => {
        const bucket = snapshot(counts, active);
        active = bucket.inflight_end;
        return bucket;
      });
      return { bucket_ms: bucketMs, first_second: buckets, cutoff, total: snapshot(total) };
    }
  };
}

async function measure(first, rate, seconds) {
  if (!hosted(process.env) || !Number.isInteger(first) || first < 871000000 || first > 872000000 ||
      !paymentRate(rate, seconds, process.env.CHECKOUT_CAPTURE_WORKERS) || ![1, 5, 20, 30, 60].includes(seconds)
      || rate * seconds > 80000) throw new Error('invalid_cohort');
  const result = await timed(first, rate, seconds, async (user, sent, written) => {
    sent();
    return capture(user, undefined, written);
  }, paymentTrace());
  result.captured = result.completed;
  result.capture_ms = result.latency_ms;
  return result;
}

function schedulePoint() {
  let fields = [];
  if (process.platform === 'linux') {
    try {
      fields = fs.readFileSync('/proc/thread-self/schedstat', 'utf8').trim().split(/\s+/).map(Number);
    } catch (error) {
      if (!['ENOENT', 'EACCES', 'EPERM'].includes(error.code)) throw error;
    }
  }
  return { time: performance.now(), cpu: process.cpuUsage(), runtime: fields[0], runnable: fields[1] };
}

function scheduleCost(start, stop) {
  const elapsed = stop.time - start.time;
  const cpu = stop.cpu.user + stop.cpu.system - start.cpu.user - start.cpu.system;
  const delta = key => Number.isFinite(stop[key]) && stop[key] >= start[key]
    ? (stop[key] - start[key]) / 1e6 : null;
  return { elapsed_ms: elapsed, cpu_cores: elapsed > 0 ? cpu / elapsed / 1000 : null,
    main_runtime_ms: delta('runtime'), main_runnable_ms: delta('runnable') };
}

async function waitForSlot(due, end, now = () => performance.now(), pause = sleep, yieldOnce = yieldTurn) {
  let at = now();
  while (at < due) {
    const remaining = due - at;
    if (end - at <= 3) await yieldOnce();
    else await pause(Math.max(1, Math.min(remaining, end - at - 2)));
    at = now();
  }
  return at;
}

async function timed(first, rate, seconds, operation, trace = null) {
  const active = new Set();
  const durations = [];
  const delays = [];
  const r = { first, rate, seconds, planned: rate * seconds, launched: 0, peak: 0, completed: 0,
    pending: 0, late: 0, dropped: 0, failures: {} };
  const initial = schedulePoint();
  let last = initial;
  const t = createTimeline(seconds);
  const written = trace ? reused => trace.written(performance.now() - t.start, reused) : undefined;
  const outcome = trace ? kind => {
    const at = performance.now();
    t.recordOutcome(kind, at);
    trace.outcome(at - t.start, kind === 'paid');
  } : t.recordOutcome;
  async function issue(user) {
    const start = performance.now();
    try {
      const status = await operation(user, () => t.recordHttp(), written);
      if (status === 'PENDING') r.pending++;
      durations.push(performance.now() - start);
      r.completed++;
      outcome('paid');
    } catch (error) {
      const code = /^(?:http_\d+_(?:-?\d+|invalid)|timeout|invalid_capture)$/.test(error.message) ? error.message : 'other';
      r.failures[code] = (r.failures[code] || 0) + 1;
      outcome('failure');
    }
  }
  const end = t.start + seconds * 1000;
  for (let i = 0; i < r.planned; i++) {
    const due = t.start + i * 1000 / rate;
    if (performance.now() < due) await waitForSlot(due, end);
    const arrived = performance.now();
    const delay = arrived - due;
    delays.push(delay);
    if (delay > 100) r.late_interval = scheduleCost(last, schedulePoint());
    if (delay > 100 || arrived >= end || active.size >= 512 || Object.keys(r.failures).length) {
      const reason = active.size >= 512 ? 'inflight' : delay > 100 ? 'late' : arrived >= end ? 'window_end' : 'failure';
      r.stop_at = { reason, due_ms: due - t.start, observed_ms: arrived - t.start, remaining: r.planned - i };
      if (reason === 'inflight') r.dropped++;
      else if (reason !== 'failure') r.late++;
      break;
    }
    t.recordArrival(arrived);
    trace?.launch(arrived - t.start);
    const task = issue(first + i).finally(() => active.delete(task));
    active.add(task);
    r.launched++;
    r.peak = Math.max(r.peak, active.size);
    if (performance.now() - last.time >= 1000) last = schedulePoint();
  }
  if (r.launched === r.planned) await waitForSlot(end, end);
  t.markCutoff();
  r.client_to_cutoff = scheduleCost(initial, schedulePoint());
  trace?.markCutoff();
  await Promise.all(active);
  r.per_second = t.finish();
  if (trace) r.http_trace = trace.finish();
  r.latency_ms = durations.length ? driver.distribution(durations) : null;
  r.launch_delay_ms = driver.distribution(delays);
  return r;
}

if (require.main === module) {
  if (process.argv[2] === 'evaluate') {
    const r = JSON.parse(fs.readFileSync(0, 'utf8'));
    process.stdout.write(JSON.stringify(evaluateSteadyState(r.per_second, { ...r, paid: r.completed })));
  } else {
    measure(...process.argv.slice(2).map(Number)).then(r => process.stdout.write(JSON.stringify(r)))
      .finally(() => driver.close());
  }
}

module.exports = { classify, hosted, timed, capture, scheduleCost, waitForSlot, paymentRate, paymentTrace };
