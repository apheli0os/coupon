const { setTimeout: sleep } = require('node:timers/promises');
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

async function capture(user, order = String(user)) {
  const result = await driver.request(driver.credential(user), '/api/orders/' + order + '/pay-confirmed?receiptVersion=2',
    'POST', null, { expectedPayAmount: '1.00', expectedCouponId: 'NONE' });
  return classify(result, order);
}

async function measure(first, rate, seconds) {
  if (!hosted(process.env) || !Number.isInteger(first) || first < 871000000 || first > 872000000 ||
      ![1, 20, 80, 160, 320, 640, 1000, 2000, 4000].includes(rate) || ![1, 5, 20, 30, 60].includes(seconds)
      || rate * seconds > 80000) throw new Error('invalid_cohort');
  const result = await timed(first, rate, seconds, async (user, sent) => {
    sent();
    return capture(user);
  });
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

async function timed(first, rate, seconds, operation) {
  const active = new Set();
  const durations = [];
  const delays = [];
  const r = { first, rate, seconds, planned: rate * seconds, launched: 0, peak: 0, completed: 0,
    pending: 0, late: 0, dropped: 0, failures: {} };
  const initial = schedulePoint();
  let last = initial;
  const t = createTimeline(seconds);
  async function issue(user) {
    const start = performance.now();
    try {
      const status = await operation(user, () => t.recordHttp());
      if (status === 'PENDING') r.pending++;
      durations.push(performance.now() - start);
      r.completed++;
      t.recordOutcome('paid');
    } catch (error) {
      const code = /^(?:http_\d+_(?:-?\d+|invalid)|timeout|invalid_capture)$/.test(error.message) ? error.message : 'other';
      r.failures[code] = (r.failures[code] || 0) + 1;
      t.recordOutcome('failure');
    }
  }
  const end = t.start + seconds * 1000;
  for (let i = 0; i < r.planned; i++) {
    const due = t.start + i * 1000 / rate;
    while (performance.now() < due) await sleep(Math.max(1, due - performance.now()));
    const delay = performance.now() - due;
    delays.push(delay);
    if (delay > 100) r.late_interval = scheduleCost(last, schedulePoint());
    if (delay > 100 || performance.now() >= end || active.size >= 512 || Object.keys(r.failures).length) {
      if (active.size >= 512) r.dropped++;
      else if (delay > 100 || performance.now() >= end) r.late++;
      break;
    }
    t.recordArrival();
    const task = issue(first + i).finally(() => active.delete(task));
    active.add(task);
    r.launched++;
    r.peak = Math.max(r.peak, active.size);
    if (performance.now() - last.time >= 1000) last = schedulePoint();
  }
  if (r.launched === r.planned) while (performance.now() < end) await sleep(Math.max(1, end - performance.now()));
  t.markCutoff();
  r.client_to_cutoff = scheduleCost(initial, schedulePoint());
  await Promise.all(active);
  r.per_second = t.finish();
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

module.exports = { classify, hosted, timed, capture, scheduleCost };
