const fs = require('node:fs');
const { setTimeout: sleep, setImmediate: yieldTurn } = require('node:timers/promises');
const { scheduleCost, waitForSlot } = require('./cloud-component.cjs');
const { createTimeline } = require('./steady-state.cjs');
const driver = require('./cloud-checkout.cjs');
const { createOrderState, orderOperation, recoverReceipt, recoverTimeouts } = require('./cloud-orders.cjs');

const COLLISION_SUITE = 'component-activity-collision';
const REVERSE_SUITE = 'component-activity-reverse';
const ALLOWED_SUITES = [COLLISION_SUITE, REVERSE_SUITE];
const MIN_FIRST = 560000000;
const MAX_BUYER = 590000000;
const COHORT_STRIDE = 100000;
const MAX_FIRST = MAX_BUYER - COHORT_STRIDE;
const MAX_DRAFTS = 100;
const ALLOWED_RATES = [1, 5, 10, 20, 40];
const ALLOWED_SECONDS = [1, 4, 20];
const ALLOWED_TOTALS = [1, 20, 200, 400, 800];
const FAILURE_CODE = /^(?:http_\d+_(?:-?\d+|invalid)|timeout|invalid_capture)$/;

const round = n => Number(n.toFixed(3));

function isPlainObject(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function requireExactKeys(value, keys, errorCode) {
  if (!isPlainObject(value)) throw new Error(errorCode);
  const actual = Object.keys(value);
  if (actual.length !== keys.length || keys.some(k => !Object.prototype.hasOwnProperty.call(value, k))) {
    throw new Error(errorCode);
  }
}

function isValidFirst(first) {
  return Number.isInteger(first) && first >= MIN_FIRST && first <= MAX_FIRST
    && (first - MIN_FIRST) % COHORT_STRIDE === 0;
}

function validateScope(env = process.env) {
  if (env.MODE !== 'component-orders'
      || !ALLOWED_SUITES.includes(env.SUITE)
      || env.GITHUB_ACTIONS !== 'true'
      || env.GITHUB_EVENT_NAME !== 'workflow_dispatch'
      || env.RUNNER_OS !== 'Linux'
      || env.RUNNER_ENVIRONMENT !== 'github-hosted'
      || env.CHECKOUT_SECOND_STACK !== 'false'
      || env.CHECKOUT_ROUTE !== 'direct'
      || env.CHECKOUT_SCALE !== 'true'
      || env.CHECKOUT_GATEWAY_PORT !== '23180'
      || env.CLAIM_DIRECT === 'true'
      || typeof env.JWT_SECRET !== 'string' || env.JWT_SECRET.length === 0
      || driver.pathPort('/api/seckill/activities', env, 0) !== 23182
      || driver.pathPort('/api/orders/1/pay-confirmed?receiptVersion=2', env, 0) !== 23183) {
    throw new Error('isolated_only');
  }
}

function validateDraftsInput(payload) {
  requireExactKeys(payload, ['first', 'count', 'total', 'seconds'], 'invalid_drafts');
  const { first, count, total, seconds } = payload;
  if (!isValidFirst(first)
      || !Number.isInteger(count) || count < 1 || count > MAX_DRAFTS
      || first + count * COHORT_STRIDE > MAX_BUYER
      || !ALLOWED_TOTALS.includes(total)
      || !ALLOWED_SECONDS.includes(seconds)
      || !ALLOWED_RATES.includes(total / seconds)) {
    throw new Error('invalid_drafts');
  }
  return { first, count, total, seconds };
}

function validateDraftGroup(drafts, errorCode, env = process.env) {
  const allowedCounts = env.SUITE === REVERSE_SUITE ? [2, 6] : [2];
  if (!Array.isArray(drafts) || !allowedCounts.includes(drafts.length)) throw new Error(errorCode);
  const activities = new Set();
  const firsts = new Set();
  return drafts.map(item => {
    requireExactKeys(item, ['activity', 'first'], errorCode);
    if (!driver.id(item.activity) || !isValidFirst(item.first)) throw new Error(errorCode);
    if (activities.has(item.activity) || firsts.has(item.first)) throw new Error(errorCode);
    activities.add(item.activity);
    firsts.add(item.first);
    return { activity: item.activity, first: item.first };
  });
}

function validatePublishInput(payload, env = process.env) {
  requireExactKeys(payload, ['drafts'], 'invalid_publish');
  return { drafts: validateDraftGroup(payload.drafts, 'invalid_publish', env) };
}

function validateRunInput(payload, env = process.env) {
  requireExactKeys(payload, ['drafts', 'rate', 'seconds'], 'invalid_run');
  const drafts = validateDraftGroup(payload.drafts, 'invalid_run', env);
  const { rate, seconds } = payload;
  if (!ALLOWED_RATES.includes(rate) || !ALLOWED_SECONDS.includes(seconds)
      || !ALLOWED_TOTALS.includes(rate * seconds)) {
    throw new Error('invalid_run');
  }
  if (drafts.length === 6 && (env.SUITE !== REVERSE_SUITE || rate !== 10 || seconds !== 20)) {
    throw new Error('invalid_run');
  }
  return { drafts, rate, seconds };
}

function formatBeijingTime(epochMs, deltaSeconds) {
  return new Date(epochMs + (28800 + deltaSeconds) * 1000).toISOString().slice(0, 19).replace('T', ' ');
}

function draftEndMarginSeconds(seconds) {
  return seconds * 8 + 120;
}

async function createDrafts(payload, deps = {}) {
  const { first, count, total, seconds } = validateDraftsInput(payload);
  const makeCredential = deps.credential ?? driver.credential;
  const sendRequest = deps.request ?? driver.request;
  const epochNow = deps.epochNow ?? Date.now;
  const drafts = [];
  const seen = new Set();
  for (let i = 0; i < count; i++) {
    const draftFirst = first + i * COHORT_STRIDE;
    const nowMs = epochNow();
    const token = makeCredential(draftFirst - 1, 'ADMIN');
    const body = {
      name: 'Checkout ' + draftFirst,
      productCode: 'BENCH-' + draftFirst,
      productName: 'Benchmark item',
      seckillPrice: 1,
      originalPrice: 10,
      totalStock: total,
      startTime: formatBeijingTime(nowMs, -60),
      endTime: formatBeijingTime(nowMs, draftEndMarginSeconds(seconds)),
    };
    const activity = await sendRequest(token, '/api/seckill/activities', 'POST', null, body)
      .catch(e => { throw new Error('create_activity_' + e.message); });
    if (!driver.id(activity)) throw new Error('invalid_resource');
    if (seen.has(activity)) throw new Error('duplicate_activity');
    seen.add(activity);
    drafts.push({ activity, first: draftFirst });
  }
  return { drafts };
}

async function publishDrafts(payload, deps = {}, env = undefined) {
  const runtimeEnv = env ?? deps.env ?? process.env;
  const { drafts } = validatePublishInput(payload, runtimeEnv);
  const makeCredential = deps.credential ?? driver.credential;
  const sendRequest = deps.request ?? driver.request;
  await Promise.all(drafts.map(({ activity, first }) =>
    sendRequest(makeCredential(first - 1, 'ADMIN'), '/api/seckill/activities/' + activity + '/publish', 'POST')
      .catch(e => { throw new Error('publish_activity_' + e.message); })
  ));
  return { published: true };
}

function schedulePoint(now = () => performance.now()) {
  let fields = [];
  if (process.platform === 'linux') {
    try {
      fields = fs.readFileSync('/proc/thread-self/schedstat', 'utf8').trim().split(/\s+/).map(Number);
    } catch (error) {
      if (!['ENOENT', 'EACCES', 'EPERM'].includes(error.code)) throw error;
    }
  }
  return { time: now(), cpu: process.cpuUsage(), runtime: fields[0], runnable: fields[1] };
}

function alignedClock(origin, now) {
  let started = false;
  return () => {
    if (!started) {
      started = true;
      return origin;
    }
    return now();
  };
}

async function runCollision(payload, deps = {}, env = undefined) {
  const runtimeEnv = env ?? deps.env ?? process.env;
  const { drafts, rate, seconds } = validateRunInput(payload, runtimeEnv);
  const now = deps.now ?? (() => performance.now());
  const epochNow = deps.epochNow ?? Date.now;
  const pause = deps.pause ?? sleep;
  const yieldOnce = deps.yieldOnce ?? yieldTurn;
  const readPoint = deps.schedulePoint ?? (() => schedulePoint(now));
  const recover = deps.recoverReceipt ?? recoverReceipt;
  const planned = rate * seconds;
  const initial = readPoint();
  const origin = now();
  const epochOrigin = epochNow();
  const end = origin + seconds * 1000;

  const lanes = drafts.map(draft => {
    const state = createOrderState();
    return {
      draft,
      state,
      operation: orderOperation(draft.activity, 'plain', state, { ...deps, now }),
      timeline: createTimeline(seconds, alignedClock(origin, now)),
      active: new Set(),
      durations: [],
      delays: [],
      last: initial,
      stopped: false,
      firstLaunchPerf: null,
      stopPerf: null,
      drainPromise: null,
      r: {
        first: draft.first,
        rate,
        seconds,
        planned,
        launched: 0,
        peak: 0,
        completed: 0,
        pending: 0,
        late: 0,
        dropped: 0,
        failures: {},
      },
    };
  });

  function stopLane(lane) {
    if (lane.stopped) return;
    lane.stopped = true;
    const cutoffAt = now();
    lane.stopPerf = cutoffAt;
    lane.timeline.markCutoff(cutoffAt);
    lane.r.client_to_cutoff = scheduleCost(initial, readPoint());
    lane.drainPromise = Promise.all(lane.active).then(() => {
      lane.r.per_second = lane.timeline.finish(now());
    });
  }

  async function issue(lane, user) {
    const start = now();
    try {
      const status = await lane.operation(user, () => lane.timeline.recordHttp(now()));
      if (status === 'PENDING') lane.r.pending++;
      lane.durations.push(now() - start);
      lane.r.completed++;
      lane.timeline.recordOutcome('paid', now());
    } catch (error) {
      const code = FAILURE_CODE.test(error?.message) ? error.message : 'other';
      lane.r.failures[code] = (lane.r.failures[code] || 0) + 1;
      lane.timeline.recordOutcome('failure', now());
    }
  }

  for (let i = 0; i < planned; i++) {
    const due = origin + i * 1000 / rate;
    if (now() < due) await waitForSlot(due, end, now, pause, yieldOnce);
    const offset = i % lanes.length;
    for (let step = 0; step < lanes.length; step++) {
      const index = (offset + step) % lanes.length;
      const lane = lanes[index];
      if (lane.stopped) continue;
      const arrived = now();
      const delay = arrived - due;
      lane.delays.push(delay);
      if (delay > 100) lane.r.late_interval = scheduleCost(lane.last, readPoint());
      if (delay > 100 || arrived >= end || lane.active.size >= 512 || Object.keys(lane.r.failures).length) {
        const reason = lane.active.size >= 512 ? 'inflight' : delay > 100 ? 'late'
          : arrived >= end ? 'window_end' : 'failure';
        lane.r.stop_at = { reason, due_ms: due - origin, observed_ms: arrived - origin, remaining: planned - i };
        if (reason === 'inflight') lane.r.dropped++;
        else if (reason !== 'failure') lane.r.late++;
        stopLane(lane);
        continue;
      }
      if (lane.firstLaunchPerf === null) lane.firstLaunchPerf = arrived;
      lane.timeline.recordArrival(arrived);
      const task = issue(lane, lane.draft.first + i).finally(() => lane.active.delete(task));
      lane.active.add(task);
      lane.r.launched++;
      lane.r.peak = Math.max(lane.r.peak, lane.active.size);
      if (now() - lane.last.time >= 1000) lane.last = readPoint();
    }
    if (lanes.every(lane => lane.stopped)) break;
  }

  if (lanes.some(lane => !lane.stopped && lane.r.launched === planned)) {
    await waitForSlot(end, end, now, pause, yieldOnce);
  }
  for (const lane of lanes) {
    if (!lane.stopped) stopLane(lane);
  }
  await Promise.all(lanes.map(lane => lane.drainPromise));

  const rows = await Promise.all(lanes.map(async lane => {
    await recoverTimeouts(lane.r, lane.draft.activity, lane.draft.first, 'plain', lane.state, recover);
    const durations = Object.fromEntries(
      Object.entries(lane.state.times).map(([k, values]) => [k, driver.distribution(values)])
    );
    const totalLatency = lane.durations.length ? driver.distribution(lane.durations) : null;
    lane.r.durations = durations;
    lane.r.latency_ms = { ...(totalLatency ?? {}), visible: null, pay: null, ...durations };
    lane.r.launch_delay_ms = driver.distribution(lane.delays);
    lane.r.clock_ms = [
      epochOrigin,
      epochOrigin + Math.max(1, Math.ceil(lane.r.per_second.window_seconds * 1000)),
    ];
    return {
      ...lane.r,
      mode: 'plain',
      activity: lane.draft.activity,
      calls: lane.state.calls,
      receipts: lane.state.receipts,
      awaited_orders: lane.state.awaited,
    };
  }));

  const starts = lanes.map(lane => lane.firstLaunchPerf ?? lane.stopPerf ?? origin);
  return { rows, start_skew_ms: round(Math.max(...starts) - Math.min(...starts)) };
}

function parseInput(raw) {
  try {
    return JSON.parse(raw);
  } catch {
    throw new Error('invalid_json');
  }
}

async function runCli(argv = process.argv.slice(2), env = process.env, rawInput = null, deps = {}) {
  validateScope(env);
  if (argv.length !== 1 || !['drafts', 'publish', 'run'].includes(argv[0])) {
    throw new Error('invalid_step');
  }
  const text = rawInput === null ? fs.readFileSync(0, 'utf8') : rawInput;
  const payload = parseInput(text);
  if (argv[0] === 'drafts') return createDrafts(payload, deps);
  if (argv[0] === 'publish') return publishDrafts(payload, deps, env);
  return runCollision(payload, deps, env);
}

if (require.main === module) {
  runCli().then(result => process.stdout.write(JSON.stringify(result)))
    .catch(error => {
      console.error(/^[a-z0-9_]{1,64}$/.test(error?.message) ? error.message : 'collision_driver');
      process.exitCode = 1;
    })
    .finally(() => driver.close());
}

module.exports = {
  COLLISION_SUITE,
  REVERSE_SUITE,
  ALLOWED_SUITES,
  ALLOWED_RATES,
  ALLOWED_SECONDS,
  ALLOWED_TOTALS,
  validateScope,
  validateDraftsInput,
  validatePublishInput,
  validateRunInput,
  draftEndMarginSeconds,
  createDrafts,
  publishDrafts,
  runCollision,
  runCli,
};
