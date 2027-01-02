const { setTimeout: wait } = require('node:timers/promises');
const { request, credential, setup, close, port, idleSockets } = require('./cloud-checkout.cjs');
const { drive, validate, prepareBuyers, receiptId, checkRevocations, sessionEndpoint, cohortStride, cohorts, clientDiagnostics, preloadedPool, preconnectAllowed } = require('./cloud-claims.cjs');

const intervals = [25, 50, 100, 200, 400, 800];
function postPath(template, env = process.env) {
  const path = '/api/coupon/claim/' + template + '/requests?receiptVersion=2';
  return env.WALLET_AUTH === 'plain' ? path : path + '&awaitDelivery=true';
}

function fixedRate(env) {
  if (env.WALLET_BURST_RATE === undefined) return null;
  if (!['2000', '3000', '4000', '5000', '6000', '8000', '10000'].includes(env.WALLET_BURST_RATE)
      || env.WALLET_STEADY !== 'true') throw new Error('invalid_wallet_rate');
  return Number(env.WALLET_BURST_RATE);
}

function sessionAllowed(env) {
  if (env.WALLET_CEILING !== 'true' || env.WALLET_ARM !== 'direct') return false;
  if (env.WALLET_STEADY !== undefined) {
    return env.WALLET_STEADY === 'true' && env.WALLET_AUTH === 'plain' && env.CHECKOUT_SECOND_STACK === 'false';
  }
  if (env.WALLET_AUTH === undefined) return env.CHECKOUT_SECOND_STACK === 'false';
  return ['plain', 'waiting'].includes(env.WALLET_AUTH) && ['true', 'false'].includes(env.CHECKOUT_SECOND_STACK);
}
function redisScaleAllowed(env) {
  return env.WALLET_REDIS_SCALE === 'true' && env.WALLET_REDIS_PAIR === 'true'
    && ['redis', 'direct'].includes(env.WALLET_ARM)
    && (env.WALLET_SCHEDULE === undefined || (env.WALLET_ARM === 'redis' && ['strict', 'explore'].includes(env.WALLET_SCHEDULE)))
    && env.GITHUB_EVENT_NAME === 'workflow_dispatch'
    && env.WALLET_CEILING === undefined && env.WALLET_AUTH === undefined
    && env.WALLET_STEADY === undefined && env.WALLET_BURST_RATE === undefined;
}
const pairedRampSuites = new Set(['component-wallet-reuse', 'component-wallet-reuse-reverse']);
function validComparison(env) {
  if (env.WALLET_PRECONNECT !== undefined && !preconnectAllowed(env)) return false;
  if (env.WALLET_PRIME !== undefined &&
      (env.WALLET_PRIME !== '1000' || env.WALLET_FIXED_TARGET !== '4000' || env.WALLET_HTTP_TRACE !== 'true')) return false;
  if (env.WALLET_CATCHUP !== undefined &&
      (env.WALLET_CATCHUP !== 'bounded' || env.WALLET_PRIME !== '1000' || env.WALLET_INTAKE_ONLY !== 'true')) return false;
  if (env.WALLET_LADDER !== undefined) {
    if (env.WALLET_CATCHUP !== 'bounded') return false;
    if (env.WALLET_LADDER === 'paired-ramp') {
      if (!pairedRampSuites.has(env.SUITE) || !['false', 'true'].includes(env.CHECKOUT_SECOND_STACK)) return false;
    } else if (!['bounded', 'ramp'].includes(env.WALLET_LADDER) || env.CHECKOUT_SECOND_STACK === 'true') {
      return false;
    }
  }
  if (env.WALLET_HTTP_TRACE === undefined) return true;
  return env.WALLET_HTTP_TRACE === 'true' && env.WALLET_COMMIT_CLOCK === 'true'
    && env.WALLET_KAFKA_PAIR === 'true' && env.WALLET_ARM === 'redis'
    && env.WALLET_SCHEDULE === undefined && env.WALLET_PRECONNECT === undefined
    && redisScaleAllowed(env);
}
const getPath = template => '/api/coupon/claim/' + template + '/receipt?receiptVersion=2';

function scope(env, listener) {
  fixedRate(env);
  if (((env.WALLET_AUTH !== undefined || env.WALLET_STEADY !== undefined) && !sessionAllowed(env)) ||
      ((env.WALLET_REDIS_SCALE !== undefined || env.WALLET_SCHEDULE !== undefined) && !redisScaleAllowed(env)) ||
      !validComparison(env) ||
      env.GITHUB_ACTIONS !== 'true' || env.RUNNER_ENVIRONMENT !== 'github-hosted' || env.RUNNER_OS !== 'Linux' ||
      env.CLAIM_DIRECT !== 'true' || env.CLAIM_CAPACITY_RUN !== 'true' || env.CHECKOUT_SCALE !== 'true' ||
      !env.JWT_SECRET || !['async', 'direct', 'redis'].includes(env.WALLET_ARM) ||
      (env.WALLET_ARM === 'redis' && env.WALLET_REDIS_PAIR !== 'true') ||
      !sessionEndpoint(env.CHECKOUT_SECOND_STACK, env.CHECKOUT_GATEWAY_PORT, listener) ||
      (env.CHECKOUT_ROUTE && env.CHECKOUT_ROUTE !== 'gateway')) throw new Error('invalid_wallet_scope');
}

const ceilingPlan = [
  [10, 30], [200, 30], [600, 30], [1000, 30], [1600, 30], [1600, 60],
  [2000, 30], [3000, 30], [3000, 60], [4000, 30], [4000, 60]
];

const steadyPlan = [...ceilingPlan.slice(0, 7), [2000, 60], ...ceilingPlan.slice(7)];
const redisPairPlan = [[10, 15], [50, 30], [100, 30]];
const schedulePlan = [[100, 15], [4000, 30]];
const redisScalePlan = [
  [100, 15], [600, 30], [1000, 30], [2000, 30], [3000, 30],
  [4000, 30], [6000, 30], [8000, 30], [10000, 15]
];
const clockPlan = [[10, 30], ...redisScalePlan.slice(0, 6), [4000, 60], ...redisScalePlan.slice(6)];
const targetPlan = [[10, 30], [100, 15], [4000, 30], [4000, 60]];
const primeTargetPlan = [...targetPlan.slice(0, 2), [1000, 30], ...targetPlan.slice(2)];
const ladderPlan = [...primeTargetPlan, [6000, 30], [8000, 30], [10000, 15]];
const ladderCatchupRates = new Set([6000, 8000, 10000]);

function selectedPlan(env) {
  if (env.WALLET_FIXED_TARGET !== undefined &&
      (env.WALLET_FIXED_TARGET !== '4000' || env.WALLET_COMMIT_CLOCK !== 'true')) {
    throw new Error('invalid_clock_profile');
  }
  if (env.WALLET_COMMIT_CLOCK === 'true') {
    if (env.WALLET_KAFKA_PAIR !== 'true' || env.WALLET_ARM !== 'redis' || env.WALLET_SCHEDULE !== undefined
        || !redisScaleAllowed(env)) throw new Error('invalid_clock_profile');
    if (env.WALLET_LADDER === 'bounded') return ladderPlan;
    if (env.WALLET_LADDER === 'ramp' || env.WALLET_LADDER === 'paired-ramp') return clockPlan;
    if (env.WALLET_PRIME === '1000') return primeTargetPlan;
    return env.WALLET_FIXED_TARGET ? targetPlan : clockPlan;
  }
  return env.WALLET_SCHEDULE ? schedulePlan : redisScalePlan;
}

function cohort(args, env = process.env) {
  if (!validComparison(env)) throw new Error('invalid_wallet_scope');
  if (args.length !== 3 || args.some(n => !/^[1-9]\d*$/.test(n))) throw new Error('invalid_cohort');
  const [first, rate, seconds] = args.map(Number);
  const target = fixedRate(env);
  const scale = env.WALLET_REDIS_SCALE !== undefined || env.WALLET_SCHEDULE !== undefined;
  if (scale && !redisScaleAllowed(env)) throw new Error('invalid_redis_wallet_cohort');
  validate(first, rate, seconds, true, scale ? rate : target);
  const index = (first - 800000000) / cohortStride;
  if (env.WALLET_REDIS_PAIR === 'true') {
    const plan = scale ? selectedPlan(env) : redisPairPlan;
    const step = plan[index];
    if (target || env.WALLET_CEILING || !['redis', 'direct'].includes(env.WALLET_ARM)
        || !Number.isInteger(index) || step?.[0] !== rate || step?.[1] !== seconds
        || rate * seconds >= cohortStride) throw new Error('invalid_redis_wallet_cohort');
    return [first, rate, seconds];
  }
  if (env.WALLET_CEILING === 'true') {
    const plan = target ? [[600, 15], [600, 15], [target, target === 10000 ? 15 : 30]]
      : env.WALLET_STEADY === 'true' ? steadyPlan : ceilingPlan;
    if (!sessionAllowed(env) ||
        plan[index]?.[0] !== rate || plan[index]?.[1] !== seconds ||
        rate * seconds >= cohortStride) throw new Error('invalid_wallet_ceiling');
    return [first, rate, seconds];
  }
  if (!Number.isInteger(index) || index < 0 || index >= 16 || rate * seconds >= cohortStride ||
      !(rate === 10 && [15, 30].includes(seconds) || [200, 600, 1000, 1600].includes(rate) && seconds === 30 ||
        rate === 1600 && seconds === 60)) throw new Error('invalid_wallet_profile');
  return [first, rate, seconds];
}

function traffic(seconds, now = () => performance.now()) {
  const post = new Array(seconds).fill(0);
  const poll = new Array(seconds).fill(0);
  const all = new Array(seconds).fill(0);
  const counts = { http_bins: all, post_bins: post, poll_bins: poll, polls: 0, pending: 0, http_calls: 0, quota_headers: 0 };
  let start;
  return {
    counts,
    accepted() {
      if (now() - start < seconds * 1000) counts.initial_in_window = (counts.initial_in_window || 0) + 1;
    },
    headers(values) {
      if (Object.hasOwn(values, 'x-ratelimit-remaining')) counts.quota_headers++;
    },
    clock() {
      const tick = now();
      start ??= tick;
      return tick;
    },
    elapsedUs() {
      return Math.round((now() - start) * 1000);
    },
    record(query) {
      const second = Math.floor((now() - start) / 1000);
      if (!Number.isSafeInteger(second) || second < 0 || second >= seconds + 30) throw new Error('invalid_http_clock');
      while (all.length <= second) {
        all.push(0);
        post.push(0);
        poll.push(0);
      }
      all[second]++;
      if (query) {
        poll[second]++;
        counts.polls++;
      } else {
        post[second]++;
      }
      counts.http_calls++;
    }
  };
}

async function delivered(template, key, token, written, arm, clock, send = request, pause = wait, env = process.env) {
  const invoke = query => {
    clock.record(query);
    return query ? send(token, getPath(template), 'GET', key, null, clock.headers)
      : send(token, postPath(template, env), 'POST', key, null, clock.headers, written);
  };
  const deadline = clock.clock() + 4500;
  const paired = env.WALLET_REDIS_PAIR === 'true';
  const unknown = value => value == null || value.state === 'UNKNOWN' && value.claimId == null && value.userCouponId == null;
  let receipt = await invoke(false);
  let original = paired && unknown(receipt) ? null : receiptId(receipt);
  if (original !== null && env.WALLET_KAFKA_PAIR === 'true') clock.accepted();
  if (receipt?.state === 'DELIVERED') return receipt;
  clock.counts.pending++;
  if (arm !== 'async' && !paired) throw new Error('invalid_receipt');
  for (const delay of intervals) {
    if (clock.clock() + delay >= deadline) break;
    await pause(delay);
    if (clock.clock() >= deadline) break;
    receipt = await invoke(true);
    if (paired && unknown(receipt)) continue;
    const observed = receiptId(receipt);
    original ??= observed;
    if (observed !== original) throw new Error('invalid_receipt');
    if (receipt.state === 'DELIVERED') {
      clock.readBack?.(key);
      return receipt;
    }
  }
  throw new Error('timeout');
}

const directOptions = Object.freeze({ index: null, clearDeadline: true });

function sendPost(token, path, key, written, clock, send, options) {
  clock.record(false);
  const observe = options.record ? (reused, socket) => {
    options.record(socket, reused);
    written(reused);
  } : written;
  return send(token, path, 'POST', key, null, clock.headers, observe, options);
}

function directPost(token, path, key, written, clock, send = request, options = directOptions) {
  return sendPost(token, path, key, written, clock, send, options).then(receipt => {
    if (receipt?.state !== 'DELIVERED') {
      if (receipt?.state === 'PENDING') clock.counts.pending++;
      throw new Error('invalid_receipt');
    }
    return receipt;
  });
}

async function submitOnly(token, path, key, written, clock, send = request, options = directOptions) {
  const receipt = await sendPost(token, path, key, written, clock, send, options);
  if (receipt?.state !== 'PENDING') throw new Error('unexpected_intake_receipt');
  receiptId(receipt);
  clock.accepted();
  clock.counts.pending++;
  return receipt;
}

function traceSlot(key, first, limit) {
  if (typeof key !== 'string' || !/^issue-\d+$/.test(key)) throw new Error('invalid_trace_key');
  const index = Number(key.slice('issue-'.length)) - first;
  if (!Number.isSafeInteger(index) || index < 0 || index >= limit) throw new Error('invalid_trace_key');
  return index;
}

async function measure(args, arm, env = process.env, deps = {}) {
  const [first, rate, seconds] = cohort(args, env);
  const create = deps.setup ?? setup;
  const sign = deps.credential ?? credential;
  const prepare = deps.prepareBuyers ?? prepareBuyers;
  const runDrive = deps.drive ?? drive;
  const sendRequest = deps.request ?? request;
  const openPool = deps.preloadedPool ?? preloadedPool;
  const closeAgent = deps.close ?? close;
  const listener = deps.port ?? port;
  const createDiagnostics = deps.clientDiagnostics ?? clientDiagnostics;
  const pause = deps.pause ?? wait;
  const gc = deps.gc ?? global.gc;
  const target = fixedRate(env);
  const scale = redisScaleAllowed(env);
  const intake = env.WALLET_INTAKE_ONLY === 'true';
  if (intake && (!scale || arm !== 'redis' || env.WALLET_KAFKA_PAIR !== 'true' || env.WALLET_SCHEDULE !== undefined)) {
    throw new Error('invalid_intake_mode');
  }
  const preconnect = env.WALLET_PRECONNECT !== undefined;
  if (preconnect) scope(env, listener);
  const useIntakePool = preconnect && rate === 4000 && [30, 60].includes(seconds);
  const { template } = await create(first, rate * seconds, seconds, true, false, arm === 'redis');
  const allowedRate = scale ? rate : target;
  const storage = target || scale ? 'buffer' : 'array';
  const traced = env.WALLET_COMMIT_CLOCK === 'true' && scale;
  const diagnostics = env.WALLET_STEADY === 'true' || scale ? createDiagnostics(storage, traced ? 'auto' : null, traced) : null;
  let pool;
  try {
    const preparing = performance.now();
    const take = prepare(first, rate, seconds, sign, storage, allowedRate);
    if ((target && target === rate) || useIntakePool) {
      closeAgent();
      pool = await openPool(1536, env, listener);
    }
    if ((target || scale) && !traced) gc();
    const prepared = performance.now() - preparing;
    diagnostics?.prepared();
    const clock = traffic(seconds, deps.now);
    const httpTrace = env.WALLET_HTTP_TRACE === 'true';
    const traceRows = httpTrace ? [] : null;
    const tracedRequest = httpTrace ? (token, path, method, key, body, headers, written, reqOptions = directOptions) => {
      if (method !== 'POST') return sendRequest(token, path, method, key, body, headers, written, reqOptions);
      const slot = traceSlot(key, first, rate * seconds);
      const entry = [null, null, null];
      traceRows[slot] = entry;
      const observeWrite = written ? (reused, socket) => {
        const elapsed = written(reused, socket);
        if (Number.isInteger(elapsed)) entry[0] = elapsed;
        entry[2] = Boolean(reused);
        return elapsed;
      } : undefined;
      return sendRequest(token, path, method, key, body, headers, observeWrite,
        { ...reqOptions, index: first - 800000000 + slot, clearDeadline: true }).then(value => {
        entry[1] = clock.elapsedUs();
        return value;
      });
    } : sendRequest;
    if (env.WALLET_COMMIT_CLOCK === 'true' && !intake) {
      clock.counts.read_indices = [];
      clock.readBack = key => clock.counts.read_indices.push(Number(key.slice('issue-'.length)) - first);
    }
    const options = pool ? { ...pool.trial(), clearDeadline: true } : directOptions;
    const transport = scale
      ? (token, path, method, key, body, headers, written) =>
          tracedRequest(token, path, method, key, body, headers, written, directOptions)
      : tracedRequest;
    const send = intake ? (user, path, key, written) => submitOnly(take(user), path, key, written, clock, tracedRequest, options)
      : target ? (user, path, key, written) => directPost(take(user), path, key, written, clock, sendRequest, options)
      : (user, path, key, written) => delivered(template, key, take(user), written, arm, clock, transport, pause, env);
    const rampLadder = env.WALLET_LADDER === 'ramp' || env.WALLET_LADDER === 'paired-ramp';
    const boundedCatchup = env.WALLET_CATCHUP === 'bounded'
      && (rate === 4000 || ((env.WALLET_LADDER === 'bounded' || rampLadder) && ladderCatchupRates.has(rate)));
    const flushCatchup = env.WALLET_CATCHUP === 'bounded' && rampLadder
      && (rate === 2000 || rate === 3000) && seconds === 30;
    const catchupArgs = boundedCatchup ? ['bounded'] : flushCatchup ? ['flush'] : [];
    const result = await runDrive(first, rate, seconds, template, send, clock.clock, undefined, undefined,
      true, 'tick', pool?.free ?? idleSockets, diagnostics, allowedRate, scale ? 1.5 : undefined,
      env.WALLET_SCHEDULE === 'explore' && rate === 4000,
      env.WALLET_COMMIT_CLOCK === 'true' && rate >= 4000 ? 'observe' : 'off',
      ...catchupArgs);
    if (pool) result.writes.pool = pool.snapshot();
    if (diagnostics) {
      result.writes.prepared_buyers = rate * seconds;
      result.writes.preparation_ms = Math.round(prepared * 1000) / 1000;
    }
    if (clock.counts.http_calls !== result.samples.length + clock.counts.polls) throw new Error('incomplete_http_counts');
    if (env.WALLET_KAFKA_PAIR === 'true') clock.counts.initial_in_window ??= 0;
    if (intake) {
      clock.counts.receipt_clock = 'pending_only';
      clock.counts.initial_in_window = result.samples.reduce((total, sample) =>
        total + Number(sample[3] !== null && sample[2] < seconds * 1000), 0);
    }
    const httpTraceField = httpTrace
      ? { http_trace: Array.from({ length: result.samples.length }, (_, index) => traceRows[index] ?? [null, null, null]) }
      : {};
    return { ...result, ...httpTraceField, template, port: listener, ...clock.counts };
  } finally {
    pool?.dispose();
    diagnostics?.close();
  }
}

async function probe(arm, create = setup, sign = credential, send = request, pause = wait) {
  const buyer = 808000000;
  const { template } = await create(buyer, 2, 30, true, false, arm === 'redis');
  const token = sign(buyer);
  const key = 'issue-' + buyer;
  const clock = traffic(60);
  const submit = () => delivered(template, key, token, undefined, arm, clock, send, pause);
  const pair = await Promise.all([submit(), submit()]);
  const claimId = receiptId(pair[0]);
  if (receiptId(pair[1]) !== claimId) throw new Error('duplicate_claim');
  let rejected = false;
  try {
    const refusal = await send(token, postPath(template), 'POST', key + '-again');
    rejected = arm === 'redis' && refusal?.state === 'REJECTED' && refusal.refusalCode === 1005;
  } catch (error) {
    if (error.message !== 'http_200_1005') throw error;
    rejected = true;
  }
  if (!rejected) throw new Error('unexpected_second_grant');
  const replay = await send(token, postPath(template), 'POST', key);
  const query = await send(token, getPath(template), 'GET', key);
  if (![replay, query].every(v => receiptId(v) === claimId && v.state === 'DELIVERED')) throw new Error('wrong_replay');
  if (await send(sign(buyer + 1), getPath(template), 'GET', key) != null) throw new Error('foreign_receipt');
  const first = 809000000;
  const revocationTemplate = (await create(first, 16, 30, true, false, arm === 'redis')).template;
  const revocation = await checkRevocations(first, revocationTemplate, sign, send);
  return { template, buyer, claimId, same_key: true, limit: true, replay: true, isolated: true, revocation };
}

async function runSession(lines, publish, env = process.env, run = measure) {
  if (!sessionAllowed(env)) {
    throw new Error('invalid_wallet_session');
  }
  let stopped = false;
  await cohorts(lines, async (first, rate, seconds) => {
    if (stopped) throw new Error('wallet_session_stopped');
    const args = [first, rate, seconds].map(String);
    cohort(args, env);
    const result = await run(args, env.WALLET_ARM);
    stopped = Boolean(result.stop) || Object.keys(result.failures).length > 0;
    return result;
  }, publish, fixedRate(env));
}

async function runRedisScaleSession(lines, publish, env = process.env, run = measure, idle = idleSockets) {
  if (!redisScaleAllowed(env) || !validComparison(env)) {
    throw new Error('invalid_redis_scale_session');
  }
  let index = 0;
  let stopped = false;
  const plan = selectedPlan(env);
  for await (const line of lines) {
    if (stopped) throw new Error('wallet_session_stopped');
    if (index >= plan.length || !/^\d{9} (?:\d{2,4}|10000) \d{2}$/.test(line)) {
      throw new Error('invalid_redis_wallet_cohort');
    }
    const args = line.split(' ');
    const [first, rate, seconds] = cohort(args, env);
    const step = plan[index];
    if (first !== 800000000 + index * cohortStride || step[0] !== rate || step[1] !== seconds
        || rate * seconds >= cohortStride) {
      throw new Error('unexpected_cohort_order');
    }
    const before = idle();
    const result = await run(args, env.WALLET_ARM, env);
    result.writes.cohort = index++;
    result.writes.idle_before = result.writes.pool ? 0 : before;
    result.writes.idle_after = result.writes.pool?.free ?? idle();
    stopped = Boolean(result.stop) || Object.keys(result.failures ?? {}).length > 0;
    await publish(result);
  }
}

async function recovery(args, env, create = setup, send = request, sign = credential) {
  if (!redisScaleAllowed(env) || env.WALLET_ARM !== 'redis' || env.CHECKOUT_SECOND_STACK !== 'false'
      || env.WALLET_RESTART !== 'true' || env.WALLET_PRECONNECT !== undefined
      || env.WALLET_HTTP_TRACE !== undefined || env.WALLET_PRIME !== undefined
      || env.WALLET_CATCHUP !== undefined || env.WALLET_LADDER !== undefined) throw new Error('invalid_recovery_stack');
  const [action, user, template] = args;
  if (!/^80700000[0-3]$/.test(user)) throw new Error('invalid_recovery_buyer');
  if (action === 'create' && args.length === 2) return create(Number(user), 3, 30, true, false, true);
  if (args.length !== 3 || !/^[1-9][0-9]{0,18}$/.test(template)
      || !['submit', 'read'].includes(action)) throw new Error('invalid_recovery_operation');
  const query = action === 'read';
  return send(sign(Number(user)), query ? getPath(template) : postPath(template, { WALLET_AUTH: 'plain' }),
    query ? 'GET' : 'POST', 'issue-' + user);
}

async function main() {
  scope(process.env, port);
  const arm = process.env.WALLET_ARM;
  const args = process.argv.slice(2);
  if (args[0] === '--recovery') {
    process.stdout.write(JSON.stringify(await recovery(args.slice(1), process.env)));
    return;
  }
  if (args.length === 1 && (args[0] === '--session' || args[0] === '--redis-scale-session')) {
    const input = require('node:readline').createInterface({ input: process.stdin, crlfDelay: Infinity });
    const publish = async result => {
      if (!process.stdout.write(JSON.stringify(result) + '\n')) {
        await require('node:events').once(process.stdout, 'drain');
      }
    };
    try {
      if (args[0] === '--redis-scale-session') {
        await runRedisScaleSession(input, publish);
      } else {
        await runSession(input, publish);
      }
    } finally {
      input.close();
    }
    return;
  }
  if (process.env.WALLET_SCHEDULE && !(args.length === 1 && args[0] === '--probe')) throw new Error('invalid_wallet_session');
  const result = args.length === 1 && args[0] === '--probe' ? await probe(arm) : await measure(args, arm);
  process.stdout.write(JSON.stringify(result));
}

if (require.main === module) main().catch(error => {
  console.error(/^(http_\d{3}_(\d+|invalid)|[a-z_]{1,52})$/.test(error.message) ? error.message : 'driver_failed');
  process.exitCode = 1;
}).finally(close);

module.exports = { postPath, scope, cohort, traffic, delivered, directPost, submitOnly, measure, probe, runSession, runRedisScaleSession, recovery };
