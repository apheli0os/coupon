const { test } = require('node:test');
const assert = require('node:assert/strict');
const { postPath, scope, cohort, traffic, delivered, submitOnly, measure, probe, runSession, runRedisScaleSession } = require('./cloud-direct-wallet.cjs');
const { drive, prepareBuyers, validate } = require('./cloud-claims.cjs');

const receipt = (id = '501', state = 'DELIVERED') => ({ state, claimId: id, userCouponId: id });
const pending = () => receipt('501', 'PENDING');
const noWait = async () => {};

test('the isolated timing comparison reverses only flush reuse and repeats the real 4k windows', () => {
  const { calibrationPlan, flushArms } = require('./cloud-wallet-calibration.cjs');
  assert.deepEqual(flushArms(false), ['control', 'reuse']);
  assert.deepEqual(flushArms(true), flushArms(false).reverse());
  assert.deepEqual(calibrationPlan(), [[1000, 15, 'off'], [4000, 30, 'observe'], [4000, 60, 'observe']]);
});

test('grace calibration changes just the synthetic worker pool and reverses policy order', () => {
  const { allowed, clientPolicies, threadOptions } = require('./cloud-wallet-calibration.cjs');
  const env = { GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted',
    GITHUB_EVENT_NAME: 'workflow_dispatch', RUNNER_OS: 'Linux' };
  for (const suite of ['component-wallet-grace', 'component-wallet-grace-reverse']) {
    assert.ok(allowed({ ...env, SUITE: suite }));
    assert.ok(!allowed({ ...env, SUITE: suite, GITHUB_EVENT_NAME: 'push' }));
  }
  assert.ok(!allowed({ ...env, SUITE: 'component-wallet-pool' }));
  assert.deepEqual(clientPolicies('component-wallet-grace'), ['reuse', 'v8-one']);
  assert.deepEqual(clientPolicies('component-wallet-grace-reverse'), ['v8-one', 'reuse']);
  assert.deepEqual(clientPolicies('component-wallet-intake'), ['control', 'reuse']);
  assert.deepEqual(threadOptions('reuse'), []);
  assert.deepEqual(threadOptions('v8-one'), ['--v8-pool-size=1']);
});

test('clock calibration changes just V8 scheduling and reverses order on the same runner scope', () => {
  const { allowed, clientPolicies, threadOptions } = require('./cloud-wallet-calibration.cjs');
  const env = { GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted',
    GITHUB_EVENT_NAME: 'workflow_dispatch', RUNNER_OS: 'Linux' };
  for (const suite of ['component-wallet-clock', 'component-wallet-clock-reverse']) {
    assert.ok(allowed({ ...env, SUITE: suite }));
    for (const patch of [
      { GITHUB_EVENT_NAME: 'pull_request' },
      { RUNNER_OS: 'macOS' },
      { RUNNER_ENVIRONMENT: 'self-hosted' },
      { GITHUB_ACTIONS: 'false' },
    ]) {
      assert.ok(!allowed({ ...env, SUITE: suite, ...patch }));
    }
  }
  assert.deepEqual(clientPolicies('component-wallet-clock'), ['reuse', 'serial']);
  assert.deepEqual(clientPolicies('component-wallet-clock-reverse'), ['serial', 'reuse']);
  assert.deepEqual(threadOptions('serial'), ['--single-threaded']);
  assert.deepEqual(threadOptions('reuse'), []);
});

test('recovery requests require a hosted isolated Redis wallet and known operations', async () => {
  const { recovery } = require('./cloud-direct-wallet.cjs');
  const env = { WALLET_REDIS_SCALE: 'true', WALLET_REDIS_PAIR: 'true', WALLET_ARM: 'redis',
    GITHUB_EVENT_NAME: 'workflow_dispatch', CHECKOUT_SECOND_STACK: 'false', WALLET_RESTART: 'true' };
  const args = ['submit', '807000001', '42'];
  const identity = buyer => String(buyer);
  const send = async (...values) => values;
  assert.deepEqual(await recovery(args, env, null, send, identity),
    ['807000001', '/api/coupon/claim/42/requests?receiptVersion=2', 'POST', 'issue-807000001']);
  assert.deepEqual(await recovery(['read', ...args.slice(1)], env, null, send, identity),
    ['807000001', '/api/coupon/claim/42/receipt?receiptVersion=2', 'GET', 'issue-807000001']);
  await assert.rejects(recovery(args, { ...env, CHECKOUT_SECOND_STACK: 'true' }), /invalid_recovery_stack/);
  await assert.rejects(recovery(['submit', '807000005', '42'], env), /invalid_recovery_buyer/);
  await assert.rejects(recovery(['submit', '807000001', '../'], env), /invalid_recovery_operation/);
});

test('calibration is restricted to the isolated intake workflow and synthetic buyer route', () => {
  const { allowed, reply } = require('./cloud-wallet-calibration.cjs');
  const env = { SUITE: 'component-wallet-intake', GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted',
    GITHUB_EVENT_NAME: 'workflow_dispatch', RUNNER_OS: 'Linux' };
  assert.ok(allowed(env));
  for (const key of Object.keys(env)) assert.equal(allowed({ ...env, [key]: '' }), false);
  const path = '/api/coupon/claim/42/requests?receiptVersion=2';
  const key = 'issue-800000000';
  assert.deepEqual(JSON.parse(reply('POST', path, key)).data, receipt('800000000', 'PENDING'));
  assert.equal(reply('GET', path, key), null);
  assert.equal(reply('POST', path + '&awaitDelivery=true', key), null);
  assert.equal(reply('POST', path, 'issue-1'), null);
});

test('both Redis comparison arms use only the same low-rate cohorts in order', () => {
  for (const arm of ['redis', 'direct']) {
    const env = { WALLET_ARM: arm, WALLET_REDIS_PAIR: 'true' };
    const plan = [[10, 15], [50, 30], [100, 30]];
    for (const [index, [rate, seconds]] of plan.entries()) {
      const args = [800000000 + index * 300000, rate, seconds];
      assert.deepEqual(cohort(args.map(String), env), args);
    }
    assert.throws(() => cohort(['800300000', '100', '30'], env), /invalid_redis_wallet_cohort/);
    assert.throws(() => cohort(['800900000', '1600', '60'], env), /invalid_redis_wallet_cohort/);
    assert.throws(() => cohort(['800000000', '10', '15'], { ...env, WALLET_CEILING: 'true' }), /invalid_redis_wallet_cohort/);
    assert.throws(() => cohort(['800000000', '100', '15'], env), /invalid_redis_wallet_cohort/);
    assert.throws(() => cohort(['801800000', '6000', '30'], env), /invalid_cohort/);
  }
});

test('Redis scale cohorts require manual dispatch, matching pair arm, stride order and hosted isolation', async () => {
  const plan = [
    [100, 15], [600, 30], [1000, 30], [2000, 30], [3000, 30],
    [4000, 30], [6000, 30], [8000, 30], [10000, 15]
  ];
  const hosted = { GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true', CHECKOUT_SCALE: 'true', JWT_SECRET: 'test',
    CHECKOUT_SECOND_STACK: 'false', CHECKOUT_GATEWAY_PORT: '23180', GITHUB_EVENT_NAME: 'workflow_dispatch',
    WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true' };
  for (const arm of ['redis', 'direct']) {
    const env = { ...hosted, WALLET_ARM: arm };
    scope(env, 23181);
    scope({ ...env, CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' }, 24181);
    assert.equal(postPath('42', env), '/api/coupon/claim/42/requests?receiptVersion=2&awaitDelivery=true');
    for (const [index, [rate, seconds]] of plan.entries()) {
      const args = [800000000 + index * 300000, rate, seconds];
      assert.deepEqual(cohort(args.map(String), env), args);
    }
    for (const bad of [['800000000', '10', '15'], ['800000000', '100', '30'], ['800300000', '1000', '30'],
      ['800000001', '100', '15'], ['802700000', '10000', '15']]) {
      assert.throws(() => cohort(bad, env), /invalid_redis_wallet_cohort/);
    }
    for (const bad of [['801800000', '6000', '15'], ['802100000', '8000', '15'], ['802400000', '10000', '30']]) {
      assert.throws(() => cohort(bad, env), /invalid_cohort/);
    }
    for (const patch of [{ GITHUB_EVENT_NAME: 'pull_request' }, { GITHUB_EVENT_NAME: undefined },
      { WALLET_REDIS_PAIR: undefined }, { WALLET_REDIS_PAIR: 'false' }, { WALLET_REDIS_SCALE: 'false' },
      { WALLET_ARM: 'async' }, { WALLET_CEILING: 'true' }, { WALLET_AUTH: 'plain' }, { WALLET_STEADY: 'true' }]) {
      const invalid = { ...env, ...patch };
      assert.throws(() => scope(invalid, 23181), /invalid_wallet_scope/);
      assert.throws(() => cohort(['800300000', '600', '30'], invalid), /invalid_redis_wallet_cohort/);
    }
    assert.throws(() => scope({ ...env, WALLET_BURST_RATE: '6000' }, 23181), /invalid_wallet_rate/);
    assert.throws(() => cohort(['801800000', '6000', '30'], { ...env, WALLET_BURST_RATE: '6000' }), /invalid_wallet_rate/);
    for (const patch of [{ RUNNER_OS: 'Windows' }, { RUNNER_ENVIRONMENT: 'self-hosted' },
      { GITHUB_ACTIONS: 'false' }, { CHECKOUT_ROUTE: 'direct' }]) {
      assert.throws(() => scope({ ...env, ...patch }, 23181), /invalid_wallet_scope/);
    }
    assert.throws(() => scope(env, 24181), /invalid_wallet_scope/);
    await assert.rejects(runSession(['800000000 100 15'], noWait, env, async () => ({ writes: {}, stop: '', failures: {} })),
      /invalid_wallet_session/);
  }
});

test('only a manually paired Redis target can opt into exploration and warmup stays strict', async () => {
  for (const policy of ['strict', 'explore']) {
    const env = { WALLET_REDIS_SCALE: 'true', WALLET_REDIS_PAIR: 'true', WALLET_ARM: 'redis',
      GITHUB_EVENT_NAME: 'workflow_dispatch', WALLET_SCHEDULE: policy };
    const lines = ['800000000 100 15', '800300000 4000 30'];
    const observed = [];
    const run = (args, arm, scope) => measure(args, arm, scope, {
      setup: async () => ({ template: '55' }), prepareBuyers: () => () => 't', gc: () => {},
      clientDiagnostics: () => ({ prepared() {}, close() {} }),
      drive: async (...args) => {
        observed.push(args.at(-2));
        assert.equal(args.at(-1), 'off');
        return { samples: [], writes: {}, stop: '', failures: {} };
      }
    });
    await runRedisScaleSession(lines, noWait, env, run, () => 0);
    assert.deepEqual(observed, [false, policy === 'explore']);
    assert.throws(() => cohort(['800300000', '600', '30'], env));
    for (const invalid of [{ WALLET_ARM: 'direct' }, { WALLET_SCHEDULE: 'other' },
      { GITHUB_EVENT_NAME: 'push' }, { WALLET_REDIS_SCALE: undefined }]) {
      assert.throws(() => cohort(['800300000', '4000', '30'], { ...env, ...invalid }));
    }
  }
});

test('only measured Kafka cohorts use the automatic collector and observe high rate starts', async () => {
  const env = { WALLET_REDIS_SCALE: 'true', WALLET_REDIS_PAIR: 'true', WALLET_ARM: 'redis',
    GITHUB_EVENT_NAME: 'workflow_dispatch', WALLET_COMMIT_CLOCK: 'true', WALLET_KAFKA_PAIR: 'true' };
  const observed = [];
  const run = (args, arm, scope) => measure(args, arm, scope, {
    setup: async () => ({ template: '55' }), prepareBuyers: () => () => 't', gc: () => assert.fail('forced collection'),
    clientDiagnostics: (storage, mode, reuse) => {
      assert.equal(mode, 'auto');
      assert.equal(reuse, true);
      return { prepared() {}, close() {} };
    },
    drive: async (...args) => {
      observed.push([args[1], args.at(-1)]);
      return { samples: [], writes: {}, stop: '', failures: {} };
    }
  });
  const rates = [10, 100, 600, 1000, 2000, 3000, 4000, 4000, 6000, 8000, 10000];
  const lines = rates.map((rate, index) =>
    [800000000 + index * 300000, rate, index === 7 ? 60 : [100, 10000].includes(rate) ? 15 : 30].join(' '));
  await runRedisScaleSession(lines, noWait, env, run, () => 0);
  assert.deepEqual(observed, rates.map(rate => [rate, rate < 4000 ? 'off' : 'observe']));
  assert.throws(() => cohort(lines[0].split(' '), { ...env, WALLET_KAFKA_PAIR: undefined }), /invalid_clock_profile/);
  assert.throws(() => cohort(['800000000', '100', '15'], env), /invalid_redis_wallet_cohort/);
});

test('fixed Kafka diagnosis requires the measured profile and separate complete cohorts in order', async () => {
  const env = { WALLET_REDIS_SCALE: 'true', WALLET_REDIS_PAIR: 'true', WALLET_ARM: 'redis',
    GITHUB_EVENT_NAME: 'workflow_dispatch', WALLET_COMMIT_CLOCK: 'true', WALLET_KAFKA_PAIR: 'true',
    WALLET_FIXED_TARGET: '4000' };
  const steps = ['800000000 10 30', '800300000 100 15', '800600000 4000 30', '800900000 4000 60'];
  const seen = [];
  const run = async args => {
    seen.push(args.join(' '));
    return { writes: {}, failures: {} };
  };
  await runRedisScaleSession(steps, noWait, env, run, () => 0);
  assert.deepEqual(seen, steps);
  await assert.rejects(runRedisScaleSession([steps[3]], noWait, env, run, () => 0), /unexpected_cohort_order/);
  for (const invalid of [{ WALLET_COMMIT_CLOCK: undefined }, { WALLET_FIXED_TARGET: '6000' },
    { WALLET_KAFKA_PAIR: undefined }]) {
    assert.throws(() => cohort(steps[2].split(' '), { ...env, ...invalid }), /invalid_clock_profile/);
  }
  for (const line of ['800600000 600 30', '800600000 4000 60', '801200000 6000 30']) {
    assert.throws(() => cohort(line.split(' '), env), /invalid_redis_wallet_cohort/);
  }
});

test('Redis scale measure uses buffer storage, gc, diagnostics, directOptions, tailSpinMs and delivered without burst paths', async () => {
  const base = { GITHUB_EVENT_NAME: 'workflow_dispatch', WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true' };
  const cases = [
    { arm: 'redis', args: ['801800000', '6000', '30'], rate: 6000, seconds: 30, first: 801800000, poll: true },
    { arm: 'direct', args: ['802100000', '8000', '30'], rate: 8000, seconds: 30, first: 802100000, poll: false },
    { arm: 'redis', args: ['802400000', '10000', '15'], rate: 10000, seconds: 15, first: 802400000, poll: false }
  ];
  for (const item of cases) {
    const env = { ...base, WALLET_ARM: item.arm };
    const seen = { storage: null, diagStorage: null, prepareRate: null, driveRate: null, tailSpinMs: null, calls: [], order: [] };
    let diagObject;
    const result = await measure(item.args, item.arm, env, {
      setup: async (first, stock, seconds, only, unused, redis) => {
        assert.equal(first, item.first);
        assert.equal(stock, item.rate * item.seconds);
        assert.equal(seconds, item.seconds);
        assert.equal(only, true);
        assert.equal(unused, false);
        assert.equal(redis, item.arm === 'redis');
        return { template: '77' };
      },
      credential: user => 'tok-' + user,
      clientDiagnostics: storage => {
        seen.diagStorage = storage;
        seen.order.push('diag_create');
        diagObject = {
          prepared: () => seen.order.push('diag_prepared'),
          close: () => seen.order.push('diag_close')
        };
        return diagObject;
      },
      prepareBuyers: (first, rate, seconds, sign, storage, fixedWalletRate) => {
        seen.storage = storage;
        seen.prepareRate = fixedWalletRate;
        seen.order.push('prepare');
        return prepareBuyers(first, rate, seconds, sign, storage, fixedWalletRate);
      },
      preloadedPool: async () => assert.fail('unexpected preloaded pool'),
      gc: () => seen.order.push('gc'),
      pause: noWait,
      request: async (token, path, method, key, body, headers, written, trial) => {
        seen.calls.push([token, path, method, key, written, trial]);
        headers?.({});
        if (method === 'POST') written?.(true);
        if (!item.poll) return receipt('501');
        if (seen.calls.length === 1) return { state: 'UNKNOWN', claimId: null, userCouponId: null };
        if (seen.calls.length === 2) return pending();
        return receipt('501');
      },
      drive: async (first, rate, seconds, template, send, now, pause, yieldOnce, wide, pacing, available, diagnostics, fixedWalletRate, tailSpinMs) => {
        validate(first, rate, seconds, wide, fixedWalletRate);
        seen.order.push('drive');
        assert.equal(template, '77');
        assert.equal(wide, true);
        assert.equal(pacing, 'tick');
        assert.equal(typeof available, 'function');
        assert.equal(diagnostics, diagObject);
        seen.driveRate = fixedWalletRate;
        seen.tailSpinMs = tailSpinMs;
        const reply = await send(first, '/api/coupon/claim/77/requests?receiptVersion=2', 'issue-' + first, () => 0);
        assert.equal(reply.state, 'DELIVERED');
        return { samples: [[first, 0, 1, reply.claimId]], writes: { pacing, observed: 1 }, stop: '', failures: {} };
      }
    });
    assert.equal(seen.storage, 'buffer');
    assert.equal(seen.diagStorage, 'buffer');
    assert.equal(seen.prepareRate, item.rate);
    assert.equal(seen.driveRate, item.rate);
    assert.equal(seen.tailSpinMs, 1.5);
    assert.deepEqual(seen.order, ['diag_create', 'prepare', 'gc', 'diag_prepared', 'drive', 'diag_close']);
    assert.equal(result.writes.pool, undefined);
    assert.equal(result.writes.prepared_buyers, item.rate * item.seconds);
    assert.equal(typeof result.writes.preparation_ms, 'number');
    assert.ok(result.writes.preparation_ms >= 0);
    assert.equal(seen.calls[0][0], 'tok-' + item.first);
    assert.equal(seen.calls[0][1], '/api/coupon/claim/77/requests?receiptVersion=2&awaitDelivery=true');
    assert.equal(seen.calls[0][2], 'POST');
    assert.equal(typeof seen.calls[0][4], 'function');
    for (const call of seen.calls) {
      assert.deepEqual(call[5], { index: null, clearDeadline: true });
    }
    if (item.poll) {
      assert.equal(seen.calls[1][2], 'GET');
      assert.equal(seen.calls[1][4], undefined);
      assert.equal(seen.calls[2][2], 'GET');
      assert.equal(seen.calls[2][4], undefined);
    }
    assert.equal(result.polls, item.poll ? 2 : 0);
    assert.equal(result.pending, item.poll ? 1 : 0);
    assert.equal(result.http_calls, item.poll ? 3 : 1);
  }
  const lowEnv = { WALLET_ARM: 'redis', WALLET_REDIS_PAIR: 'true' };
  const lowSeen = {};
  const lowResult = await measure(['800000000', '10', '15'], 'redis', lowEnv, {
    setup: async () => ({ template: '78' }),
    credential: user => 'tok-' + user,
    clientDiagnostics: () => assert.fail('unexpected diagnostics'),
    gc: () => assert.fail('unexpected forced gc'),
    prepareBuyers: (first, rate, seconds, sign, storage, fixedWalletRate) => {
      lowSeen.storage = storage;
      lowSeen.prepareRate = fixedWalletRate;
      return prepareBuyers(first, rate, seconds, sign, storage, fixedWalletRate);
    },
    request: async (_, __, ___, ____, _____, headers, written, trial) => {
      lowSeen.trial = trial;
      headers?.({});
      written?.(true);
      return receipt('501');
    },
    drive: async (first, rate, seconds, template, send, now, pause, yieldOnce, wide, pacing, available, diagnostics, fixedWalletRate, tailSpinMs) => {
      validate(first, rate, seconds, wide, fixedWalletRate);
      lowSeen.driveRate = fixedWalletRate;
      lowSeen.diagnostics = diagnostics;
      lowSeen.tailSpinMs = tailSpinMs;
      const reply = await send(first, '/api/coupon/claim/78/requests?receiptVersion=2', 'issue-' + first, () => 0);
      return { samples: [[first, 0, 1, reply.claimId]], writes: { pacing, observed: 1 }, stop: '', failures: {} };
    }
  });
  assert.deepEqual(lowSeen, { storage: 'array', prepareRate: null, driveRate: null, diagnostics: null, tailSpinMs: undefined, trial: undefined });
  assert.equal(lowResult.writes.prepared_buyers, undefined);
  assert.equal(lowResult.writes.preparation_ms, undefined);
});

test('Redis scale session runs up to nine ordered cohorts with socket counts and stops after stop or failures', async () => {
  const plan = [
    [100, 15], [600, 30], [1000, 30], [2000, 30], [3000, 30],
    [4000, 30], [6000, 30], [8000, 30], [10000, 15]
  ];
  const lines = plan.map(([rate, seconds], index) => `${800000000 + index * 300000} ${rate} ${seconds}`);
  for (const arm of ['redis', 'direct']) {
    const env = { GITHUB_EVENT_NAME: 'workflow_dispatch', WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_ARM: arm };
    const samples = [];
    let sockets = 10;
    const run = async (args, passedArm, passedEnv) => {
      assert.equal(passedArm, arm);
      assert.equal(passedEnv, env);
      return { args, arm: passedArm, writes: {}, stop: '', failures: {} };
    };
    await runRedisScaleSession(lines, result => samples.push(result), env, run, () => sockets++);
    assert.deepEqual(samples.map(x => x.args.join(' ')), lines);
    assert.deepEqual(samples.map(x => x.writes.cohort), [0, 1, 2, 3, 4, 5, 6, 7, 8]);
    assert.deepEqual(samples.map(x => [x.writes.idle_before, x.writes.idle_after]),
      plan.map((_, index) => [10 + index * 2, 11 + index * 2]));
  }
  const env = { GITHUB_EVENT_NAME: 'workflow_dispatch', WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_ARM: 'redis' };
  const okRun = async () => ({ writes: {}, stop: '', failures: {} });
  for (const badEnv of [
    { WALLET_ARM: 'redis', WALLET_REDIS_PAIR: 'true' },
    { WALLET_CEILING: 'true', WALLET_ARM: 'direct', CHECKOUT_SECOND_STACK: 'false' },
    { ...env, GITHUB_EVENT_NAME: 'pull_request' },
    { ...env, WALLET_REDIS_SCALE: 'false' },
    { ...env, WALLET_ARM: 'async' },
    { ...env, WALLET_AUTH: 'plain' },
    { ...env, WALLET_STEADY: 'true' }
  ]) {
    await assert.rejects(runRedisScaleSession([lines[0]], noWait, badEnv, okRun), /invalid_redis_scale_session/);
  }
  await assert.rejects(runRedisScaleSession([lines[1]], noWait, env, okRun), /unexpected_cohort_order/);
  await assert.rejects(runRedisScaleSession([lines[0], lines[2]], noWait, env, okRun), /unexpected_cohort_order/);
  await assert.rejects(runRedisScaleSession([lines[0], lines[0]], noWait, env, okRun), /unexpected_cohort_order/);
  await assert.rejects(runRedisScaleSession(['800000000 600 30'], noWait, env, okRun), /invalid_redis_wallet_cohort/);
  await assert.rejects(runRedisScaleSession(['800000001 100 15'], noWait, env, okRun), /invalid_redis_wallet_cohort/);
  await assert.rejects(runRedisScaleSession(['800000000 100 15 extra'], noWait, env, okRun), /invalid_redis_wallet_cohort/);
  await assert.rejects(runRedisScaleSession([...lines, '802700000 10000 15'], noWait, env, okRun), /invalid_redis_wallet_cohort/);
  let calls = 0;
  await assert.rejects(runRedisScaleSession(lines.slice(0, 2), noWait, env, async () => {
    calls++;
    return { writes: {}, stop: 'scheduler', failures: {} };
  }), /wallet_session_stopped/);
  assert.equal(calls, 1);
  calls = 0;
  await assert.rejects(runRedisScaleSession(lines.slice(0, 2), noWait, env, async () => {
    calls++;
    return { writes: {}, stop: '', failures: { timeout: 1 } };
  }), /wallet_session_stopped/);
  assert.equal(calls, 1);
  const tail = [];
  await runRedisScaleSession([lines[0]], result => tail.push(result), env, async () => ({ writes: {}, stop: 'inflight', failures: {} }), () => 0);
  assert.equal(tail.length, 1);
  assert.equal(tail[0].writes.cohort, 0);
});

test('the direct receipt comparison changes only the await flag and keeps the same authenticated dispatch boundary', async () => {
  const base = { GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true', CHECKOUT_SCALE: 'true', JWT_SECRET: 'test',
    WALLET_CEILING: 'true', WALLET_ARM: 'direct', CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' };
  for (const choice of ['plain', 'waiting']) {
    const env = { ...base, WALLET_AUTH: choice };
    scope(env, 24181);
    assert.equal(postPath('42', env), '/api/coupon/claim/42/requests?receiptVersion=2' +
      (choice === 'plain' ? '' : '&awaitDelivery=true'));
    assert.deepEqual(cohort(['803000000', '4000', '60'], env), [803000000, 4000, 60]);
    const run = async () => ({ writes: {}, stop: '', failures: {} });
    await runSession(['800000000 10 30'], noWait, env, run);
    for (const changes of [{ WALLET_AUTH: 'other' }, { WALLET_ARM: 'async' }, { WALLET_CEILING: 'false' }]) {
      assert.throws(() => scope({ ...env, ...changes }, 24181), /invalid_wallet_scope/);
    }
  }
  assert.equal(postPath('42', {}), '/api/coupon/claim/42/requests?receiptVersion=2&awaitDelivery=true');
  assert.throws(() => cohort(['803000000', '4000', '60'], base), /invalid_wallet_ceiling/);
});

test('only the plain single-stack trial inserts a 60-second 2000 cohort before 3000', () => {
  const env = { WALLET_CEILING: 'true', WALLET_ARM: 'direct', CHECKOUT_SECOND_STACK: 'false',
    WALLET_AUTH: 'plain', WALLET_STEADY: 'true' };
  const at = (index, rate, seconds) => [String(800000000 + index * 300000), String(rate), String(seconds)];
  for (const args of [at(7, 2000, 60), at(8, 3000, 30), at(9, 3000, 60), at(11, 4000, 60)]) {
    assert.deepEqual(cohort(args, env), args.map(Number));
  }
  for (const patch of [{ WALLET_AUTH: 'waiting' }, { WALLET_AUTH: undefined }, { WALLET_ARM: 'async' },
    { CHECKOUT_SECOND_STACK: 'true' }, { WALLET_STEADY: undefined }]) {
    assert.throws(() => cohort(at(7, 2000, 60), { ...env, ...patch }), /invalid_wallet_ceiling/);
  }
  assert.throws(() => cohort(at(7, 3000, 30), env), /invalid_wallet_ceiling/);
});

test('only the matching hosted stack and a bounded wallet cohort are accepted', () => {
  const env = { GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true', CHECKOUT_SCALE: 'true', JWT_SECRET: 'test',
    CHECKOUT_SECOND_STACK: 'false', CHECKOUT_GATEWAY_PORT: '23180', WALLET_ARM: 'async' };
  scope(env, 23181);
  scope({ ...env, CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180', WALLET_ARM: 'direct' }, 24181);
  for (const key of Object.keys(env)) assert.throws(() => scope({ ...env, [key]: '' }, 23181), /invalid_wallet_scope/);
  assert.throws(() => scope(env, 24181), /invalid_wallet_scope/);
  assert.throws(() => scope({ ...env, CHECKOUT_ROUTE: 'direct' }, 23181), /invalid_wallet_scope/);
  for (const rate of [10, 200, 600, 1000, 1600]) {
    assert.deepEqual(cohort(['800000000', String(rate), '30']), [800000000, rate, 30]);
  }
  assert.deepEqual(cohort(['800300000', '1600', '60']), [800300000, 1600, 60]);
  for (const args of ['800000000 2000 30', '809000000 10 30', '800000001 10 30', '800000000 1000 60',
    '800000000 1600 30 extra', '800000000 1e3 30', '800000000 10 31']) assert.throws(() => cohort(args.split(' ')));
});

test('the extended direct-only schedule is bounded and binds the rate to its cohort', () => {
  const env = { WALLET_CEILING: 'true', WALLET_ARM: 'direct', CHECKOUT_SECOND_STACK: 'false' };
  const high = ['803000000', '4000', '60'];
  assert.deepEqual(cohort(high, env), [803000000, 4000, 60]);
  assert.deepEqual(cohort(['802400000', '3000', '60'], env), [802400000, 3000, 60]);
  for (const patch of [{ WALLET_ARM: 'async' }, { CHECKOUT_SECOND_STACK: 'true' }, { WALLET_CEILING: 'false' }]) {
    assert.throws(() => cohort(high, { ...env, ...patch }));
  }
  for (const args of ['800000000 4000 60', '803300000 4000 60', '803000000 4500 60', '802400000 3000 30']) {
    assert.throws(() => cohort(args.split(' '), env));
  }
});

test('a shared client retains independent identities and reports live pool samples per cohort', async () => {
  const env = { WALLET_CEILING: 'true', WALLET_ARM: 'direct', CHECKOUT_SECOND_STACK: 'false' };
  const lines = ['800000000 10 30', '800300000 200 30'];
  const samples = [];
  const run = async (args, arm) => ({ args, arm, writes: {}, stop: '', failures: {} });
  await runSession(lines, result => samples.push(result), env, run);
  assert.deepEqual(samples.map(x => x.args.join(' ')), lines);
  assert.deepEqual(samples.map(x => x.writes.cohort), [0, 1]);
  assert.ok(samples.every(x => x.arm === 'direct' && x.writes.idle_before >= 0 && x.writes.idle_after >= 0));
  for (const patch of [{ WALLET_CEILING: 'false' }, { WALLET_ARM: 'async' }, { CHECKOUT_SECOND_STACK: 'true' }]) {
    await assert.rejects(runSession(lines, noWait, { ...env, ...patch }, run), /invalid_wallet_session/);
  }
  await assert.rejects(runSession([lines[1]], noWait, env, run), /unexpected_cohort_order/);
  await assert.rejects(runSession([lines[0], '800300000 4000 60'], noWait, env, run), /invalid_wallet_ceiling/);
  await assert.rejects(runSession(lines, noWait, env, async () => ({ writes: {}, stop: 'scheduler' })), /wallet_session_stopped/);
});

test('both arms stop the buyer clock at a delivered receipt and count one POST', async () => {
  for (const arm of ['direct', 'async']) {
    const stats = traffic(1);
    const flush = () => 0;
    const call = async (...args) => {
      assert.deepEqual(args, ['buyer', '/api/coupon/claim/42/requests?receiptVersion=2&awaitDelivery=true',
        'POST', 'issue-1', null, stats.headers, flush]);
      args[5]({});
      return receipt();
    };
    assert.deepEqual(await delivered('42', 'issue-1', 'buyer', flush, arm, stats, call), receipt());
    assert.deepEqual(stats.counts, { http_bins: [1], post_bins: [1], poll_bins: [0], polls: 0, pending: 0, http_calls: 1, quota_headers: 0 });
  }
});

test('HTTP bins measure dispatch even when the response crosses a second', async () => {
  let now = 0;
  const meter = traffic(2, () => now);
  await delivered('42', 'K1', 'buyer', undefined, 'direct', meter, async () => {
    now += 1200;
    return receipt();
  });
  assert.deepEqual(meter.counts.post_bins, [1, 0]);
});

test('pending observations keep the original identity and count GET attempts in the tail', async () => {
  const calls = [];
  let time = 30;
  const stats = traffic(1, () => time);
  const reads = [];
  stats.readBack = key => reads.push(key);
  const send = async (...args) => {
    calls.push(args.slice(0, 4));
    args[5](calls.length === 2 ? {} : { 'x-ratelimit-remaining': '0' });
    if (calls.length === 1) time += 980;
    return calls.length === 3 ? receipt() : pending();
  };
  const result = await delivered('42', 'issue-1', 'buyer', undefined, 'async', stats, send, async n => { time += n; });
  assert.deepEqual(reads, ['issue-1']);
  assert.deepEqual(result, receipt());
  assert.deepEqual(calls, [
    ['buyer', '/api/coupon/claim/42/requests?receiptVersion=2&awaitDelivery=true', 'POST', 'issue-1'],
    ['buyer', '/api/coupon/claim/42/receipt?receiptVersion=2', 'GET', 'issue-1'],
    ['buyer', '/api/coupon/claim/42/receipt?receiptVersion=2', 'GET', 'issue-1']
  ]);
  assert.deepEqual(stats.counts, { http_bins: [1, 2], post_bins: [1, 0], poll_bins: [0, 2], polls: 2, pending: 1, http_calls: 3, quota_headers: 2 });
});

test('allocation measurement never polls or counts a premature success', async () => {
  const stats = traffic(1, () => 0);
  stats.clock();
  const path = '/api/coupon/claim/42/requests?receiptVersion=2';
  const result = await submitOnly('buyer', path, 'k', null, stats, async (_, route, method) => {
    assert.equal(route, path);
    assert.equal(method, 'POST');
    return pending();
  });
  assert.equal(result.state, 'PENDING');
  for (const reply of [receipt(), null, receipt('501', 'UNKNOWN'), { ...pending(), userCouponId: '2' }]) {
    await assert.rejects(submitOnly('buyer', path, 'k', null, stats, async () => reply));
  }
  assert.equal(stats.counts.initial_in_window, 1);
  assert.equal(stats.counts.pending, 1);
  assert.equal(stats.counts.polls, 0);
});

test('only first known responses inside the window count as acknowledged requests', async () => {
  let time = 0;
  const stats = traffic(1, () => time);
  const env = { WALLET_KAFKA_PAIR: 'true', WALLET_REDIS_PAIR: 'true' };
  for (const initial of [pending(), receipt(), null]) {
    const send = async (_, path, method) => method === 'POST' ? initial : receipt();
    await delivered('42', 'k', 't', null, 'redis', stats, send, noWait, env);
  }
  time = 1000;
  await delivered('42', 'k', 't', null, 'redis', stats, async () => receipt(), noWait, env);
  assert.equal(stats.counts.initial_in_window, 2);
  assert.equal(stats.counts.polls, 2);
});

test('unconfirmed or inconsistent receipts never become successful completions', async () => {
  for (const invalid of [undefined, {}, receipt('502'), receipt('501', 'UNKNOWN'), { ...receipt(), userCouponId: '9' }]) {
    const stats = traffic(2);
    await assert.rejects(delivered('42', 'k', 't', null, 'async', stats,
      async (_, path, method) => method === 'POST' ? pending() : invalid, noWait), /invalid_receipt/);
    assert.equal(stats.counts.http_calls, 2);
  }
  const stats = traffic(2);
  await assert.rejects(delivered('42', 'k', 't', null, 'direct', stats, async () => pending()), /invalid_receipt/);
  assert.equal(stats.counts.polls, 0);
  assert.equal(stats.counts.pending, 1);
  const slow = traffic(2);
  await assert.rejects(delivered('42', 'k', 't', null, 'async', slow, async () => pending(), noWait), /timeout/);
  assert.equal(slow.counts.polls, 6);
  let time = 0;
  const stalled = traffic(2, () => time);
  await assert.rejects(delivered('42', 'k', 't', null, 'async', stalled,
    async () => pending(), async () => { time += 5000; }), /timeout/);
  assert.equal(stalled.counts.polls, 0);
});

test('failed calls preserve the original transport error and stop further arrivals', async () => {
  let time = 1000;
  const stats = traffic(30, () => time);
  const send = (user, path, key, written) => delivered('42', key, 't', written, 'async', stats,
    async (_, url, method) => {
      if (method === 'POST') {
        written(true);
        return pending();
      }
      throw Object.assign(new Error('network'), { phase: 'flushed', reused: true });
    }, noWait);
  const result = await drive(800000000, 10, 30, '42', send, stats.clock,
    async n => { time += n; await new Promise(resolve => setImmediate(resolve)); }, undefined, true, 'tick');
  assert.equal(result.stop, 'request_failed');
  assert.deepEqual(result.failures, { network: 1 });
  assert.deepEqual(result.transport, { 'network.flushed.reused': 1 });
  assert.equal(result.samples.length, 1);
  assert.equal(result.samples[0][3], null);
  assert.equal(result.client_limit, 1536);
  assert.equal(stats.counts.http_calls, 2);
  assert.equal(stats.counts.polls, 1);
});

async function exerciseProbe(fault) {
  const loggedOut = new Set();
  const create = async (buyer, stock, seconds, only) => {
    assert.equal(stock, buyer === 808000000 ? 2 : 16);
    assert.equal(seconds, 30);
    assert.equal(only, true);
    return { template: buyer === 808000000 ? '42' : '43' };
  };
  let sameKey = 0;
  const send = async (user, path, method, key) => {
    if (path === '/api/auth/logout') {
      loggedOut.add(user);
      return;
    }
    if (user >= 809000000) {
      if (loggedOut.has(user) && fault !== 'revoked') throw new Error('http_401_401');
      return receipt(String(user));
    }
    if (method === 'GET' && user !== 808000000) return fault === 'leak' ? receipt() : undefined;
    if (key.endsWith('-again')) {
      if (fault === 'limit') return receipt('502');
      if (fault === 'unknown') throw new Error('http_500_500');
      throw new Error('http_200_1005');
    }
    assert.equal(key, 'issue-808000000');
    if (method === 'POST') sameKey++;
    if (fault === 'duplicate' && sameKey === 2) return receipt('502');
    if (fault === 'replay' && sameKey === 3) return pending();
    if (fault === 'lookup' && method === 'GET') return receipt('503');
    return receipt();
  };
  return probe('async', create, v => v, send, noWait);
}

test('the preflight checks replay, limits, isolation and revoked tokens before returning evidence', async () => {
  const result = await exerciseProbe();
  assert.deepEqual(result, { template: '42', buyer: 808000000, claimId: '501', same_key: true, limit: true,
    replay: true, isolated: true, revocation: { template: '43', claims: Array.from({ length: 16 },
      (_, n) => n % 4 === 0 || n % 4 === 3 ? String(809000000 + n) : null) } });
  for (const [fault, code] of [['duplicate', 'duplicate_claim'], ['limit', 'unexpected_second_grant'],
    ['unknown', 'http_500_500'], ['replay', 'wrong_replay'], ['lookup', 'wrong_replay'],
    ['leak', 'foreign_receipt'], ['revoked', 'revoked_claim_accepted']]) {
    await assert.rejects(exerciseProbe(fault), new RegExp(code));
  }
});

test('fixed wallet probes accept a cold window, a same-rate readiness check and a single target', async () => {
  const env = { WALLET_ARM: 'direct', WALLET_STEADY: 'true', WALLET_CEILING: 'true',
    WALLET_BURST_RATE: '10000', CHECKOUT_SECOND_STACK: 'false', WALLET_AUTH: 'plain' };
  const run = async () => ({ writes: {}, stop: '', failures: {} });
  const warmup = ['800000000 600 15', '800300000 600 15'];
  const probe = '800600000 10000 15';
  const received = [];
  await runSession([...warmup, probe], async r => received.push(r.writes.cohort), env, run);
  assert.deepEqual(received, [0, 1, 2]);
  for (const target of [2000, 3000, 4000, 5000, 6000, 8000]) {
    await runSession([...warmup, '800600000 ' + target + ' 30'], noWait, { ...env, WALLET_BURST_RATE: String(target) }, run);
  }
  for (const list of [[probe], [...warmup, '800600000 4000 30'], [...warmup, '800600000 10000 30'],
    [...warmup, probe, '800900000 1000 30']]) {
    await assert.rejects(runSession(list, noWait, env, run));
  }
  for (const change of [{ CHECKOUT_SECOND_STACK: 'true' }, { WALLET_BURST_RATE: '10001' },
    { WALLET_AUTH: 'waiting' }, { WALLET_STEADY: undefined }]) {
    await assert.rejects(runSession([...warmup, probe], noWait, { ...env, ...change }, run));
  }
  await assert.rejects(runSession([...warmup, probe], noWait, env,
    async () => ({ writes: {}, stop: 'inflight' })), /wallet_session_stopped/);
});

test('buffered direct POST measures real delivery and requires the original receipt format', async () => {
  const { directPost } = require('./cloud-direct-wallet.cjs');
  const stat = traffic(15);
  stat.clock();
  const path = postPath('42', { WALLET_AUTH: 'plain' });
  const token = 'test';
  const reply = await directPost(token, path, 'K1', noWait, stat, async (...args) => {
    assert.deepEqual(args, [token, path, 'POST', 'K1', null, stat.headers, noWait, { index: null, clearDeadline: true }]);
    return receipt();
  });
  assert.deepEqual(reply, receipt());
  await assert.rejects(directPost(token, path, 'K2', noWait, stat, async () => pending()), /invalid_receipt/);
  assert.equal(stat.counts.pending, 1);
  assert.equal(stat.counts.http_calls, 2);
  assert.equal(stat.counts.polls, 0);
});

test('preopened direct sockets report timing and reuse without attaching a buyer header', async () => {
  const { directPost } = require('./cloud-direct-wallet.cjs');
  const clock = traffic(15);
  clock.clock();
  const calls = [];
  const socket = {};
  const options = { index: null, clearDeadline: true, record: (s, reused) => calls.push([s, reused]) };
  const mock = async (...args) => {
    assert.equal(args[7], options);
    args[6](false, socket);
    return receipt();
  };
  await directPost('test', '/api/coupon/claim/42/requests?receiptVersion=2', 'K1',
    reused => calls.push(reused), clock, mock, options);
  assert.deepEqual(calls, [[socket, false], false]);
  const { preloadedPool } = require('./cloud-claims.cjs');
  await assert.rejects(preloadedPool(1536), /unexpected_pool_host/);
});

test('direct HTTP deadlines release their timers on close and time out even without a socket', async t => {
  const { request } = require('./cloud-checkout.cjs');
  const { EventEmitter } = require('node:events');
  const http = require('node:http');
  const timers = new Set();
  t.mock.method(global, 'setTimeout', (fn, ms) => {
    assert.equal(ms, 3000);
    timers.add(fn);
    return fn;
  });
  t.mock.method(global, 'clearTimeout', fn => timers.delete(fn));
  let req;
  let receive;
  t.mock.method(http, 'request', (options, done) => {
    assert.equal(options.signal, undefined);
    receive = done;
    req = new EventEmitter();
    req.end = () => {};
    req.destroy = e => { req.emit('error', e); req.emit('close'); };
    return req;
  });
  const start = () => request('test', '/api/coupon/claim/42/requests?receiptVersion=2', 'POST', 'K1',
    null, null, null, { index: null, clearDeadline: true });
  const pending = start();
  assert.equal(timers.size, 1);
  const response = Object.assign(new EventEmitter(), { statusCode: 200, setEncoding: () => {} });
  receive(response);
  response.emit('data', '{"code":0,"data":"ok"}');
  response.emit('end');
  req.emit('close');
  assert.equal(await pending, 'ok');
  assert.equal(timers.size, 0);
  const timeout = start();
  [...timers][0]();
  await assert.rejects(timeout, { message: 'timeout', phase: 'no_socket' });
  assert.equal(timers.size, 0);
});

test('Kafka intake preconnect only preopens 1536 sockets for 4000 tiers on either stack and preserves control behavior', async () => {
  const base = {
    GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    GITHUB_EVENT_NAME: 'workflow_dispatch', CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true',
    CHECKOUT_SCALE: 'true', JWT_SECRET: 'test',
    WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_KAFKA_PAIR: 'true',
    WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000', WALLET_INTAKE_ONLY: 'true',
    WALLET_ARM: 'redis',
  };
  const steps = ['800000000 10 30', '800300000 100 15', '800600000 4000 30', '800900000 4000 60'];
  for (const [second, gateway, listener, preconnect] of [
    ['false', '23180', 23181, undefined],
    ['false', '23180', 23181, '1536'],
    ['true', '24180', 24181, '1536'],
  ]) {
    const env = { ...base, CHECKOUT_SECOND_STACK: second, CHECKOUT_GATEWAY_PORT: gateway,
      ...(preconnect ? { WALLET_PRECONNECT: preconnect } : {}) };
    scope(env, listener);
    const published = [];
    const pools = [];
    let sharedIdle = 12;
    const run = (args, arm, activeEnv) => {
      const order = [];
      const agent = { id: pools.length };
      const socket = { id: pools.length };
      let disposed = false;
      let used = 0;
      let reused = 0;
      let cold = 0;
      return measure(args, arm, activeEnv, {
        port: listener,
        setup: async () => ({ template: '88' }),
        credential: user => 'tok-' + user,
        prepareBuyers: (first, rate, seconds, sign, storage, fixedWalletRate) => {
          order.push('prepare');
          assert.equal(storage, 'buffer');
          assert.equal(fixedWalletRate, rate);
          return user => sign(user);
        },
        close: () => order.push('close'),
        preloadedPool: async (count, passedEnv, passedPort) => {
          order.push('pool');
          assert.equal(count, 1536);
          assert.equal(passedEnv, activeEnv);
          assert.equal(passedPort, listener);
          const pool = {
            disposed: () => disposed,
            dispose: () => { disposed = true; order.push('pool_dispose'); },
            free: () => 512,
            snapshot: () => ({ requested: 1536, used, unused: 1536 - used, expired: 0, cold, reused, setup_ms: 42, free: 512 }),
            trial: () => ({ agent, index: null, record(seenSocket, wasReused) {
              if (wasReused) reused++;
              else if (seenSocket === socket) used++;
              else cold++;
            } }),
          };
          pools.push({ args, order, pool });
          return pool;
        },
        clientDiagnostics: (storage, mode, reuse) => {
          assert.equal(storage, 'buffer');
          assert.equal(mode, 'auto');
          assert.equal(reuse, true);
          return {
            prepared: () => order.push('diag_prepared'),
            close: () => order.push('diag_close'),
          };
        },
        gc: () => assert.fail('unexpected forced gc'),
        request: async (token, path, method, key, body, headers, written, trial) => {
          assert.equal(method, 'POST');
          assert.equal(path, '/api/coupon/claim/88/requests?receiptVersion=2');
          assert.equal(trial.index, null);
          assert.equal(trial.clearDeadline, true);
          if (preconnect && Number(args[1]) === 4000) assert.equal(trial.agent, agent);
          else assert.equal(trial.agent, undefined);
          headers?.({});
          written?.(false, socket);
          return receipt(key.slice('issue-'.length), 'PENDING');
        },
        drive: async (first, rate, seconds, template, send, now, pause, yieldOnce, wide, pacing, available) => {
          order.push('drive');
          now();
          assert.equal(pacing, 'tick');
          if (preconnect && rate === 4000) assert.equal(available(), 512);
          const reply = await send(first, '/api/coupon/claim/88/requests?receiptVersion=2', 'issue-' + first, () => 0);
          return { samples: [[first, 0, 1, reply.claimId]], writes: { pacing, observed: 1 }, stop: '', failures: {} };
        },
      });
    };
    await runRedisScaleSession(steps, row => published.push(row), env, run, () => ++sharedIdle);
    assert.equal(published.length, 4);
    assert.equal(pools.length, preconnect ? 2 : 0);
    for (const [index, row] of published.entries()) {
      assert.equal(row.port, listener);
      assert.equal(row.receipt_clock, 'pending_only');
      assert.equal(row.polls, 0);
      assert.equal(row.pending, 1);
      assert.equal(row.initial_in_window, 1);
      assert.equal(row.writes.cohort, index);
      if (preconnect && index >= 2) {
        assert.deepEqual(row.writes.pool, {
          requested: 1536, used: 1, unused: 1535, expired: 0, cold: 0, reused: 0, setup_ms: 42, free: 512,
        });
        assert.equal(row.writes.idle_before, 0);
        assert.equal(row.writes.idle_after, 512);
      } else {
        assert.equal(row.writes.pool, undefined);
        assert.ok(row.writes.idle_before > 0);
        assert.equal(row.writes.idle_after, row.writes.idle_before + 1);
      }
    }
    for (const entry of pools) {
      assert.ok(entry.pool.disposed());
      assert.deepEqual(entry.order, ['prepare', 'close', 'pool', 'diag_prepared', 'drive', 'pool_dispose', 'diag_close']);
    }
  }
});

test('preconnected intake preserves buyer keys across reversed completions and counts prepared, reused and cold writes', async () => {
  const env = {
    GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    GITHUB_EVENT_NAME: 'workflow_dispatch', CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true',
    CHECKOUT_SCALE: 'true', JWT_SECRET: 'test', CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180',
    WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_KAFKA_PAIR: 'true',
    WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000', WALLET_INTAKE_ONLY: 'true',
    WALLET_ARM: 'redis', WALLET_PRECONNECT: '1536',
  };
  const preparedSocket = {};
  const coldSocket = {};
  let used = 0;
  let reused = 0;
  let cold = 0;
  let disposed = false;
  let simClock = 0;
  let pauses = 0;
  const keys = [];
  let resolveFirst;
  const result = await measure(['800600000', '4000', '30'], 'redis', env, {
    port: 24181,
    setup: async () => ({ template: '91' }),
    credential: user => 'tok-' + user,
    prepareBuyers: () => user => 'tok-' + user,
    close: () => {},
    preloadedPool: async () => ({
      dispose: () => { disposed = true; },
      free: () => 2,
      snapshot: () => ({ requested: 1536, used, unused: 1536 - used, expired: 0, cold, reused, setup_ms: 10, free: 2 }),
      trial: () => ({ agent: {}, index: null, record(socket, wasReused) {
        if (wasReused) reused++;
        else if (socket === preparedSocket) used++;
        else cold++;
      } }),
    }),
    clientDiagnostics: () => ({
      prepared() {},
      start() { return { at: 0, cpu: { user: 0, system: 0 }, schedule: [] }; },
      async finish() { return { ok: true }; },
      close() {},
    }),
    request: (token, path, method, key, body, headers, written, trial) => {
      assert.equal(method, 'POST');
      assert.equal(trial.index, null);
      assert.equal(trial.clearDeadline, true);
      keys.push([token, key]);
      headers?.({});
      const index = keys.length - 1;
      if (index === 0) {
        written(false, preparedSocket);
        return new Promise(resolve => { resolveFirst = resolve; });
      }
      if (index === 1) written(true, preparedSocket);
      else written(false, coldSocket);
      const user = Number(key.slice('issue-'.length));
      if (index === 2) {
        simClock += 120;
        resolveFirst(receipt('800600000', 'PENDING'));
      }
      return Promise.resolve(receipt(String(user), 'PENDING'));
    },
    drive: (first, rate, seconds, template, send, now, pause, yieldOnce, wide, pacing, available, diagnostics, fixedWalletRate, tailSpinMs, explore, firstPace) => {
      now();
      return drive(first, rate, seconds, template, send, () => simClock, async () => {
        await new Promise(resolve => setImmediate(resolve));
        simClock += ++pauses <= 2 ? 0.25 : 150;
      }, undefined,
        wide, pacing, available, diagnostics, fixedWalletRate, tailSpinMs, explore, firstPace);
    },
  });
  assert.ok(disposed);
  assert.equal(result.stop, 'scheduler');
  assert.equal(result.samples.length, 3);
  assert.deepEqual(keys, [
    ['tok-800600000', 'issue-800600000'],
    ['tok-800600001', 'issue-800600001'],
    ['tok-800600002', 'issue-800600002'],
  ]);
  assert.equal(result.samples[0][0], 800600000);
  assert.equal(result.samples[0][3], '800600000');
  assert.equal(result.samples[1][0], 800600001);
  assert.equal(result.samples[1][3], '800600001');
  assert.equal(result.samples[2][0], 800600002);
  assert.equal(result.samples[2][3], '800600002');
  assert.ok(result.samples[0][2] > result.samples[1][2]);
  assert.deepEqual(result.writes.pool, {
    requested: 1536, used: 1, unused: 1535, expired: 0, cold: 1, reused: 1, setup_ms: 10, free: 2,
  });
  assert.equal(result.initial_in_window, 3);
  assert.equal(result.http_calls, 3);
  assert.equal(result.polls, 0);
});

test('Kafka intake preconnect rejects invalid scopes and disposes resources on failure', async () => {
  const { recovery } = require('./cloud-direct-wallet.cjs');
  const valid = {
    GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    GITHUB_EVENT_NAME: 'workflow_dispatch', CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true',
    CHECKOUT_SCALE: 'true', JWT_SECRET: 'test', CHECKOUT_SECOND_STACK: 'false', CHECKOUT_GATEWAY_PORT: '23180',
    WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_KAFKA_PAIR: 'true',
    WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000', WALLET_INTAKE_ONLY: 'true',
    WALLET_ARM: 'redis', WALLET_PRECONNECT: '1536',
  };
  scope(valid, 23181);
  scope({ ...valid, CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' }, 24181);
  for (const patch of [
    { WALLET_PRECONNECT: '256' }, { WALLET_PRECONNECT: '' },
    { WALLET_INTAKE_ONLY: undefined }, { WALLET_INTAKE_ONLY: 'false' },
    { WALLET_FIXED_TARGET: undefined }, { WALLET_FIXED_TARGET: '6000' },
    { WALLET_COMMIT_CLOCK: 'false' }, { WALLET_KAFKA_PAIR: undefined },
    { WALLET_REDIS_PAIR: 'false' }, { WALLET_REDIS_SCALE: 'false' },
    { WALLET_ARM: 'direct' }, { WALLET_SCHEDULE: 'strict' },
    { WALLET_CEILING: 'true' }, { WALLET_AUTH: 'plain' }, { WALLET_STEADY: 'true' },
    { GITHUB_EVENT_NAME: 'pull_request' },
  ]) {
    const invalid = { ...valid, ...patch };
    assert.throws(() => scope(invalid, 23181), /invalid_wallet_scope/);
    assert.throws(() => cohort(['800600000', '4000', '30'], invalid), /invalid_wallet_scope/);
    await assert.rejects(runRedisScaleSession(['800000000 10 30'], noWait, invalid, async () => ({ writes: {}, failures: {} })),
      /invalid_redis_scale_session/);
  }
  for (const [patch, listener] of [
    [{ RUNNER_OS: 'Windows' }, 23181], [{ RUNNER_ENVIRONMENT: 'self-hosted' }, 23181],
    [{ GITHUB_ACTIONS: 'false' }, 23181], [{ CHECKOUT_ROUTE: 'direct' }, 23181],
    [{}, 24181], [{ CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' }, 23181],
  ]) {
    assert.throws(() => scope({ ...valid, ...patch }, listener), /invalid_wallet_scope/);
  }
  await assert.rejects(recovery(['submit', '807000001', '42'], { ...valid, WALLET_RESTART: 'true' }), /invalid_recovery_stack/);

  let poolDisposed = false;
  let diagClosed = false;
  await assert.rejects(measure(['800600000', '4000', '30'], 'redis', valid, {
    port: 23181,
    setup: async () => ({ template: '92' }),
    prepareBuyers: () => () => 'tok',
    close: () => {},
    preloadedPool: async () => ({
      dispose: () => { poolDisposed = true; },
      free: () => 0,
      snapshot: () => ({}),
      trial: () => ({ agent: {}, index: null, record() {} }),
    }),
    clientDiagnostics: () => ({ prepared() {}, close() { diagClosed = true; } }),
    drive: async () => { throw new Error('drive_boom'); },
  }), /drive_boom/);
  assert.ok(poolDisposed);
  assert.ok(diagClosed);

  let openDiagClosed = false;
  await assert.rejects(measure(['800900000', '4000', '60'], 'redis', valid, {
    port: 23181,
    setup: async () => ({ template: '93' }),
    prepareBuyers: () => () => 'tok',
    close: () => {},
    preloadedPool: async () => { throw new Error('pool_boom'); },
    clientDiagnostics: () => ({ prepared() {}, close() { openDiagClosed = true; } }),
  }), /pool_boom/);
  assert.ok(openDiagClosed);
});

test('HTTP trace records reversed intake completions, preserves slot zero and stops cleanly on missing launches', async () => {
  const env = {
    GITHUB_EVENT_NAME: 'workflow_dispatch', WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true',
    WALLET_KAFKA_PAIR: 'true', WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000',
    WALLET_INTAKE_ONLY: 'true', WALLET_ARM: 'redis', WALLET_HTTP_TRACE: 'true',
  };
  let simClock = 500;
  let resolveFirst;
  const seen = [];
  const result = await measure(['800000000', '10', '30'], 'redis', env, {
    port: 23181,
    now: () => simClock,
    setup: async () => ({ template: '94' }),
    prepareBuyers: () => user => 'tok-' + user,
    clientDiagnostics: () => ({
      prepared() {},
      start() { return { at: 0, cpu: { user: 0, system: 0 }, schedule: [] }; },
      async finish() { return { ok: true }; },
      close() {},
    }),
    request: (token, path, method, key, body, headers, written, trial) => {
      assert.equal(method, 'POST');
      assert.equal(trial.clearDeadline, true);
      seen.push([key, trial.index]);
      headers?.({});
      const index = seen.length - 1;
      if (index === 0) {
        written(false, {});
        return new Promise(resolve => { resolveFirst = resolve; });
      }
      if (index === 1) {
        simClock += 0.5;
        written(true, {});
        simClock += 1;
        return Promise.resolve(receipt('800000001', 'PENDING'));
      }
      simClock += 2;
      resolveFirst(receipt('800000000', 'PENDING'));
      return Promise.reject(new Error('timeout'));
    },
    drive: (first, rate, seconds, template, send, now, pause, yieldOnce, wide, pacing, available, diagnostics, fixedWalletRate, tailSpinMs, explore, firstPace) =>
      drive(first, rate, seconds, template, send, now, async () => {
        await new Promise(resolve => setImmediate(resolve));
        if (simClock < 600) simClock = 600;
        else if (simClock < 700) simClock = 700;
        else simClock = 800;
      }, undefined, wide, pacing, available, diagnostics, fixedWalletRate, tailSpinMs, explore, firstPace),
  });
  assert.equal(result.stop, 'request_failed');
  assert.equal(result.samples.length, 3);
  assert.deepEqual(seen, [['issue-800000000', 0], ['issue-800000001', 1], ['issue-800000002', 2]]);
  assert.ok(result.samples[0][2] > result.samples[1][2]);
  assert.deepEqual(result.http_trace, [[0, 202000, false], [500, 101500, true], [null, null, null]]);
  assert.equal(Object.hasOwn(result.writes, 'http_trace'), false);
});

test('HTTP trace keeps POST timing across waiting GET polls, leaves GET untagged and omits trace when disabled', async () => {
  const base = {
    GITHUB_EVENT_NAME: 'workflow_dispatch', WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true',
    WALLET_KAFKA_PAIR: 'true', WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000',
    WALLET_ARM: 'redis',
  };
  let simClock = 1000;
  let releasePoll;
  const pollGate = new Promise(resolve => { releasePoll = resolve; });
  const calls = [];
  const traced = await measure(['800300000', '100', '15'], 'redis', { ...base, WALLET_HTTP_TRACE: 'true' }, {
    port: 24181,
    now: () => simClock,
    pause: async ms => {
      await pollGate;
      simClock += ms;
    },
    setup: async () => ({ template: '95' }),
    prepareBuyers: () => user => 'tok-' + user,
    clientDiagnostics: () => ({
      prepared() {},
      start() { return { at: 0, cpu: { user: 0, system: 0 }, schedule: [] }; },
      async finish() { return { ok: true }; },
      close() {},
    }),
    request: (token, path, method, key, body, headers, written, trial) => {
      calls.push([method, key, trial.index, trial.clearDeadline]);
      headers?.({});
      if (method === 'GET') {
        simClock += 10;
        return Promise.resolve(receipt('800300000', 'DELIVERED'));
      }
      if (key === 'issue-800300000') {
        written(false, {});
        return Promise.resolve(receipt('800300000', 'PENDING'));
      }
      simClock += 0.25;
      written(true, {});
      return Promise.reject(new Error('http_500_500'));
    },
    drive: (first, rate, seconds, template, send, now, pause, yieldOnce, wide, pacing, available, diagnostics, fixedWalletRate, tailSpinMs, explore, firstPace) =>
      drive(first, rate, seconds, template, send, now, async () => {
        await new Promise(resolve => setImmediate(resolve));
        if (simClock < 1010) {
          simClock = 1010;
        } else {
          releasePoll();
          simClock = 1020;
        }
      }, undefined, wide, pacing, available, diagnostics, fixedWalletRate, tailSpinMs, explore, firstPace),
  });
  assert.equal(traced.stop, 'request_failed');
  assert.equal(traced.samples.length, 2);
  assert.equal(traced.polls, 1);
  assert.deepEqual(traced.read_indices, [0]);
  assert.deepEqual(calls, [
    ['POST', 'issue-800300000', 300000, true],
    ['POST', 'issue-800300001', 300001, true],
    ['GET', 'issue-800300000', null, true],
  ]);
  assert.deepEqual(traced.http_trace, [[0, 0, false], [250, null, true]]);
  assert.equal(Object.hasOwn(traced.writes, 'http_trace'), false);

  const plain = await measure(['800300000', '100', '15'], 'redis', base, {
    port: 24181,
    setup: async () => ({ template: '96' }),
    prepareBuyers: () => user => 'tok-' + user,
    clientDiagnostics: () => ({ prepared() {}, close() {} }),
    request: async (token, path, method, key, body, headers, written, trial) => {
      assert.equal(trial.index, null);
      headers?.({});
      written?.(true, {});
      return receipt('800300000', 'DELIVERED');
    },
    drive: async (first, rate, seconds, template, send, now) => {
      now();
      const reply = await send(first, '/api/coupon/claim/96/requests?receiptVersion=2', 'issue-' + first, () => 0);
      return { samples: [[first, 0, 1, reply.claimId]], writes: { pacing: 'tick', observed: 1 }, stop: '', failures: {} };
    },
  });
  assert.equal(Object.hasOwn(plain, 'http_trace'), false);
});

test('HTTP trace and prime warmups enforce scope and select either four-step or five-step plans', async () => {
  const { recovery } = require('./cloud-direct-wallet.cjs');
  const base = {
    GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    GITHUB_EVENT_NAME: 'workflow_dispatch', CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true',
    CHECKOUT_SCALE: 'true', JWT_SECRET: 'test', CHECKOUT_SECOND_STACK: 'false', CHECKOUT_GATEWAY_PORT: '23180',
    WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_KAFKA_PAIR: 'true',
    WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000', WALLET_ARM: 'redis', WALLET_HTTP_TRACE: 'true',
  };
  const primed = { ...base, WALLET_PRIME: '1000' };
  for (const env of [base, { ...base, WALLET_INTAKE_ONLY: 'true' }, primed, { ...primed, WALLET_INTAKE_ONLY: 'true' }]) {
    scope(env, 23181);
    scope({ ...env, CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' }, 24181);
  }
  const planA = ['800000000 10 30', '800300000 100 15', '800600000 4000 30', '800900000 4000 60'];
  const planB = ['800000000 10 30', '800300000 100 15', '800600000 1000 30', '800900000 4000 30', '801200000 4000 60'];
  const seenA = [];
  const seenB = [];
  await runRedisScaleSession(planA, noWait, base, async args => { seenA.push(args.join(' ')); return { writes: {}, failures: {} }; }, () => 0);
  await runRedisScaleSession(planB, noWait, primed, async args => { seenB.push(args.join(' ')); return { writes: {}, failures: {} }; }, () => 0);
  assert.deepEqual(seenA, planA);
  assert.deepEqual(seenB, planB);
  assert.throws(() => cohort(['800600000', '1000', '30'], base), /invalid_redis_wallet_cohort/);
  assert.throws(() => cohort(['800600000', '4000', '30'], primed), /invalid_redis_wallet_cohort/);
  for (const patch of [
    { WALLET_HTTP_TRACE: 'false' }, { WALLET_COMMIT_CLOCK: undefined }, { WALLET_KAFKA_PAIR: undefined },
    { WALLET_ARM: 'direct' }, { WALLET_SCHEDULE: 'strict' }, { WALLET_PRECONNECT: '1536' },
    { GITHUB_EVENT_NAME: 'push' }, { WALLET_PRIME: '500' },
  ]) {
    const invalid = { ...base, ...patch };
    assert.throws(() => scope(invalid, 23181), /invalid_wallet_scope/);
    assert.throws(() => cohort(['800000000', '10', '30'], invalid), /invalid_wallet_scope/);
    await assert.rejects(runRedisScaleSession([planA[0]], noWait, invalid, async () => ({ writes: {}, failures: {} })),
      /invalid_redis_scale_session/);
  }
  for (const invalid of [
    { ...primed, WALLET_HTTP_TRACE: undefined },
    { ...primed, WALLET_FIXED_TARGET: undefined },
    { ...primed, WALLET_PRECONNECT: '1536' },
  ]) {
    assert.throws(() => scope(invalid, 23181), /invalid_wallet_scope/);
    assert.throws(() => cohort(['800600000', '1000', '30'], invalid), /invalid_wallet_scope/);
    await assert.rejects(runRedisScaleSession([planB[0]], noWait, invalid, async () => ({ writes: {}, failures: {} })),
      /invalid_redis_scale_session/);
  }
  assert.throws(() => scope({ ...base, WALLET_BURST_RATE: '4000' }, 23181), /invalid_wallet_rate/);
  assert.throws(() => scope({ ...base, RUNNER_OS: 'Windows' }, 23181), /invalid_wallet_scope/);
  assert.throws(() => scope(base, 24181), /invalid_wallet_scope/);
  await assert.rejects(recovery(['submit', '807000001', '42'], { ...base, WALLET_RESTART: 'true' }), /invalid_recovery_stack/);
  await assert.rejects(recovery(['submit', '807000001', '42'], { ...primed, WALLET_RESTART: 'true' }), /invalid_recovery_stack/);
});

test('WALLET_CATCHUP=bounded is restricted to primed intake runs and enables bounded catchup only at 4000', async () => {
  const { recovery } = require('./cloud-direct-wallet.cjs');
  const primedIntake = {
    GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    GITHUB_EVENT_NAME: 'workflow_dispatch', CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true',
    CHECKOUT_SCALE: 'true', JWT_SECRET: 'test', CHECKOUT_SECOND_STACK: 'false', CHECKOUT_GATEWAY_PORT: '23180',
    WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_KAFKA_PAIR: 'true',
    WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000', WALLET_INTAKE_ONLY: 'true',
    WALLET_ARM: 'redis', WALLET_HTTP_TRACE: 'true', WALLET_PRIME: '1000',
  };
  const catchupEnv = { ...primedIntake, WALLET_CATCHUP: 'bounded' };
  scope(catchupEnv, 23181);
  scope({ ...catchupEnv, CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' }, 24181);
  const plan = ['800000000 10 30', '800300000 100 15', '800600000 1000 30', '800900000 4000 30', '801200000 4000 60'];
  const policies = [];
  const run = (args, arm, activeEnv) => measure(args, arm, activeEnv, {
    setup: async () => ({ template: '97' }),
    prepareBuyers: () => () => 'tok',
    gc: () => assert.fail('unexpected forced gc'),
    clientDiagnostics: () => ({ prepared() {}, close() {} }),
    drive: async (...driveArgs) => {
      policies.push([driveArgs[1], driveArgs[16] ?? 'legacy']);
      return { samples: [], writes: {}, stop: '', failures: {} };
    },
  });
  await runRedisScaleSession(plan, noWait, catchupEnv, run, () => 0);
  assert.deepEqual(policies, [[10, 'legacy'], [100, 'legacy'], [1000, 'legacy'], [4000, 'bounded'], [4000, 'bounded']]);

  const legacyPolicies = [];
  await runRedisScaleSession(plan, noWait, primedIntake, (args, arm, activeEnv) => measure(args, arm, activeEnv, {
    setup: async () => ({ template: '98' }),
    prepareBuyers: () => () => 'tok',
    gc: () => assert.fail('unexpected forced gc'),
    clientDiagnostics: () => ({ prepared() {}, close() {} }),
    drive: async (...driveArgs) => {
      legacyPolicies.push([driveArgs[1], driveArgs.length]);
      return { samples: [], writes: {}, stop: '', failures: {} };
    },
  }), () => 0);
  assert.deepEqual(legacyPolicies, [[10, 16], [100, 16], [1000, 16], [4000, 16], [4000, 16]]);

  for (const patch of [
    { WALLET_CATCHUP: 'legacy' }, { WALLET_CATCHUP: '' }, { WALLET_CATCHUP: 'true' },
    { WALLET_PRIME: undefined }, { WALLET_INTAKE_ONLY: undefined }, { WALLET_INTAKE_ONLY: 'false' },
    { WALLET_FIXED_TARGET: undefined }, { WALLET_HTTP_TRACE: undefined }, { WALLET_COMMIT_CLOCK: undefined },
    { WALLET_KAFKA_PAIR: undefined }, { WALLET_ARM: 'direct' }, { WALLET_PRECONNECT: '1536' },
    { WALLET_SCHEDULE: 'strict' }, { GITHUB_EVENT_NAME: 'pull_request' },
  ]) {
    const invalid = { ...catchupEnv, ...patch };
    assert.throws(() => scope(invalid, 23181), /invalid_wallet_scope/);
    assert.throws(() => cohort(['800900000', '4000', '30'], invalid), /invalid_wallet_scope/);
    await assert.rejects(runRedisScaleSession([plan[0]], noWait, invalid, async () => ({ writes: {}, failures: {} })),
      /invalid_redis_scale_session/);
  }
  assert.throws(() => cohort(['801500000', '6000', '30'], catchupEnv), /invalid_redis_wallet_cohort/);
  await assert.rejects(recovery(['submit', '807000001', '42'], { ...catchupEnv, WALLET_RESTART: 'true' }), /invalid_recovery_stack/);
});

test('WALLET_LADDER bounded, ramp and paired-ramp enforce stack, suite and catchup scopes while preserving legacy paths', async () => {
  const { recovery } = require('./cloud-direct-wallet.cjs');
  const catchupBase = {
    GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    GITHUB_EVENT_NAME: 'workflow_dispatch', CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true',
    CHECKOUT_SCALE: 'true', JWT_SECRET: 'test', CHECKOUT_SECOND_STACK: 'false', CHECKOUT_GATEWAY_PORT: '23180',
    WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_KAFKA_PAIR: 'true',
    WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000', WALLET_INTAKE_ONLY: 'true',
    WALLET_ARM: 'redis', WALLET_HTTP_TRACE: 'true', WALLET_PRIME: '1000', WALLET_CATCHUP: 'bounded',
  };
  const rampSteps = [[10, 30], [100, 15], [600, 30], [1000, 30], [2000, 30], [3000, 30], [4000, 30], [4000, 60],
    [6000, 30], [8000, 30], [10000, 15]];
  const modes = [
    { mode: 'bounded', steps: [[10, 30], [100, 15], [1000, 30], [4000, 30], [4000, 60], [6000, 30], [8000, 30], [10000, 15]],
      extra: {}, listener: 23181 },
    { mode: 'ramp', steps: rampSteps, extra: {}, listener: 23181 },
    { mode: 'paired-ramp', steps: rampSteps, extra: { SUITE: 'component-wallet-reuse' }, listener: 23181 },
    { mode: 'paired-ramp', steps: rampSteps,
      extra: { SUITE: 'component-wallet-reuse-reverse', CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' },
      listener: 24181 },
  ];
  const at = (index, rate, seconds) => `${800000000 + index * 300000} ${rate} ${seconds}`;

  for (const { mode, steps, extra, listener } of modes) {
    const isRamp = mode === 'ramp' || mode === 'paired-ramp';
    const otherListener = listener === 23181 ? 24181 : 23181;
    const ladderEnv = { ...catchupBase, ...extra, WALLET_LADDER: mode };
    scope(ladderEnv, listener);
    if (mode !== 'paired-ramp') {
      assert.throws(() => scope({ ...ladderEnv, SUITE: 'component-wallet-reuse',
        CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' }, 24181), /invalid_wallet_scope/);
    } else {
      for (const [patch, portArg] of [
        [{ CHECKOUT_GATEWAY_PORT: listener === 23181 ? '24180' : '23180' }, listener],
        [{ CHECKOUT_SECOND_STACK: listener === 23181 ? 'true' : 'false' }, listener],
        [{ CHECKOUT_SECOND_STACK: 'yes' }, listener],
        [{ CHECKOUT_SECOND_STACK: undefined }, listener],
        [{ SUITE: undefined }, listener],
        [{ SUITE: '' }, listener],
        [{ SUITE: 'component-wallet-ladder' }, listener],
        [{}, otherListener],
      ]) {
        assert.throws(() => scope({ ...ladderEnv, ...patch }, portArg), /invalid_wallet_scope/);
      }
      for (const badSuite of [undefined, '', 'component-wallet-ladder']) {
        assert.throws(() => cohort(at(8, 6000, 30).split(' '), { ...ladderEnv, SUITE: badSuite }), /invalid_wallet_scope/);
        await assert.rejects(runRedisScaleSession([at(0, 10, 30)], noWait, { ...ladderEnv, SUITE: badSuite },
          async () => ({ writes: {}, failures: {} })), /invalid_redis_scale_session/);
      }
    }

    const plan = steps.map(([rate, seconds], index) => at(index, rate, seconds));
    const observed = [];
    const published = [];
    let templateId = 100;
    const run = (args, arm, activeEnv) => measure(args, arm, activeEnv, {
      port: listener,
      setup: async (first, stock, seconds, only, unused, redis) => {
        assert.equal(only, true);
        assert.equal(unused, false);
        assert.equal(redis, true);
        assert.equal(stock, Number(args[1]) * Number(args[2]));
        assert.equal(seconds, Number(args[2]));
        return { template: String(++templateId) };
      },
      credential: user => 'tok-' + user,
      prepareBuyers: (first, rate, seconds, sign, storage, fixedWalletRate) => {
        assert.equal(storage, 'buffer');
        assert.equal(fixedWalletRate, rate);
        return user => sign(user);
      },
      preloadedPool: async () => assert.fail('unexpected preloaded pool'),
      gc: () => assert.fail('unexpected forced gc'),
      clientDiagnostics: (storage, modeName, reuse) => {
        assert.equal(storage, 'buffer');
        assert.equal(modeName, 'auto');
        assert.equal(reuse, true);
        return { prepared() {}, close() {} };
      },
      request: async (token, path, method, key, body, headers, written, trial) => {
        assert.equal(method, 'POST');
        assert.equal(path, `/api/coupon/claim/${templateId}/requests?receiptVersion=2`);
        assert.equal(trial.clearDeadline, true);
        assert.equal(trial.index, Number(args[0]) - 800000000);
        headers?.({});
        written?.(true, {});
        return receipt(key.slice('issue-'.length), 'PENDING');
      },
      drive: async (...driveArgs) => {
        const [first, rate, seconds, template, send, now] = driveArgs;
        now();
        observed.push([first, rate, seconds, driveArgs[12], driveArgs[13], driveArgs[14], driveArgs[15],
          driveArgs.length, driveArgs[16] ?? 'legacy']);
        const reply = await send(first, `/api/coupon/claim/${template}/requests?receiptVersion=2`, 'issue-' + first, () => 0);
        return { samples: [[first, 0, 1, reply.claimId]], writes: { pacing: 'tick', observed: 1 }, stop: '', failures: {} };
      },
    });
    await runRedisScaleSession(plan, row => published.push(row), ladderEnv, run, () => 0);
    assert.deepEqual(observed, steps.map(([rate, seconds], index) => {
      const policy = rate >= 4000 ? 'bounded' : isRamp && [2000, 3000].includes(rate) ? 'flush' : 'legacy';
      return [800000000 + index * 300000, rate, seconds, rate, 1.5, false,
        rate >= 4000 ? 'observe' : 'off', policy === 'legacy' ? 16 : 17, policy];
    }));
    assert.deepEqual(published.map(row => [row.writes.cohort, row.port, row.receipt_clock, row.http_trace.length]),
      plan.map((_, index) => [index, listener, 'pending_only', 1]));
    assert.equal(new Set(published.map(row => row.template)).size, steps.length);

    const four = steps.findIndex(([rate]) => rate === 4000);
    const six = steps.findIndex(([rate]) => rate === 6000);
    for (const bad of [at(six, 6000, 15), at(six + 1, 8000, 60), at(six + 2, 10000, 30)]) {
      assert.throws(() => cohort(bad.split(' '), ladderEnv), /invalid_cohort/);
    }
    for (const bad of [at(six, 8000, 30), at(steps.length, 10000, 15), at(2, isRamp ? 1000 : 600, 30)]) {
      assert.throws(() => cohort(bad.split(' '), ladderEnv), /invalid_redis_wallet_cohort/);
    }
    await assert.rejects(runRedisScaleSession([...plan, at(steps.length, 10000, 15)], noWait, ladderEnv,
      async () => ({ writes: {}, stop: '', failures: {} }), () => 0), /invalid_redis_wallet_cohort/);

    let calls = 0;
    await assert.rejects(runRedisScaleSession(plan.slice(0, six + 1), noWait, ladderEnv, async args => {
      calls++;
      return { writes: {}, stop: args[1] === '4000' ? 'scheduler' : '', failures: {} };
    }, () => 0), /wallet_session_stopped/);
    assert.equal(calls, four + 1);

    calls = 0;
    await assert.rejects(runRedisScaleSession(plan, noWait, ladderEnv, async args => {
      calls++;
      return { writes: {}, stop: '', failures: args[1] === '6000' ? { timeout: 1 } : {} };
    }, () => 0), /wallet_session_stopped/);
    assert.equal(calls, six + 1);

    for (const patch of [
      { WALLET_LADDER: 'true' }, { WALLET_LADDER: '' }, { WALLET_LADDER: 'legacy' },
      { WALLET_CATCHUP: undefined }, { WALLET_CATCHUP: 'legacy' },
      { WALLET_PRIME: undefined }, { WALLET_PRIME: '500' },
      { WALLET_INTAKE_ONLY: undefined }, { WALLET_INTAKE_ONLY: 'false' },
      { WALLET_FIXED_TARGET: undefined }, { WALLET_FIXED_TARGET: '6000' },
      { WALLET_HTTP_TRACE: undefined }, { WALLET_HTTP_TRACE: 'false' },
      { WALLET_COMMIT_CLOCK: undefined }, { WALLET_COMMIT_CLOCK: 'false' },
      { WALLET_KAFKA_PAIR: undefined }, { WALLET_REDIS_PAIR: 'false' }, { WALLET_REDIS_SCALE: 'false' },
      { WALLET_ARM: 'direct' }, { WALLET_PRECONNECT: '1536' }, { WALLET_SCHEDULE: 'strict' },
      { WALLET_CEILING: 'true' }, { WALLET_AUTH: 'plain' }, { WALLET_STEADY: 'true' },
      { GITHUB_EVENT_NAME: 'pull_request' },
    ]) {
      const invalid = { ...ladderEnv, ...patch };
      assert.throws(() => scope(invalid, listener), /invalid_wallet_scope/);
      assert.throws(() => cohort(at(six, 6000, 30).split(' '), invalid), /invalid_wallet_scope/);
      await assert.rejects(runRedisScaleSession([plan[0]], noWait, invalid, async () => ({ writes: {}, failures: {} })),
        /invalid_redis_scale_session/);
    }
    assert.throws(() => scope({ ...ladderEnv, WALLET_BURST_RATE: '6000' }, listener), /invalid_wallet_rate/);
    assert.throws(() => scope({ ...ladderEnv, RUNNER_OS: 'Windows' }, listener), /invalid_wallet_scope/);
    assert.throws(() => scope(ladderEnv, otherListener), /invalid_wallet_scope/);
    await assert.rejects(recovery(['submit', '807000001', '42'], { ...ladderEnv, WALLET_RESTART: 'true' }), /invalid_recovery_stack/);
  }

  const clockOnly = {
    WALLET_REDIS_SCALE: 'true', WALLET_REDIS_PAIR: 'true', WALLET_ARM: 'redis',
    GITHUB_EVENT_NAME: 'workflow_dispatch', WALLET_COMMIT_CLOCK: 'true', WALLET_KAFKA_PAIR: 'true',
  };
  const clockArgs = [];
  for (const line of ['801200000 2000 30', '801500000 3000 30', '802400000 6000 30', '802700000 8000 30', '803000000 10000 15']) {
    await measure(line.split(' '), 'redis', clockOnly, {
      setup: async () => ({ template: '100' }),
      prepareBuyers: () => () => 'tok',
      gc: () => assert.fail('unexpected forced gc'),
      clientDiagnostics: () => ({ prepared() {}, close() {} }),
      drive: async (...driveArgs) => {
        clockArgs.push([driveArgs[1], driveArgs.length, driveArgs[15]]);
        return { samples: [], writes: {}, stop: '', failures: {} };
      },
    });
  }
  assert.deepEqual(clockArgs, [
    [2000, 16, 'off'], [3000, 16, 'off'], [6000, 16, 'observe'], [8000, 16, 'observe'], [10000, 16, 'observe'],
  ]);
});
