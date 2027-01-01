const test = require('node:test');
const assert = require('node:assert/strict');
const {
  validateScope,
  validateDraftsInput,
  validatePublishInput,
  validateRunInput,
  draftEndMarginSeconds,
  createDrafts,
  publishDrafts,
  runCollision,
  runCli,
} = require('./cloud-collision.cjs');

function validEnv(overrides = {}) {
  return {
    MODE: 'component-orders',
    SUITE: 'component-activity-collision',
    GITHUB_ACTIONS: 'true',
    GITHUB_EVENT_NAME: 'workflow_dispatch',
    RUNNER_OS: 'Linux',
    RUNNER_ENVIRONMENT: 'github-hosted',
    CHECKOUT_SECOND_STACK: 'false',
    CHECKOUT_ROUTE: 'direct',
    CHECKOUT_SCALE: 'true',
    CHECKOUT_GATEWAY_PORT: '23180',
    JWT_SECRET: 'test-secret-for-unit-validation',
    ...overrides,
  };
}

test('collision scope rejects non-hosted, non-direct, second-stack or mismatched suite env', () => {
  assert.doesNotThrow(() => validateScope(validEnv()));
  assert.doesNotThrow(() => validateScope(validEnv({ SUITE: 'component-activity-reverse' })));
  for (const overrides of [
    { MODE: 'smoke' },
    { MODE: 'component-pay' },
    { MODE: undefined },
    { SUITE: 'component-plain' },
    { GITHUB_ACTIONS: 'false' },
    { GITHUB_EVENT_NAME: 'pull_request' },
    { RUNNER_OS: 'Windows' },
    { RUNNER_ENVIRONMENT: 'self-hosted' },
    { CHECKOUT_SECOND_STACK: 'true' },
    { CHECKOUT_ROUTE: 'gateway' },
    { CHECKOUT_SCALE: 'false' },
    { CHECKOUT_GATEWAY_PORT: '24180' },
    { CLAIM_DIRECT: 'true' },
    { JWT_SECRET: '' },
    { JWT_SECRET: undefined },
  ]) {
    assert.throws(() => validateScope(validEnv(overrides)), /isolated_only/);
  }
});

test('drafts, publish and run inputs enforce strict bounds and identity hygiene', () => {
  assert.deepEqual(validateDraftsInput({ first: 560000000, count: 2, total: 1, seconds: 1 }),
    { first: 560000000, count: 2, total: 1, seconds: 1 });
  assert.deepEqual(validateDraftsInput({ first: 560200000, count: 16, total: 20, seconds: 4 }),
    { first: 560200000, count: 16, total: 20, seconds: 4 });
  for (const total of [200, 400, 800]) {
    assert.deepEqual(validateDraftsInput({ first: 561000000, count: 24, total, seconds: 20 }),
      { first: 561000000, count: 24, total, seconds: 20 });
  }
  assert.throws(() => validateDraftsInput({ first: 559900000, count: 2, total: 1, seconds: 1 }), /invalid_drafts/);
  assert.throws(() => validateDraftsInput({ first: 560000001, count: 2, total: 1, seconds: 1 }), /invalid_drafts/);
  assert.throws(() => validateDraftsInput({ first: 589900000, count: 2, total: 1, seconds: 1 }), /invalid_drafts/);
  assert.throws(() => validateDraftsInput({ first: 560000000, count: 0, total: 1, seconds: 1 }), /invalid_drafts/);
  assert.throws(() => validateDraftsInput({ first: 560000000, count: 101, total: 1, seconds: 1 }), /invalid_drafts/);
  assert.throws(() => validateDraftsInput({ first: 560000000, count: 2, total: 100, seconds: 20 }), /invalid_drafts/);
  assert.throws(() => validateDraftsInput({ first: 560000000, count: 2, total: 800, seconds: 4 }), /invalid_drafts/);
  assert.throws(() => validateDraftsInput({ first: 560000000, count: 2, total: 1, seconds: 1, extra: 1 }), /invalid_drafts/);

  const pair = [{ activity: '101', first: 560000000 }, { activity: '102', first: 560100000 }];
  assert.deepEqual(validatePublishInput({ drafts: pair }), { drafts: pair });
  assert.throws(() => validatePublishInput({ drafts: [pair[0]] }), /invalid_publish/);
  assert.throws(() => validatePublishInput({ drafts: [...pair, { activity: '103', first: 560200000 }] }), /invalid_publish/);
  assert.throws(() => validatePublishInput({ drafts: [pair[0], { activity: '101', first: 560100000 }] }), /invalid_publish/);
  assert.throws(() => validatePublishInput({ drafts: [pair[0], { activity: '102', first: 560000000 }] }), /invalid_publish/);
  assert.throws(() => validatePublishInput({ drafts: [pair[0], { activity: '102/publish', first: 560100000 }] }), /invalid_publish/);
  assert.throws(() => validatePublishInput({ drafts: [pair[0], { activity: 102, first: 560100000 }] }), /invalid_publish/);
  assert.throws(() => validatePublishInput({ drafts: pair, extra: true }), /invalid_publish/);

  for (const [rate, seconds] of [[1, 1], [5, 4], [10, 20], [20, 20], [40, 20]]) {
    assert.deepEqual(validateRunInput({ drafts: pair, rate, seconds }), { drafts: pair, rate, seconds });
  }
  assert.throws(() => validateRunInput({ drafts: pair, rate: 80, seconds: 20 }), /invalid_run/);
  assert.throws(() => validateRunInput({ drafts: pair, rate: 10, seconds: 30 }), /invalid_run/);
  assert.throws(() => validateRunInput({ drafts: pair, rate: 40, seconds: 4 }), /invalid_run/);
  assert.throws(() => validateRunInput({ drafts: pair, rate: 5, seconds: 20 }), /invalid_run/);
  assert.throws(() => validateRunInput({ drafts: [pair[0]], rate: 1, seconds: 1 }), /invalid_run/);
});

test('createDrafts uses setup item parameters, stride 100000, admin first-1 and margin window', async () => {
  const calls = [];
  const baseEpoch = Date.UTC(2027, 0, 1, 0, 0, 0);
  const result = await createDrafts(
    { first: 560000000, count: 3, total: 20, seconds: 4 },
    {
      epochNow: () => baseEpoch,
      credential: (userId, role) => `${role}:${userId}`,
      request: async (token, path, method, key, body) => {
        calls.push({ token, path, method, key, body });
        return String(9000 + calls.length);
      },
    }
  );
  assert.deepEqual(result, {
    drafts: [
      { activity: '9001', first: 560000000 },
      { activity: '9002', first: 560100000 },
      { activity: '9003', first: 560200000 },
    ],
  });
  assert.equal(calls.length, 3);
  assert.equal(draftEndMarginSeconds(4), 152);
  assert.equal(draftEndMarginSeconds(20), 280);
  assert.deepEqual(calls[0], {
    token: 'ADMIN:559999999',
    path: '/api/seckill/activities',
    method: 'POST',
    key: null,
    body: {
      name: 'Checkout 560000000',
      productCode: 'BENCH-560000000',
      productName: 'Benchmark item',
      seckillPrice: 1,
      originalPrice: 10,
      totalStock: 20,
      startTime: '2027-01-01 07:59:00',
      endTime: '2027-01-01 08:02:32',
    },
  });
  assert.equal(calls[2].token, 'ADMIN:560199999');
  assert.equal(calls[2].body.productCode, 'BENCH-560200000');
  await assert.rejects(
    createDrafts(
      { first: 560000000, count: 2, total: 1, seconds: 1 },
      { credential: () => 't', request: async () => '777' }
    ),
    /duplicate_activity/
  );
});

test('publishDrafts dispatches both publish requests concurrently with admin first-1', async () => {
  const started = [];
  const resolvers = [];
  const promise = publishDrafts(
    { drafts: [{ activity: '11', first: 560000000 }, { activity: '22', first: 560100000 }] },
    {
      credential: (userId, role) => `${role}:${userId}`,
      request: (token, path, method) => new Promise(resolve => {
        started.push({ token, path, method });
        resolvers.push(resolve);
      }),
    }
  );
  assert.equal(started.length, 2);
  assert.deepEqual(started, [
    { token: 'ADMIN:559999999', path: '/api/seckill/activities/11/publish', method: 'POST' },
    { token: 'ADMIN:560099999', path: '/api/seckill/activities/22/publish', method: 'POST' },
  ]);
  resolvers.forEach(resolve => resolve(null));
  assert.deepEqual(await promise, { published: true });
});

test('runCollision starts two plain order lanes together, preserves order schema, clock_ms, latency_ms and start_skew_ms', async () => {
  let clock = 1000;
  const epochStart = 1798761600000;
  const launches = [];
  const keys = [];
  const pause = async ms => { clock += ms; };
  const tick = async () => { clock += 1; };
  const buy = async (send, activity, user, key, waitForCreation) => {
    launches.push([activity, user, clock]);
    keys.push(key);
    assert.equal(key, `plain-${activity}-${user}`);
    assert.equal(waitForCreation, true);
    clock += 2;
    await send('buy', `/api/seckill/${activity}/buy?receiptVersion=2`, 'POST', key);
    clock += 3;
    await send('result', `/api/seckill/result?activityId=${activity}&orderId=o${user}&awaitCreation=true`);
    return { orderId: String(user + 1000), partition: user % 8, offset: user - 560000000, allocationToken: '1:1:1' };
  };
  const request = async () => {
    clock += 1;
    return { ok: true };
  };
  const capture = async (user, orderId) => {
    assert.equal(orderId, String(user + 1000));
    clock += 4;
    return user % 2 === 0 ? 'PENDING' : 'PAID';
  };

  const output = await runCollision(
    {
      drafts: [
        { activity: '501', first: 560000000 },
        { activity: '502', first: 560100000 },
      ],
      rate: 5,
      seconds: 4,
    },
    {
      now: () => clock,
      epochNow: () => epochStart,
      pause,
      yieldOnce: tick,
      schedulePoint: () => ({ time: clock, cpu: { user: 1000, system: 500 }, runtime: 1000000, runnable: 0 }),
      credential: user => `USER:${user}`,
      request,
      buy,
      capture,
    }
  );

  assert.equal(output.rows.length, 2);
  assert.equal(typeof output.start_skew_ms, 'number');
  assert.ok(output.start_skew_ms >= 0 && output.start_skew_ms < 20);
  assert.equal(launches[0][0], '501');
  assert.equal(launches[1][0], '502');
  assert.equal(launches[2][0], '502');
  assert.equal(launches[3][0], '501');

  for (const [idx, expected] of [['501', 560000000], ['502', 560100000]].entries()) {
    const row = output.rows[idx];
    assert.equal(row.activity, expected[0]);
    assert.equal(row.first, expected[1]);
    assert.equal(row.mode, 'plain');
    assert.equal(row.rate, 5);
    assert.equal(row.seconds, 4);
    assert.equal(row.planned, 20);
    assert.equal(row.launched, 20);
    assert.equal(row.completed, 20);
    assert.equal(row.pending, 10);
    assert.equal(row.late, 0);
    assert.equal(row.dropped, 0);
    assert.deepEqual(row.failures, {});
    assert.equal(row.awaited_orders, 20);
    assert.equal(row.receipts.length, 20);
    assert.equal(Object.hasOwn(row, 'unconfirmed'), false);
    assert.deepEqual(row.calls, { buy: 20, result: 20, pay: 20 });
    assert.equal(row.per_second.totals.total_calls, 60);
    assert.equal(row.per_second.totals.total_paid, 20);
    assert.equal(row.per_second.totals.final_inflight, 0);
    assert.equal(row.clock_ms[0], epochStart);
    assert.ok(row.clock_ms[1] > row.clock_ms[0]);
    for (const stage of ['visible', 'pay', 'buy', 'result']) {
      assert.equal(row.durations[stage].count, 20);
      assert.equal(row.latency_ms[stage].count, 20);
      assert.ok(Number.isFinite(row.latency_ms[stage].p50));
      assert.ok(Number.isFinite(row.latency_ms[stage].p95));
      assert.ok(Number.isFinite(row.latency_ms[stage].p99));
    }
    assert.equal(row.latency_ms.count, 20);
    assert.ok(Number.isFinite(row.latency_ms.p99));
  }
  assert.equal(keys.length, 40);
});

test('runCollision isolates timeout recovery per lane and keeps healthy lane uninterrupted', async () => {
  let clock = 500;
  const pause = async ms => { clock += ms; };
  const tick = async () => { clock += 1; };
  const recovered = [];
  const buy = async (send, activity, user, key) => {
    await send('buy', `/api/seckill/${activity}/buy?receiptVersion=2`, 'POST', key);
    if (activity === '701' && user === 560000000) throw new Error('timeout');
    await send('result', `/api/seckill/result?activityId=${activity}&orderId=9001&awaitCreation=true`);
    return { orderId: String(user + 10), partition: 2, offset: 7, allocationToken: '1:2:1' };
  };
  const capture = async user => {
    if (user === 560100000) throw new Error('timeout');
    return 'PAID';
  };
  const recoverReceipt = async (activity, user) => {
    recovered.push([activity, user]);
    return [user, String(user + 10), 2, '7', '1:2:1'];
  };

  const output = await runCollision(
    {
      drafts: [
        { activity: '701', first: 560000000 },
        { activity: '702', first: 560100000 },
      ],
      rate: 1,
      seconds: 1,
    },
    {
      now: () => clock,
      epochNow: () => 1798761600000,
      pause,
      yieldOnce: tick,
      schedulePoint: () => ({ time: clock, cpu: { user: 0, system: 0 }, runtime: 0, runnable: 0 }),
      credential: user => `USER:${user}`,
      request: async () => ({ ok: true }),
      buy,
      capture,
      recoverReceipt,
    }
  );

  const [rowA, rowB] = output.rows;
  assert.deepEqual(recovered, [['701', 560000000]]);
  assert.equal(rowA.launched, 1);
  assert.equal(rowA.completed, 0);
  assert.deepEqual(rowA.failures, { timeout: 1 });
  assert.equal(rowA.recovered, 1);
  assert.deepEqual(rowA.unconfirmed, { missing: [560000000], lostCaptures: [] });
  assert.deepEqual(rowA.receipts, [[560000000, '560000010', 2, '7', '1:2:1']]);
  assert.equal(rowA.latency_ms.visible, null);
  assert.equal(rowA.latency_ms.pay, null);

  assert.equal(rowB.launched, 1);
  assert.equal(rowB.completed, 0);
  assert.deepEqual(rowB.failures, { timeout: 1 });
  assert.equal(rowB.recovered, 0);
  assert.deepEqual(rowB.unconfirmed, { missing: [], lostCaptures: [560100000] });
  assert.deepEqual(rowB.receipts, [[560100000, '560100010', 2, '7', '1:2:1']]);
  assert.equal(rowB.latency_ms.visible.count, 1);
  assert.equal(rowB.latency_ms.pay, null);
});

test('runCollision stops a failing lane without interrupting its peer lane', async () => {
  let clock = 2000;
  const pause = async ms => {
    await new Promise(resolve => setImmediate(resolve));
    clock += ms;
  };
  const tick = async () => { clock += 1; };
  const buy = async (send, activity, user, key) => {
    await send('buy', `/api/seckill/${activity}/buy?receiptVersion=2`, 'POST', key);
    if (activity === '801' && user === 560000000) throw new Error('http_503_503');
    await send('result', `/api/seckill/result?activityId=${activity}&orderId=${user}&awaitCreation=true`);
    return { orderId: String(user), partition: 0, offset: user - 560000000, allocationToken: '1:1:1' };
  };
  const output = await runCollision(
    {
      drafts: [
        { activity: '801', first: 560000000 },
        { activity: '802', first: 560100000 },
      ],
      rate: 5,
      seconds: 4,
    },
    {
      now: () => clock,
      epochNow: () => 1798761600000,
      pause,
      yieldOnce: tick,
      schedulePoint: () => ({ time: clock, cpu: { user: 0, system: 0 }, runtime: 0, runnable: 0 }),
      credential: user => `USER:${user}`,
      request: async () => ({ ok: true }),
      buy,
      capture: async () => 'PAID',
    }
  );
  const [rowA, rowB] = output.rows;
  assert.equal(rowA.launched, 1);
  assert.equal(rowA.completed, 0);
  assert.deepEqual(rowA.failures, { http_503_503: 1 });
  assert.equal(rowA.stop_at.reason, 'failure');
  assert.equal(rowA.per_second.totals.final_inflight, 0);
  assert.equal(rowA.latency_ms.visible, null);
  assert.equal(rowA.latency_ms.pay, null);

  assert.equal(rowB.launched, 20);
  assert.equal(rowB.completed, 20);
  assert.deepEqual(rowB.failures, {});
  assert.equal(rowB.per_second.totals.final_inflight, 0);
  assert.ok(Math.min(rowA.clock_ms[1], rowB.clock_ms[1]) > Math.max(rowA.clock_ms[0], rowB.clock_ms[0]));
});

test('runCollision preserves cloud-orders invalid_capture classification without triggering timeout recovery', async () => {
  let clock = 3000;
  let recoveredCalls = 0;
  const pause = async ms => { clock += ms; };
  const tick = async () => { clock += 1; };
  const buy = async (send, activity, user, key) => {
    await send('buy', `/api/seckill/${activity}/buy?receiptVersion=2`, 'POST', key);
    await send('result', `/api/seckill/result?activityId=${activity}&orderId=${user}&awaitCreation=true`);
    return { orderId: String(user), partition: 1, offset: 3, allocationToken: '1:1:1' };
  };
  const output = await runCollision(
    {
      drafts: [
        { activity: '901', first: 560000000 },
        { activity: '902', first: 560100000 },
      ],
      rate: 1,
      seconds: 1,
    },
    {
      now: () => clock,
      epochNow: () => 1798761600000,
      pause,
      yieldOnce: tick,
      schedulePoint: () => ({ time: clock, cpu: { user: 0, system: 0 }, runtime: 0, runnable: 0 }),
      credential: user => `USER:${user}`,
      request: async () => ({ ok: true }),
      buy,
      capture: async user => {
        if (user === 560000000) throw new Error('invalid_capture');
        return 'PAID';
      },
      recoverReceipt: async () => {
        recoveredCalls++;
        return [560000000, '560000000', 1, '3', '1:1:1'];
      },
    }
  );
  const [rowA, rowB] = output.rows;
  assert.equal(recoveredCalls, 0);
  assert.deepEqual(rowA.failures, { invalid_capture: 1 });
  assert.equal(Object.hasOwn(rowA, 'unconfirmed'), false);
  assert.equal(rowA.receipts.length, 1);
  assert.equal(rowA.completed, 0);
  assert.equal(rowB.completed, 1);
  assert.deepEqual(rowB.failures, {});
});

test('runCli enforces scope, step names and stdin JSON parsing before network calls', async () => {
  let called = false;
  const deps = {
    credential: () => 'ADMIN:559999999',
    request: async () => {
      called = true;
      return '12345';
    },
  };
  await assert.rejects(
    runCli(['drafts'], validEnv({ SUITE: 'component-plain' }), '{"first":560000000,"count":1,"total":1,"seconds":1}', deps),
    /isolated_only/
  );
  await assert.rejects(runCli(['unknown'], validEnv(), '{}', deps), /invalid_step/);
  await assert.rejects(runCli(['drafts', 'extra'], validEnv(), '{}', deps), /invalid_step/);
  await assert.rejects(runCli(['drafts'], validEnv(), '{not-json', deps), /invalid_json/);
  assert.equal(called, false);
  const res = await runCli(['drafts'], validEnv(), '{"first":560000000,"count":1,"total":1,"seconds":1}', deps);
  assert.deepEqual(res, { drafts: [{ activity: '12345', first: 560000000 }] });
  assert.equal(called, true);
});

test('reverse suite allows 6 drafts only for reverse publish and 10/s 20s run using passed env', async () => {
  const six = Array.from({ length: 6 }, (_, i) => ({
    activity: String(201 + i),
    first: 560000000 + i * 100000,
  }));
  const collisionEnv = validEnv({ SUITE: 'component-activity-collision' });
  const reverseEnv = validEnv({ SUITE: 'component-activity-reverse' });

  assert.throws(() => validatePublishInput({ drafts: six }, collisionEnv), /invalid_publish/);
  assert.throws(() => validateRunInput({ drafts: six, rate: 10, seconds: 20 }, collisionEnv), /invalid_run/);
  assert.deepEqual(validatePublishInput({ drafts: six }, reverseEnv), { drafts: six });
  assert.deepEqual(validateRunInput({ drafts: six, rate: 10, seconds: 20 }, reverseEnv),
    { drafts: six, rate: 10, seconds: 20 });

  for (const [rate, seconds] of [[1, 1], [5, 4], [20, 20], [40, 20]]) {
    assert.deepEqual(validateRunInput({ drafts: six.slice(0, 2), rate, seconds }, reverseEnv),
      { drafts: six.slice(0, 2), rate, seconds });
    assert.throws(() => validateRunInput({ drafts: six, rate, seconds }, reverseEnv), /invalid_run/);
  }
  assert.throws(() => validatePublishInput({ drafts: six.slice(0, 5) }, reverseEnv), /invalid_publish/);
  assert.throws(() => validatePublishInput({
    drafts: [...six.slice(0, 5), { activity: '201', first: 560500000 }],
  }, reverseEnv), /invalid_publish/);
  assert.throws(() => validatePublishInput({
    drafts: [...six.slice(0, 5), { activity: '206', first: 560000000 }],
  }, reverseEnv), /invalid_publish/);

  const published = [];
  const resolvers = [];
  const publishPromise = runCli(
    ['publish'],
    reverseEnv,
    JSON.stringify({ drafts: six }),
    {
      credential: (userId, role) => `${role}:${userId}`,
      request: (token, path, method) => new Promise(resolve => {
        published.push({ token, path, method });
        resolvers.push(resolve);
      }),
    }
  );
  assert.equal(published.length, 6);
  assert.deepEqual(published[0], { token: 'ADMIN:559999999', path: '/api/seckill/activities/201/publish', method: 'POST' });
  assert.deepEqual(published[5], { token: 'ADMIN:560499999', path: '/api/seckill/activities/206/publish', method: 'POST' });
  resolvers.forEach(resolve => resolve(null));
  assert.deepEqual(await publishPromise, { published: true });

  let cliNetworkCalled = false;
  await assert.rejects(
    runCli(['publish'], collisionEnv, JSON.stringify({ drafts: six }), {
      credential: () => 'ADMIN:559999999',
      request: async () => { cliNetworkCalled = true; },
    }),
    /invalid_publish/
  );
  await assert.rejects(
    runCli(['run'], collisionEnv, JSON.stringify({ drafts: six, rate: 10, seconds: 20 }), {
      credential: () => 'USER:560000000',
      request: async () => { cliNetworkCalled = true; },
    }),
    /invalid_run/
  );
  await assert.rejects(
    runCli(['run'], reverseEnv, JSON.stringify({ drafts: six, rate: 20, seconds: 20 }), {
      credential: () => 'USER:560000000',
      request: async () => { cliNetworkCalled = true; },
    }),
    /invalid_run/
  );
  assert.equal(cliNetworkCalled, false);
});

test('runCollision rotates 6 lanes fairly at 10/s 20s, computes max-min skew and isolates failures', async () => {
  const six = Array.from({ length: 6 }, (_, i) => ({
    activity: String(601 + i),
    first: 560000000 + i * 100000,
  }));
  const reverseEnv = validEnv({ SUITE: 'component-activity-reverse' });
  let clock = 1000;
  const epochStart = 1798761600000;
  const launches = [];
  const firstStart = new Map();
  const pause = async ms => {
    await new Promise(resolve => setImmediate(resolve));
    clock += ms;
  };
  const tick = async () => { clock += 1; };
  const buy = async (send, activity, user, key) => {
    if (!firstStart.has(activity)) firstStart.set(activity, clock);
    launches.push([activity, user]);
    assert.equal(key, `plain-${activity}-${user}`);
    clock += 1;
    await send('buy', `/api/seckill/${activity}/buy?receiptVersion=2`, 'POST', key);
    await send('result', `/api/seckill/result?activityId=${activity}&orderId=${user}&awaitCreation=true`);
    return { orderId: String(user), partition: user % 8, offset: user - 560000000, allocationToken: '1:1:1' };
  };
  const output = await runCollision(
    { drafts: six, rate: 10, seconds: 20 },
    {
      now: () => clock,
      epochNow: () => epochStart,
      pause,
      yieldOnce: tick,
      schedulePoint: () => ({ time: clock, cpu: { user: 1000, system: 500 }, runtime: 1000000, runnable: 0 }),
      credential: user => `USER:${user}`,
      request: async () => {
        clock += 0.5;
        return { ok: true };
      },
      buy,
      capture: async () => {
        clock += 1;
        return 'PAID';
      },
    },
    reverseEnv
  );

  assert.equal(output.rows.length, 6);
  assert.equal(firstStart.size, six.length);
  assert.equal(output.start_skew_ms, Math.max(...firstStart.values()) - Math.min(...firstStart.values()));
  assert.equal(output.start_skew_ms, (six.length - 1) * (1 + 0.5));
  assert.equal(launches.length, 1200);
  assert.deepEqual(launches.slice(0, 6).map(row => row[0]), ['601', '602', '603', '604', '605', '606']);
  assert.deepEqual(launches.slice(6, 12).map(row => row[0]), ['602', '603', '604', '605', '606', '601']);
  assert.deepEqual(launches.slice(30, 36).map(row => row[0]), ['606', '601', '602', '603', '604', '605']);
  const firstPositions = Object.fromEntries(six.map(d => [d.activity, 0]));
  for (let i = 0; i < 200; i++) firstPositions[launches[i * 6][0]]++;
  assert.deepEqual(firstPositions, { 601: 34, 602: 34, 603: 33, 604: 33, 605: 33, 606: 33 });

  for (const [idx, draft] of six.entries()) {
    const row = output.rows[idx];
    assert.equal(row.activity, draft.activity);
    assert.equal(row.first, draft.first);
    assert.equal(row.planned, 200);
    assert.equal(row.launched, 200);
    assert.equal(row.completed, 200);
    assert.deepEqual(row.failures, {});
    assert.equal(row.receipts.length, 200);
    assert.equal(row.per_second.totals.total_calls, 600);
    assert.equal(row.per_second.totals.final_inflight, 0);
    assert.equal(row.latency_ms.visible.count, 200);
    assert.equal(row.latency_ms.pay.count, 200);
    assert.ok(row.clock_ms[1] > row.clock_ms[0]);
  }

  let failClock = 2000;
  const failPause = async ms => {
    await new Promise(resolve => setImmediate(resolve));
    failClock += ms;
  };
  const partial = await runCollision(
    { drafts: six, rate: 10, seconds: 20 },
    {
      now: () => failClock,
      epochNow: () => epochStart,
      pause: failPause,
      yieldOnce: async () => { failClock += 1; },
      schedulePoint: () => ({ time: failClock, cpu: { user: 0, system: 0 }, runtime: 0, runnable: 0 }),
      credential: user => `USER:${user}`,
      request: async () => ({ ok: true }),
      buy: async (send, activity, user, key) => {
        await send('buy', `/api/seckill/${activity}/buy?receiptVersion=2`, 'POST', key);
        if (activity === '603' && user === 560200000) throw new Error('http_503_503');
        await send('result', `/api/seckill/result?activityId=${activity}&orderId=${user}&awaitCreation=true`);
        return { orderId: String(user), partition: 0, offset: user - 560000000, allocationToken: '1:1:1' };
      },
      capture: async () => 'PAID',
    },
    reverseEnv
  );
  assert.equal(partial.rows.length, 6);
  assert.equal(partial.rows[2].launched, 1);
  assert.equal(partial.rows[2].completed, 0);
  assert.equal(partial.rows[2].stop_at.reason, 'failure');
  assert.deepEqual(partial.rows[2].failures, { http_503_503: 1 });
  for (const idx of [0, 1, 3, 4, 5]) {
    assert.equal(partial.rows[idx].launched, 200);
    assert.equal(partial.rows[idx].completed, 200);
    assert.deepEqual(partial.rows[idx].failures, {});
    assert.equal(partial.rows[idx].per_second.totals.final_inflight, 0);
  }
});
