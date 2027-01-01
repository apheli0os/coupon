const test = require('node:test');
const assert = require('node:assert/strict');
const { recordIntakeDecision, failedResponse, emptyOrderResponse, orderRetryDelay, retrySummary, retryTrace, quoteRequest, readinessSplit, pathPort, countResultFailure, deliveryPlan, gracePolicy, graceTrials, graceSummary, waitPolicy, readinessTrials, readinessSummary, creationTrials, creationSummary, recoverPayments, openPage, readPagePayment, readPolicy, postingTrials, postingSummary, pay, claim, claimDelay, buy, distribution, payBound, validateCohort, stageShares, captureStrategy, captureGroups, validPlan, redisIssuanceForSmoke, setup, readDuringWithdrawal } = require('./cloud-checkout.cjs');

const redisSmokeEnv = {
  CHECKOUT_REDIS_ISSUANCE: 'true', GITHUB_ACTIONS: 'true', RUNNER_OS: 'Linux', RUNNER_ENVIRONMENT: 'github-hosted',
  GITHUB_EVENT_NAME: 'workflow_dispatch', SUITE: 'component-wallet-checkout', CHECKOUT_GATEWAY_PORT: '23180',
  CHECKOUT_SECOND_STACK: 'false', CHECKOUT_SCALE: 'false',
};
const redisSmokeStages = [[1, 1], [5, 20], [10, 20]];

test('wallet staircase has a fixed schedule and cannot target another route or relax smoke limits', () => {
  const env = { ...redisSmokeEnv, SUITE: 'component-wallet-trade' };
  for (const rate of [10, 20, 40, 80, 160, 320]) {
    assert.equal(redisIssuanceForSmoke(env, 'journey', rate, 30), true);
    assert.throws(() => redisIssuanceForSmoke(redisSmokeEnv, 'journey', rate, 30));
  }
  for (const change of [{ CHECKOUT_ROUTE: 'direct' }, { GITHUB_EVENT_NAME: 'pull_request' }, { CHECKOUT_SCALE: 'true' }]) {
    assert.throws(() => redisIssuanceForSmoke({ ...env, ...change }, 'journey', 10, 30));
  }
  assert.throws(() => redisIssuanceForSmoke(env, 'journey', 640, 30));
  assert.throws(() => redisIssuanceForSmoke(env, 'journey', 40, 60));
});

test('Redis issuance requires an isolated gateway smoke journey', () => {
  for (const [rate, seconds] of redisSmokeStages) {
    assert.equal(redisIssuanceForSmoke(redisSmokeEnv, 'journey', rate, seconds), true);
  }
  for (const step of ['recover', 'observe']) {
    assert.equal(validPlan(510000000, 1, 1, false, step), true);
    assert.equal(redisIssuanceForSmoke(redisSmokeEnv, step, 1, 1), false);
  }
  assert.equal(redisIssuanceForSmoke({}, 'journey', 10, 20), false);
  for (const key of Object.keys(redisSmokeEnv)) {
    if (key === 'CHECKOUT_REDIS_ISSUANCE') continue;
    assert.throws(() => redisIssuanceForSmoke({ ...redisSmokeEnv, [key]: undefined }, 'journey', 1, 1),
      /invalid_redis_issuance_scope/);
  }
  for (const extra of [{ CHECKOUT_ROUTE: 'direct' }, { CHECKOUT_ROUTE: 'gateway' }, { CLAIM_DIRECT: 'true' }]) {
    assert.throws(() => redisIssuanceForSmoke({ ...redisSmokeEnv, ...extra }, 'journey', 1, 1),
      /invalid_redis_issuance_scope/);
  }
  for (const [step, rate, seconds] of [['prepare', 1, 1], ['bound-payment', 1, 1], ['recover', 5, 20],
    ['observe', 5, 20], ['journey', 10, 1], ['journey', 1, 20], ['journey', 5, 30]]) {
    assert.throws(() => redisIssuanceForSmoke(redisSmokeEnv, step, rate, seconds), /invalid_redis_issuance_scope/);
  }
});

test('only the opted-in smoke coupon template carries the Redis issuance flag', async t => {
  const secret = process.env.JWT_SECRET;
  process.env.JWT_SECRET = require('node:crypto').randomBytes(48).toString('hex');
  t.after(() => {
    if (secret === undefined) delete process.env.JWT_SECRET;
    else process.env.JWT_SECRET = secret;
  });
  const { EventEmitter } = require('node:events');
  const calls = [];
  t.mock.method(require('node:http'), 'request', ({ path, method }, receive) => {
    const req = new EventEmitter();
    req.end = payload => {
      calls.push({ path, method, body: payload && JSON.parse(payload) });
      const res = Object.assign(new EventEmitter(), { statusCode: 200, setEncoding() {} });
      receive(res);
      res.emit('data', JSON.stringify({ code: 0, data: path === '/api/coupon/templates' ? '42' : '43' }));
      res.emit('end');
    };
    return req;
  });

  for (const [env, rate, seconds] of [[{}, 1, 1], ...redisSmokeStages.map(stage => [redisSmokeEnv, ...stage])]) {
    const redisIssuance = redisIssuanceForSmoke(env, 'journey', rate, seconds);
    const total = rate * seconds;
    assert.deepEqual(await setup(510000000, total, seconds, false, false, redisIssuance), { template: '42', activity: '43' });
    assert.deepEqual(calls.map(({ path, method }) => [path, method]), [
      ['/api/coupon/templates', 'POST'], ['/api/coupon/templates/42/publish', 'POST'],
      ['/api/seckill/activities', 'POST'], ['/api/seckill/activities/43/publish', 'POST'],
    ]);
    assert.equal(calls[0].body.redisIssuance, env === redisSmokeEnv ? true : undefined);
    assert.equal(calls[0].body.total, total);
    assert.equal(calls[2].body.redisIssuance, undefined);
    calls.length = 0;
  }
});

test('only consecutive verified pending claims advance the second read, never a post', async () => {
  const env = { ...process.env };
  try {
    process.env.CHECKOUT_AWAIT_DELIVERY = 'true';
    process.env.CHECKOUT_EARLY_RECEIPT = 'true';
    for (const quick of [false, true]) {
      const trace = retryTrace(quick);
      const steps = [], delays = [];
      await claim(async (label, path, method, key) => {
        steps.push([label, path, method, key]);
        return { claimId: '12', userCouponId: '12', state: steps.length === 4 ? 'DELIVERED' : 'PENDING' };
      }, '44', 7, 'once', trace, async n => delays.push(n));
      assert.deepEqual(steps, [
        ['claim', '/api/coupon/claim/44/requests?receiptVersion=2&awaitDelivery=true', 'POST', 'once'],
        ...Array(3).fill(['receipt', '/api/coupon/claim/44/receipt?receiptVersion=2', 'GET', 'once']),
      ]);
      assert.equal(trace.receiptReads, 3);
      assert.equal(trace.couponEarlier, quick);
      assert.deepEqual(delays, [0, 1, 2].map(i => claimDelay(i, 7, true, quick)));
    }
    const trace = retryTrace(true);
    await assert.rejects(claim(async label => {
      const id = label === 'claim' ? '12' : '13';
      return { claimId: id, userCouponId: id, state: 'PENDING' };
    }, '44', 7, 'once', trace, async () => {}), /claim_identity/);
    assert.equal(trace.couponEarlier, false);
    for (let buyer = 1; buyer <= 256; buyer++) {
      const delays = quick => Array.from({ length: 5 }, (_, i) => claimDelay(i, buyer, true, quick));
      const old = delays(false);
      assert.deepEqual(delays(true).map((v, i) => v - old[i]), [0, -1200, 1200, 0, 0]);
    }
  } finally {
    for (const k of ['CHECKOUT_AWAIT_DELIVERY', 'CHECKOUT_EARLY_RECEIPT']) {
      if (env[k] == null) delete process.env[k];
      else process.env[k] = env[k];
    }
  }
});

test('fresh signal reads only accelerate the first retry of the exact accepted order', async () => {
  const accepted = { orderId: '345', state: 'KAFKA_DURABLE_ACCEPTED', protocolVersion: 'redis-kafka-durable-v1',
    partition: 1, offset: 11, allocationToken: '1:1:1' };
  const trace = retryTrace(true);
  const seen = [], delays = [];
  const result = await buy(async (op, url) => {
    if (op === 'buy') return accepted;
    seen.push(url);
    return seen.length === 1 ? { message: 'not yet' } : { orderId: '345' };
  }, '5', 120, 'entry', true, async ms => delays.push(ms), trace);
  assert.equal(result, accepted);
  assert.equal(trace.resultReads, 2);
  assert.equal(trace.orderEarlier, true);
  assert.equal(delays.length, 1);
  assert.ok(delays[0] >= 400 && delays[0] < 900);
  assert.deepEqual(seen, ['/api/seckill/result?activityId=5&orderId=345&awaitCreation=true',
    '/api/seckill/result?activityId=5&orderId=345']);
  assert.equal(trace.order.length, 1);
});

test('the first empty fresh order read can move 600 ms, with full repayment if still pending', async () => {
  const accepted = { orderId: '123', state: 'KAFKA_DURABLE_ACCEPTED', protocolVersion: 'redis-kafka-durable-v1',
    partition: 3, offset: 1, allocationToken: '1:4:1' };
  const probe = async (quick, first, recover = false) => {
    let get = 0;
    const trace = retryTrace(quick);
    const delays = [];
    await buy(async label => {
      if (label === 'buy') return recover ? { ...accepted, state: 'PENDING_CONFIRMATION' } : accepted;
      if (label === 'admission') return accepted;
      return ++get === 3 ? { orderId: '123' } : first;
    }, '22', 31, 'one', false, async n => delays.push(n), trace);
    assert.equal(trace.resultReads, 3);
    return delays;
  };
  const previous = await probe(false, null);
  const earlier = await probe(true, { message: 'pending' });
  assert.deepEqual(earlier.map((n, i) => n - previous[i]), [0, -600, 600]);
  for (const invalid of [{ unknown: true }, { orderStatus: 0 }, { receiptOrderId: '123' }, [], false]) {
    assert.equal(emptyOrderResponse(invalid), false);
    assert.deepEqual(await probe(true, invalid), previous);
  }
  assert.deepEqual(await probe(true, null, true), await probe(false, null, true));
});

test('readiness separates concurrent sleeps from even the slowest paid path without adding percentiles', () => {
  const trace = { ...retryTrace(true), coupon: [[1, 5, 4], [8, 10, 2]], order: [[2, 7, 5]], couponHttp: 5,
    orderHttp: 4, receiptReads: 2, resultReads: 1, couponEarlier: true };
  const rows = [{ trace, ready: 12, orderVisible: 9, couponVisible: 11, checkout: 60 },
    { trace: { ...retryTrace(true), orderHttp: 6, resultReads: 1 }, ready: 7, orderVisible: 6, couponVisible: 3, checkout: 8 }];
  const sample = retrySummary(rows, true);
  assert.deepEqual(sample.slow, { timer: 6, http: 5, other: 1, both: 3, coupon: 6, order: 5, requested: 11, ready: 12, checkout: 60 });
  assert.equal(sample.mean.timer, 3);
  assert.equal(sample.earlier_receipts, 1);
  assert.equal(sample.receipt_reads, 2);
  assert.equal(retrySummary([], false).slow, null);
  assert.throws(() => retrySummary([{ ...rows[0], ready: 8 }], true), /retry_overlap/);
});

test('two parallel intake refusals belong to one buyer while other 429s stay separate', () => {
  const counts = { both: 0, claim_only: 0, buy_only: 0, neither: 0 };
  const marker = { 'x-mall-admission-reason': 'payment_pressure' };
  const priority = failedResponse(429, 429, marker);
  assert.equal(priority.message, 'http_429_429');
  assert.equal(priority.paymentPressure, true);
  assert.equal(failedResponse(429, 429, {}).paymentPressure, false);
  assert.equal(failedResponse(503, 503, marker).paymentPressure, false);
  assert.equal(failedResponse(200, 429, marker).paymentPressure, false);
  for (const [claim, buy] of [[true, true], [true, false], [false, true], [false, false]]) {
    recordIntakeDecision(counts, claim, buy);
  }
  assert.deepEqual(counts, { both: 1, claim_only: 1, buy_only: 1, neither: 1 });
});

test('quote context stays with the selected coupon on the same order', () => {
  const observed = { orderId: 'a', quoteContext: 'sample', totalAmount: 21 };
  const request = { orderId: 'a', userCouponId: '9' };
  assert.deepEqual(quoteRequest('a', '9', true, observed), { ...request, quoteContext: 'sample' });
  assert.deepEqual(quoteRequest('a', '9', true), request);
  assert.deepEqual(quoteRequest('a', '9', true, { ...observed, orderId: 'b' }), request);
  assert.deepEqual(quoteRequest('a', '9', true, { ...observed, quoteContext: 'x'.repeat(2049) }), request);
  assert.deepEqual(quoteRequest('a', '9', false, observed), { orderId: 'a' });
});

test('readiness attributes only the non-overlapping tail to the later confirmed response', () => {
  const rows = [{ ready: 12, couponVisible: 8, orderVisible: 10 }, { ready: 16, couponVisible: 16, orderVisible: 12 },
    { ready: 20, couponVisible: 19, orderVisible: 19 }];
  const result = readinessSplit(rows);
  assert.deepEqual(result.mean_ms, { overlap: 13, coupon_tail: 1.333, order_tail: 0.667, dispatch: 1 });
  assert.deepEqual([result.coupon_last, result.order_last, result.tied], [1, 1, 1]);
  assert.equal(result.coupon_ms.p50, 16);
  assert.equal(result.order_ms.p50, 12);
  assert.equal(readinessSplit([]), null);
  for (const orderVisible of [undefined, NaN, -1, 13]) {
    assert.throws(() => readinessSplit([{ ...rows[0], orderVisible }]), /invalid_parallel_readiness/);
  }
});

test('result failures are independent of the first failed step for a buyer', () => {
  const result = { client_result_503: 0, failures: { claim_timeout: 1 } };
  for (const code of ['http_503_503', 'http_503_invalid', 'not_forwarded', 'timeout', 'http_429_429']) {
    countResultFailure(result, 'result', code);
    countResultFailure(result, 'claim', code);
  }
  assert.deepEqual(result, { client_result_503: 3, failures: { claim_timeout: 1 } });
});

test('direct checkout is limited to three hosted loopback services', () => {
  const env = { CHECKOUT_ROUTE: 'direct', GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted',
    RUNNER_OS: 'Linux', CHECKOUT_SCALE: 'true', CHECKOUT_SECOND_STACK: 'false', CHECKOUT_GATEWAY_PORT: '23180' };
  for (const [path, destination] of [['/api/coupon/quote', 23181], ['/api/coupon/templates/7/terminate', 23181],
    ['/api/seckill/9/buy?receiptVersion=2', 23182], ['/api/orders/9/pay-confirmed', 23183],
    ['/api/orders/9/payment?awaitPosting=true', 23183]]) {
    assert.equal(pathPort(path, env, 23180), destination);
    assert.equal(pathPort(path, { CHECKOUT_ROUTE: 'gateway' }, 24180), 24180);
    assert.equal(pathPort(path, {}, 23181), 23181);
  }
  for (const key of Object.keys(env)) {
    if (key !== 'CHECKOUT_ROUTE') assert.throws(() => pathPort('/api/orders', { ...env, [key]: '' }, 23180));
  }
  for (const path of ['https://example.org', '/api/coupon/../orders', '/api/ordersX', '/api//orders', '/actuator']) {
    assert.throws(() => pathPort(path, env, 23180), /direct_path/);
  }
  assert.throws(() => pathPort('/api/orders', { ...env, CLAIM_DIRECT: 'true' }, 23180));
  assert.throws(() => pathPort('/api/orders', { CHECKOUT_ROUTE: 'other' }, 23180));
});

function mockPayment(merchantStatus, change = {}) {
  const steps = {
    quote: { availableCoupons: [{ userCouponId: '88', payAmount: '0.90', discountAmount: '0.10' }] },
    apply: { couponId: '88', payAmount: '0.90' },
    pay: { orderId: '11', paymentStatus: 'CAPTURED', merchantStatus },
    payment_lookup: { orderId: '11', refundedAmount: '0.00', reason: 'SETTLED', state: 'PAID', paidAt: 'now', capturedAmount: '0.90' },
    ...change,
  };
  return async (label, path, method, key, body) => {
    if (label === 'pay') assert.deepEqual(body, { expectedCouponId: '88', expectedPayAmount: '0.90' });
    return steps[label];
  };
}

test('a failed merchant read preserves a valid charge receipt but a missing charge response cannot create one', async () => {
  let captured = 0;
  const post = async label => {
    if (label === 'pay') return { orderId: '11', paymentStatus: 'CAPTURED', merchantStatus: 'PENDING' };
    assert.equal(label, 'payment_lookup');
    throw new Error('lookup_timeout');
  };
  await assert.rejects(payBound(post, '11', '88', () => captured++, true), /lookup_timeout/);
  assert.equal(captured, 1);
  await assert.rejects(payBound(async () => { throw new Error('pay_timeout'); },
    '11', '88', () => captured++, true), /pay_timeout/);
  assert.equal(captured, 1);
});

test('unconfirmed payment recovery only reads the original owned paid order and merchant ledger', async () => {
  const owner = { orderId: '11', userId: '510000001', status: 1, couponId: '88', payAmount: 0.9 };
  const ledger = await mockPayment('PAID')('payment_lookup');
  const input = [510000001, '11', '88'];
  const calls = [];
  const read = (user, path) => {
    calls.push([user, path]);
    return path.endsWith('/payment') ? ledger : owner;
  };
  assert.deepEqual(await recoverPayments(510000000, [input], read), { confirmed: 1, reads: 2 });
  assert.deepEqual(calls, [[510000001, '/api/orders/11'], [510000001, '/api/orders/11/payment']]);
  for (const rows of [[], [input, input], [[509999999, '11', '88']], [[510000001, '../11', '88']]]) {
    await assert.rejects(recoverPayments(510000000, rows, assert.fail), /recovery_/);
  }
  for (const change of [{ userId: '10' }, { couponId: '66' }, { status: 3 }, { payAmount: 1 }]) {
    await assert.rejects(recoverPayments(510000000, [input], () => ({ ...owner, ...change })), /wrong_page/);
  }
  await assert.rejects(recoverPayments(510000000, [input], (_, path) =>
    path.endsWith('/payment') ? { ...ledger, refundedAmount: 0.9 } : owner), /ledger/);
  for (const scale of [true, false]) {
    assert.equal(validPlan(510000000, 1, 1, scale, 'recover'), true);
    assert.equal(validPlan(510000000, 5, 20, scale, 'recover'), false);
  }
});

test('only a matching paid order and its ledger suppress the extra checkout request', async () => {
  const owner = { orderId: '11', userId: '42', status: 1, couponId: '88', payAmount: 0.90 };
  const payment = await mockPayment('PAID')('payment_lookup');
  const run = async (combined, detail) => {
    const calls = [];
    const state = { buyer: 42, combined, pause: assert.fail, sleepMs: 0 };
    await readPagePayment(async (label, path) => {
      calls.push(label);
      if (label === 'charge_list') return { records: [owner] };
      if (label === 'charge_detail') {
        assert.equal(path, '/api/orders/11?awaitPosting=true' + (combined ? '&includePayment=true' : ''));
        return detail;
      }
      if (label === 'payment_lookup') return payment;
      assert.fail(label);
    }, '11', '88', state, true);
    return calls;
  };
  assert.deepEqual(await run(true, { ...owner, payment }), ['charge_list', 'charge_detail']);
  for (const flag of [true, false]) assert.deepEqual(await run(flag, owner), ['charge_list', 'charge_detail', 'payment_lookup']);
  await assert.rejects(run(true, { ...owner, userId: '43', payment }), /wrong_page_order/);
  await assert.rejects(run(true, { ...owner, couponId: '89', payment }), /wrong_page_price/);
  await assert.rejects(run(true, { ...owner, payment: { ...payment, orderId: '22' } }), /ledger/);
});

test('a slow history refresh does not delay merchant confirmation or escape accounting', async () => {
  let release;
  const history = new Promise(resolve => { release = resolve; });
  const order = { orderId: '11', userId: '42', status: 1, couponId: '88', payAmount: 0.9 };
  const calls = [];
  const send = async label => {
    calls.push(label);
    if (label === 'charge_list') return history;
    if (label === 'charge_detail') return order;
    return mockPayment('PAID')(label);
  };
  const complete = readPagePayment(send, '11', '88', { buyer: 42, combined: false, pause: assert.fail, sleepMs: 0 }, true);
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(calls, ['charge_list', 'charge_detail', 'payment_lookup']);
  release({ records: [] });
  await assert.rejects(complete, /buyer_list/);
});

test('page mode checks the purchased order and polls pending status with the existing four read limit', async () => {
  const order = { orderId: '11', userId: '42', status: 0, totalAmount: 1 };
  await openPage(async label => label === 'open_list' ? { records: [order] } : order, '11', 42);
  await assert.rejects(openPage(async label => label === 'open_list'
    ? { records: [order, order] } : order, '11', 42), /buyer_list/);
  const waiting = { ...order, status: 3, couponId: '88', payAmount: 0.9 };
  const pauses = [];
  const send = async label => label === 'charge_list' ? { records: [waiting] } : waiting;
  await assert.rejects(readPagePayment(send, '11', '88', {
    buyer: 42, pause: async ms => pauses.push(ms), combined: true, sleepMs: 0,
  }, true), /pending_page/);
  assert.equal(pauses.length, 4);
  assert.equal(pauses.reduce((a, b) => a + b, 0), 6000);
});

test('simultaneous posting policies balance each buyer lane and never drop unconfirmed charges', () => {
  const lanes = Array.from({ length: 8 }, () => 0);
  for (let i = 0; i < 1600; i++) lanes[i % 8] += readPolicy(i) === 'signal' ? 1 : -1;
  assert.deepEqual(lanes, Array(8).fill(0));
  assert.throws(() => readPolicy(-1), /invalid_buyer_index/);
  const trials = postingTrials();
  trials.signal.launched = 2;
  trials.signal.captured = 2;
  trials.signal.reads = 2;
  trials.signal.timings.push({ ready: 0, quote: 0, apply: 0, pay: 12, postingWait: 0, postingRead: 25, other: 1, checkout: 38 });
  const result = postingSummary(trials);
  assert.equal(result.signal.launched, 2);
  assert.equal(result.signal.captured, 2);
  assert.equal(result.signal.posted, 1);
  assert.equal(result.signal.stages_ms.mean.pay, 12);
  assert.equal(result.signal.confirmation_ms.p99, 38);
  assert.equal(result.poll.confirmation_ms, null);
});

test('per-buyer policy changes only the first read and keeps receipt confirmation mandatory', async () => {
  for (const signal of [false, true]) {
    const calls = [];
    const payment = mockPayment('PENDING');
    await payBound(async (...args) => {
      calls.push(args[1]);
      return payment(...args);
    }, '11', '88', () => {}, signal);
    assert.deepEqual(calls, ['/api/orders/11/pay-confirmed?receiptVersion=2',
      '/api/orders/11/payment' + (signal ? '?awaitPosting=true' : '')]);
  }
});

test('a capture alone never completes a pending payment', async () => {
  let n = 0;
  await pay(mockPayment('PENDING'), '11', '88', () => n++);
  await assert.rejects(pay(mockPayment('PENDING', { payment_lookup: { orderId: '99' } }), '11', '88', () => n++), /ledger/);
  assert.equal(n, 2);
});

test('payment cohorts are prepared at a bounded rate with enough time before expiry', () => {
  const { preparationPace } = require('./cloud-checkout.cjs');
  const env = { CHECKOUT_BOUND_CAPTURE: 'true', CHECKOUT_ROUTE: 'gateway', CHECKOUT_SCALE: 'false',
    CHECKOUT_POSTING_PAIR: 'false', CHECKOUT_AWAIT_POSTING: 'true', CHECKOUT_CAPTURE_PERCENT: '100' };
  for (const size of [200, 800, 3200, 4000]) {
    assert.equal(preparationPace(size, 20, env), 8);
    assert.ok(size / 8 + 20 <= 540);
  }
  for (const bad of [{ CHECKOUT_POSTING_PAIR: 'true' }, { CHECKOUT_ROUTE: 'direct' },
    { CHECKOUT_SCALE: 'true' }, { CHECKOUT_CAPTURE_PERCENT: '50' }, { CHECKOUT_AWAIT_POSTING: 'false' }]) {
    assert.throws(() => preparationPace(800, 20, { ...env, ...bad }), /invalid_bound_capture/);
  }
  assert.throws(() => preparationPace(4000, 30, env), /invalid_bound_capture/);
  assert.throws(() => preparationPace(4200, 20, env), /invalid_bound_capture/);
  assert.equal(preparationPace(800, 20, {}), 5);
  assert.equal(preparationPace(800, 20, { CHECKOUT_POSTING_PAIR: 'true' }), 8);
});

test('only the combined experiment couples order notification to coupon timing', () => {
  assert.equal(deliveryPlan({}, true, 100), 'off');
  assert.equal(deliveryPlan({ CHECKOUT_DELIVERY_PAIR: 'true' }, false, 100), 'combined');
  for (const route of ['direct', 'gateway']) {
    const env = { CHECKOUT_COUPON_TRIAL: 'true', CHECKOUT_ROUTE: route, CHECKOUT_AWAIT_DELIVERY: 'true' };
    assert.equal(deliveryPlan(env, true, 100), 'coupon');
    assert.throws(() => deliveryPlan(env, false, 100));
    assert.throws(() => deliveryPlan(env, true, 50));
    assert.throws(() => deliveryPlan({ ...env, CHECKOUT_DELIVERY_PAIR: 'true' }, true, 100));
    assert.throws(() => deliveryPlan({ ...env, CHECKOUT_AWAIT_DELIVERY: 'false' }, true, 100));
  }
});

test('full notification coverage leaves the standard arm empty and preserves attempt counts', () => {
  const trials = graceTrials();
  for (let buyer = 510000000; buyer < 510000400; buyer++) {
    assert.equal(gracePolicy(buyer, 50), gracePolicy(buyer));
    const arm = trials[gracePolicy(buyer, 100)];
    arm.launched++;
    arm.lookups += buyer % 3;
  }
  const summary = graceSummary(trials);
  assert.equal(summary.standard.launched, 0);
  assert.equal(summary.standard.checkout_ms, null);
  assert.equal(summary.extended.launched, 400);
  assert.equal(summary.extended.lookups, 399);
  for (const value of [0, 1, 99, 101, NaN]) assert.throws(() => gracePolicy(10, value), /invalid_grace_coverage/);
});

test('coupon grace arms account separately for read attempts and original buyer completions', () => {
  const sample = graceTrials();
  const perLane = Array(8).fill(0);
  for (let user = 510000000; user < 510000200; user++) {
    const name = gracePolicy(user);
    const trial = sample[name];
    trial.launched++;
    if (name === 'extended') perLane[user % 8]++;
    if (user % 5 === 0) {
      trial.lookups += 2;
      trial.retried++;
    }
    trial.timings.push({ couponVisible: 50, ready: 100, quote: 10, apply: 20, pay: 12, postingWait: 0,
      postingRead: 10, other: 0, checkout: 152 });
  }
  assert.equal(graceSummary(sample).extended.paid, 100);
  assert.equal(graceSummary(sample).standard.coupon_ms.p99, 50);
  assert.equal(graceSummary(sample).standard.checkout_ms.p50, 152);
  assert.ok(perLane.every(n => n === 12 || n === 13));
  assert.equal(graceSummary(sample).extended.lookups + graceSummary(sample).standard.lookups, 80);
  assert.equal(graceSummary(sample).extended.retried + graceSummary(sample).standard.retried, 40);
  assert.throws(() => gracePolicy(-1), /invalid_buyer/);
});

test('order wait assignment crosses both coupon groups without pooling their timings', () => {
  const cells = readinessTrials();
  for (let i = 0; i < 400; i++) {
    const key = gracePolicy(510000000 + i) + '_' + readPolicy(i);
    cells[key].launched++;
  }
  for (const cell of Object.values(cells)) assert.equal(cell.launched, 100);
  cells.extended_signal.timings.push({ ready: 9, couponVisible: 5, orderVisible: 9, checkout: 16,
    quote: 1, apply: 2, pay: 3, postingWait: 0, postingRead: 1, other: 0 });
  const summary = readinessSummary(cells);
  assert.equal(summary.extended_signal.ready_ms.p99, 9);
  assert.equal(summary.extended_signal.coupon_ms.p99, 5);
  assert.equal(summary.extended_signal.order_ms.p99, 9);
  assert.equal(summary.extended_signal.checkout_ms.p99, 16);
  assert.equal(summary.standard_signal.ready_ms, null);
  assert.equal(summary.extended_poll.checkout_ms, null);
});

test('extended order waits split only the notification arm across both coupon policies', () => {
  const cells = readinessTrials(['short', 'long']);
  for (let i = 0; i < 1200; i++) {
    if (readPolicy(i) === 'signal') cells[gracePolicy(510000000 + i) + '_' + waitPolicy(510000000 + i)].launched++;
  }
  assert.equal(Object.values(cells).reduce((n, c) => n + c.launched, 0), 600);
  for (const c of Object.values(cells)) assert.ok(c.launched >= 148 && c.launched <= 152);
  assert.throws(() => waitPolicy(0));
});

test('fresh Kafka receipt uses a single awaited read without weakening order validation or retry guards', async () => {
  const accepted = { orderId: '123', state: 'KAFKA_DURABLE_ACCEPTED', protocolVersion: 'redis-kafka-durable-v1',
    partition: 3, offset: 1, allocationToken: '1:4:1' };
  const paths = [], sleeps = [];
  const send = async (operation, url) => {
    if (operation === 'buy') return accepted;
    paths.push(url);
    return paths.length === 1 ? { message: 'pending' } : { orderId: '123' };
  };
  assert.equal(await buy(send, '7', 12, 'test', true, n => sleeps.push(n)), accepted);
  assert.deepEqual(paths, ['/api/seckill/result?activityId=7&orderId=123&awaitCreation=true',
    '/api/seckill/result?activityId=7&orderId=123']);
  assert.equal(sleeps.length, 1);
  assert.ok(sleeps[0] >= 1000 && sleeps[0] < 1500);
  await assert.rejects(buy(async op => op === 'buy' ? accepted : { orderId: '99' }, '7', 12, 'test', true, assert.fail),
    /order_identity/);
  const delays = [];
  await buy(async (op, url) => {
    if (op === 'buy') return { ...accepted, state: 'PENDING_CONFIRMATION' };
    if (op === 'admission') return accepted;
    assert.ok(!url.includes('awaitCreation'));
    return { orderId: '123' };
  }, '7', 12, 'test', true, n => delays.push(n));
  assert.equal(delays.length, 2);
  assert.ok(delays[1] >= 200 && delays[1] < 350);
  const groups = creationTrials();
  groups.signal.timings.push({ ready: 40, orderVisible: 23, quote: 12, apply: 5, pay: 7,
    postingWait: 1, postingRead: 4, other: 0, checkout: 69 });
  assert.equal(creationSummary(groups).signal.order_ms.p99, 23);
  assert.equal(creationSummary(groups).poll.checkout_ms, null);
});

test('incorrect coupon and unpaid order fail before counting the transaction', async () => {
  await assert.rejects(pay(mockPayment('PAID', { apply: { couponId: '89' } }), '11', '88', assert.fail), /binding/);
  await assert.rejects(pay(mockPayment('PAID', { pay: { orderId: '11' } }), '11', '88', assert.fail), /capture_identity/);
  await assert.rejects(claim(async () => ({ claimId: '1', userCouponId: '2' }), '2', 3, 'a'), /claim_identity/);
  await assert.rejects(buy(async () => ({ orderId: '1', state: 'PROVISIONAL' }), '2', 3, 'a'), /order_receipt/);
});

test('a committed first delivery skips the receipt read and preserves the same claim id', async () => {
  const previous = process.env.CHECKOUT_AWAIT_DELIVERY;
  process.env.CHECKOUT_AWAIT_DELIVERY = 'true';
  try {
    let calls = 0;
    const coupon = await claim(async (label, path, method, key) => {
      calls++;
      assert.equal(label, 'claim');
      assert.equal(method, 'POST');
      assert.equal(key, 'original');
      assert.equal(path, '/api/coupon/claim/2/requests?receiptVersion=2&awaitDelivery=true');
      return { claimId: '11', userCouponId: '11', state: 'DELIVERED' };
    }, '2', 1, 'original');
    assert.equal(calls, 1);
    assert.equal(coupon, '11');
  } finally {
    if (previous === undefined) delete process.env.CHECKOUT_AWAIT_DELIVERY;
    else process.env.CHECKOUT_AWAIT_DELIVERY = previous;
  }
});

test('paired purchases only advance the first receipt check without increasing the retry budget', () => {
  for (const id of [510000012, 510000019, 510000201]) {
    const early = Array.from({ length: 5 }, (_, i) => claimDelay(i, id, true));
    const standard = Array.from({ length: 5 }, (_, i) => claimDelay(i, id, false));
    assert.ok(early[0] >= 400 && early[0] < 480);
    assert.equal(early[0], standard[0] - 400);
    assert.equal(early[0] + early[1], standard[0] + standard[1]);
    assert.deepEqual(early.slice(2), standard.slice(2));
  }
});

test('guarded and locked payment cohorts cover the same launch plan and preserve failed attempts', () => {
  assert.equal(captureStrategy(510000001, 50), 'guarded');
  assert.equal(captureStrategy(510000002, 50), 'locked');
  for (const percent of [0, 1, 50, 75, 100]) {
    const sample = Array.from({ length: 100 }, (_, i) => captureStrategy(510000000 + i, percent));
    assert.equal(sample.filter(v => v === 'guarded').length, percent);
  }
  assert.throws(() => captureStrategy(1, 101), /capture_group/);
  const result = captureGroups({
    guarded: { launched: 3, posted: 1, captured: 1, requests: [1, 3000] },
    locked: { launched: 0, posted: 0, captured: 0, requests: [] },
  });
  assert.equal(result.guarded.pay_ms.p99, 3000);
  assert.equal(result.guarded.attempts, 2);
  assert.equal(result.guarded.posted, 1);
  assert.equal(result.locked.pay_ms, null);
});

test('expanded input is isolated to the explicitly requested journey tier', () => {
  for (const rate of [4000, 5120, 8192]) {
    assert.equal(validPlan(511000000, rate, 60, true, 'journey'), true);
    assert.equal(validPlan(511000000, rate, 60, false, 'journey'), false);
    assert.equal(validPlan(511000000, rate, 60, true, 'bound-payment'), false);
  }
  assert.equal(validPlan(599900000, 640, 30, false, 'journey'), true);
  assert.equal(validPlan(599900000, 8192, 60, true, 'journey'), false);
  assert.equal(validPlan(510000000, 8193, 30, true, 'journey'), false);
});

test('focused checkout quotes the exact delivered coupon before binding or paying', async t => {
  const before = process.env.CHECKOUT_FOCUSED_QUOTE;
  t.after(() => {
    if (before === undefined) delete process.env.CHECKOUT_FOCUSED_QUOTE;
    else process.env.CHECKOUT_FOCUSED_QUOTE = before;
  });
  process.env.CHECKOUT_FOCUSED_QUOTE = 'true';
  const call = mockPayment('PAID');
  const order = [];
  await pay(async (label, path, method, key, body) => {
    order.push(label);
    if (label !== 'quote') return call(label, path, method, key, body);
    assert.deepEqual(body, { orderId: '11', userCouponId: '88' });
    return { ...await call(label, path, method, key, body), unavailableCoupons: [] };
  }, '11', '88', () => {});
  assert.deepEqual(order, ['quote', 'apply', 'pay']);
  await assert.rejects(pay(mockPayment('PAID'), '11', '88', assert.fail), /focused_quote/);
});

test('the withdrawal probe counts outages separately and rejects changed merchant evidence', async () => {
  let clock = 0;
  let ready = 0;
  const delay = async ms => { clock += ms; };
  const read = async () => {
    if (clock >= 500 && clock < 1500) throw new Error('network');
    return mockPayment('PAID')('payment_lookup');
  };
  const result = await readDuringWithdrawal('11', read, () => clock, delay, () => ready++);
  assert.equal(ready, 1);
  assert.equal(result.max_success_gap_ms, 1250);
  assert.equal(result.seen, 116);
  assert.equal(result.failures.network, 4);
  assert.equal(result.consecutive, 115);
  assert.equal(validPlan(511000000, 1, 1, false, 'observe'), true);
  assert.equal(validPlan(511000000, 1, 1, true, 'observe'), false);
  assert.equal(validPlan(511000000, 5, 20, false, 'observe'), false);
  await assert.rejects(readDuringWithdrawal('22', read, () => clock, delay, assert.fail), /ledger/);
  await assert.rejects(readDuringWithdrawal('11', async () => null, () => clock, delay, assert.fail), /ledger/);
  await assert.rejects(readDuringWithdrawal('11', async () => {
    if (clock > 30000) throw new Error('http_401_401');
    return read();
  }, () => clock, delay, () => {}), /http_401/);
});

test('the optional first status read still requires an owned paid ledger and never submits a second charge', async t => {
  const before = process.env.CHECKOUT_AWAIT_POSTING;
  t.after(() => {
    if (before === undefined) delete process.env.CHECKOUT_AWAIT_POSTING;
    else process.env.CHECKOUT_AWAIT_POSTING = before;
  });
  process.env.CHECKOUT_AWAIT_POSTING = 'true';
  const requests = [];
  let captured = 0;
  const send = mockPayment('PENDING');
  await payBound(async (label, path, method, key, body) => {
    requests.push([label, path]);
    if (requests.length === 2) return null;
    return send(label, path, method, key, body);
  }, '11', '88', () => captured++);
  assert.equal(captured, 1);
  assert.deepEqual(requests, [
    ['pay', '/api/orders/11/pay-confirmed?receiptVersion=2'],
    ['payment_lookup', '/api/orders/11/payment?awaitPosting=true'],
    ['payment_lookup', '/api/orders/11/payment'],
  ]);
  await assert.rejects(payBound(mockPayment('PENDING', { payment_lookup: { orderId: '22' } }),
    '11', '88', () => {}), /ledger/);
});

test('latency uses observed samples', () => {
  assert.deepEqual(distribution([4, 1, 3, 2]), { count: 4, p50: 2, p95: 4, p99: 4 });
});

test('isolated payment posts once and reads only the merchant status', async () => {
  const calls = [];
  const mock = mockPayment('PENDING');
  const send = (...args) => {
    calls.push(args[0]);
    return mock(...args);
  };
  await payBound(send, '11', '88', () => calls.push('captured'));
  assert.deepEqual(calls, ['pay', 'captured', 'payment_lookup']);
});

test('the measurement does not reuse buyers, orders or coupons', () => {
  const first = [100, '9', '10', 0, '16', '2:1:1'];
  const second = [101, '11', '12', 0, '17', '2:2:1'];
  validateCohort([first, second], 100, 2);
  assert.throws(() => validateCohort([first], 100, 2), /missing_orders/);
  for (const field of [0, 1, 2]) {
    const duplicate = second.slice();
    duplicate[field] = first[field];
    assert.throws(() => validateCohort([first, duplicate], 100, 2), /invalid_orders/);
  }
});

test('tail decomposition uses the same orders instead of adding separate percentiles', () => {
  const row = { ready: 0, quote: 0, apply: 0, pay: 0, postingWait: 0, postingRead: 0, other: 0, checkout: 0 };
  const samples = [{ ...row, ready: 800, pay: 10, checkout: 810 }, { ...row, pay: 500, checkout: 500 }];
  const result = stageShares(samples);
  assert.equal(result.mean.pay, 255);
  assert.equal(result.slowest_one_percent_mean.pay, 10);
  assert.equal(result.slowest_one_percent_mean.checkout, 810);
  assert.equal(stageShares([]), null);
});

test('green intent remains balanced over complete hundreds', () => {
  const { greenSelection } = require('./cloud-checkout.cjs');
  for (const n of [0, 1, 10, 30, 100]) {
    assert.equal(Array.from({ length: 200 }, (_, i) => greenSelection(i + 17, 17, n)).filter(Boolean).length, n * 2);
  }
  assert.throws(() => greenSelection(1, 1, 90));
});

test('pending green request uses the previously confirmed order and exact claim key once', async () => {
  const { claim } = require('./cloud-checkout.cjs');
  const pending = { claimId: '11', userCouponId: '11', state: 'PENDING' };
  for (const outcome of ['DELIVERED', 'PENDING', 'LIMITED', 'BUSY', 'WRONG']) {
    const labels = [];
    const green = { ready: Promise.resolve('55') };
    const send = async (label, path, method, key) => {
      assert.equal(key, 'original');
      labels.push(label);
      if (label === 'claim') return pending;
      if (label === 'receipt') return { ...pending, state: 'DELIVERED' };
      assert.equal(path, '/api/coupon/claim/7/expedite?orderId=55&preferReceipt=true');
      assert.equal(method, 'POST');
      if (outcome === 'LIMITED') throw new Error('expedite_http_429_429');
      if (outcome === 'BUSY') throw new Error('expedite_http_200_429');
      if (outcome === 'WRONG') return { ...pending, claimId: '13' };
      return { ...pending, state: outcome };
    };
    const response = claim(send, '7', 1, 'original', null, async () => {}, green);
    if (outcome === 'WRONG') await assert.rejects(response, /expedite_identity/);
    else assert.equal(await response, '11');
    assert.equal(labels.join(','), ['LIMITED', 'BUSY', 'PENDING'].includes(outcome) ? 'claim,expedite,receipt' : 'claim,expedite');
  }
});

test('already delivered and unavailable orders never accelerate', async () => {
  const { claim } = require('./cloud-checkout.cjs');
  for (const state of ['DELIVERED', 'PENDING']) {
    const send = async label => {
      assert.notEqual(label, 'expedite');
      return { claimId: '11', userCouponId: '11', state: label === 'claim' ? state : 'DELIVERED' };
    };
    assert.equal(await claim(send, '7', 1, 'original', null, async () => {}, { ready: Promise.resolve(null) }), '11');
  }
});

test('explicit fast order recheck reuses awaitCreation once with bounded jitter only when waitForCreation is enabled', async t => {
  const before = process.env.CHECKOUT_FAST_ORDER_RECHECK;
  t.after(() => {
    if (before === undefined) delete process.env.CHECKOUT_FAST_ORDER_RECHECK;
    else process.env.CHECKOUT_FAST_ORDER_RECHECK = before;
  });
  const accepted = { orderId: '345', state: 'KAFKA_DURABLE_ACCEPTED', protocolVersion: 'redis-kafka-durable-v1',
    partition: 1, offset: 11, allocationToken: '1:1:1' };

  process.env.CHECKOUT_FAST_ORDER_RECHECK = 'true';
  const paths = [];
  const sleeps = [];
  let buys = 0;
  const confirmed = await buy(async (op, url) => {
    if (op === 'buy') { buys++; return accepted; }
    paths.push(url);
    return paths.length < 3 ? { message: 'pending' } : { orderId: '345' };
  }, '5', 120, 'entry', true, async ms => sleeps.push(ms));
  assert.equal(confirmed, accepted);
  assert.equal(buys, 1);
  assert.deepEqual(paths, [
    '/api/seckill/result?activityId=5&orderId=345&awaitCreation=true',
    '/api/seckill/result?activityId=5&orderId=345&awaitCreation=true',
    '/api/seckill/result?activityId=5&orderId=345',
  ]);
  assert.equal(sleeps.length, 2);
  assert.ok(sleeps[0] >= 100 && sleeps[0] < 250);
  assert.ok(sleeps[1] >= 2000 && sleeps[1] < 2500);

  const exhaustedPaths = [];
  const exhaustedSleeps = [];
  let exhaustedBuys = 0;
  await assert.rejects(buy(async (op, url) => {
    if (op === 'buy') { exhaustedBuys++; return accepted; }
    exhaustedPaths.push(url);
    return { message: 'pending' };
  }, '5', 121, 'cap', true, async ms => exhaustedSleeps.push(ms)), /order_incomplete/);
  assert.equal(exhaustedBuys, 1);
  assert.equal(exhaustedPaths.length, 14);
  assert.equal(exhaustedPaths.filter(u => u.includes('awaitCreation=true')).length, 2);
  assert.equal(exhaustedSleeps.length, 13);
  assert.ok(exhaustedSleeps[0] >= 100 && exhaustedSleeps[0] < 250);
  assert.ok(exhaustedSleeps[1] >= 2000 && exhaustedSleeps[1] < 2500);
  assert.ok(exhaustedSleeps[2] >= 4000 && exhaustedSleeps[2] < 4500);
  assert.ok(exhaustedSleeps[3] >= 5000 && exhaustedSleeps[3] < 5500);

  for (const invalid of [{ unknown: true }, { orderStatus: 0 }, [], false]) {
    const fallbackPaths = [];
    const fallbackSleeps = [];
    await buy(async (op, url) => {
      if (op === 'buy') return accepted;
      fallbackPaths.push(url);
      return fallbackPaths.length === 1 ? invalid : { orderId: '345' };
    }, '5', 122, 'invalid', true, async ms => fallbackSleeps.push(ms));
    assert.deepEqual(fallbackPaths, [
      '/api/seckill/result?activityId=5&orderId=345&awaitCreation=true',
      '/api/seckill/result?activityId=5&orderId=345',
    ]);
    assert.equal(fallbackSleeps.length, 1);
    assert.ok(fallbackSleeps[0] >= 1000 && fallbackSleeps[0] < 1500);
  }

  await assert.rejects(buy(async op => op === 'buy' ? accepted : { orderId: '999' },
    '5', 123, 'mismatch', true, assert.fail), /order_identity/);

  const noWaitPaths = [];
  const noWaitSleeps = [];
  await buy(async (op, url) => {
    if (op === 'buy') return accepted;
    noWaitPaths.push(url);
    return noWaitPaths.length === 1 ? { message: 'pending' } : { orderId: '345' };
  }, '5', 124, 'nowait', false, async ms => noWaitSleeps.push(ms));
  assert.deepEqual(noWaitPaths, [
    '/api/seckill/result?activityId=5&orderId=345',
    '/api/seckill/result?activityId=5&orderId=345',
  ]);
  assert.equal(noWaitSleeps.length, 2);
  assert.ok(noWaitSleeps[0] >= 200 && noWaitSleeps[0] < 350);
  assert.ok(noWaitSleeps[1] >= 1000 && noWaitSleeps[1] < 1500);

  const recoveredPaths = [];
  const recoveredSleeps = [];
  await buy(async (op, url) => {
    if (op === 'buy') return { ...accepted, state: 'PENDING_CONFIRMATION' };
    if (op === 'admission') return accepted;
    recoveredPaths.push(url);
    return recoveredPaths.length === 1 ? { message: 'pending' } : { orderId: '345' };
  }, '5', 125, 'recover', true, async ms => recoveredSleeps.push(ms));
  assert.deepEqual(recoveredPaths, [
    '/api/seckill/result?activityId=5&orderId=345',
    '/api/seckill/result?activityId=5&orderId=345',
  ]);
  assert.equal(recoveredSleeps.length, 3);
  assert.ok(recoveredSleeps[1] >= 200 && recoveredSleeps[1] < 350);
  assert.ok(recoveredSleeps[2] >= 1000 && recoveredSleeps[2] < 1500);

  for (let user = 1; user <= 64; user++) {
    const seed = user * 31 + 19;
    const fast = orderRetryDelay(0, seed, true, false);
    const second = orderRetryDelay(1, seed, true, false);
    assert.ok(fast >= 100 && fast < 250);
    assert.ok(second >= 2000 && second < 2500);
  }
});
