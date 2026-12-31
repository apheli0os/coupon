const { test } = require('node:test');
const assert = require('node:assert/strict');
const { postPath, scope, cohort, traffic, delivered, probe, runSession } = require('./cloud-direct-wallet.cjs');
const { drive } = require('./cloud-claims.cjs');

const receipt = (id = '501', state = 'DELIVERED') => ({ state, claimId: id, userCouponId: id });
const pending = () => receipt('501', 'PENDING');
const noWait = async () => {};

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
  }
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
  const send = async (...args) => {
    calls.push(args.slice(0, 4));
    args[5](calls.length === 2 ? {} : { 'x-ratelimit-remaining': '0' });
    if (calls.length === 1) time += 980;
    return calls.length === 3 ? receipt() : pending();
  };
  const result = await delivered('42', 'issue-1', 'buyer', undefined, 'async', stats, send, async n => { time += n; });
  assert.deepEqual(result, receipt());
  assert.deepEqual(calls, [
    ['buyer', '/api/coupon/claim/42/requests?receiptVersion=2&awaitDelivery=true', 'POST', 'issue-1'],
    ['buyer', '/api/coupon/claim/42/receipt?receiptVersion=2', 'GET', 'issue-1'],
    ['buyer', '/api/coupon/claim/42/receipt?receiptVersion=2', 'GET', 'issue-1']
  ]);
  assert.deepEqual(stats.counts, { http_bins: [1, 2], post_bins: [1, 0], poll_bins: [0, 2], polls: 2, pending: 1, http_calls: 3, quota_headers: 2 });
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
