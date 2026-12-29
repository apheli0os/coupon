const test = require('node:test');
const assert = require('node:assert/strict');
const { drive, receiptId, validate, prepareBuyers, parkBeforeDeadline, cohorts, sessionEndpoint, checkRevocations, cohortStride } = require('./cloud-claims.cjs');

const accepted = user => ({ claimId: String(user), userCouponId: String(user), state: 'PENDING' });
const first = 800000000;

test('mixed claim checks and retries after logout use the very same credentials and request keys', async () => {
  const revoked = new Set();
  const calls = [];
  const tokens = new Map();
  const sign = i => {
    assert.ok(!tokens.has(i));
    tokens.set(i, { id: i });
    return tokens.get(i);
  };
  const send = async (token, path, method, key) => {
    assert.equal(tokens.get(token.id), token);
    assert.equal(method, 'POST');
    if (path === '/api/auth/logout') {
      revoked.add(token);
      return;
    }
    assert.equal(key, 'issue-' + token.id);
    assert.equal(path, '/api/coupon/claim/88/requests?receiptVersion=2');
    calls.push(token.id);
    if (revoked.has(token)) throw new Error('http_401_401');
    return accepted(token.id);
  };
  const sample = await checkRevocations(first, '88', sign, send);
  assert.equal(calls.length, 24);
  assert.equal(revoked.size, 16);
  assert.deepEqual(sample.claims, Array.from({ length: 16 }, (_, i) => [0, 3].includes(i % 4) ? String(first + i) : null));
  for (const status of ['timeout', 'http_500_500', 'http_429_429']) {
    await assert.rejects(checkRevocations(first, '88', i => i, async (token, path) => {
      if (path.endsWith('logout')) return;
      if (token % 4 === 1 || token % 4 === 2) throw new Error(status);
      return accepted(token);
    }), /unexpected_revocation_response/);
  }
  await assert.rejects(checkRevocations(first, '88', i => i, async token => accepted(token)), /revoked_claim_accepted/);
});

test('a continuous session only uses the fixed local port for its own stack', () => {
  assert.ok(sessionEndpoint('false', '23180', 23181));
  assert.ok(sessionEndpoint('true', '24180', 24181));
  for (const args of [['false', '23180', 24181], ['true', '24180', 23181], ['true', '23180', 23181],
    ['true', '24180', 24180], ['yes', '24180', 24181], ['false', '23181', 23182]]) {
    assert.equal(sessionEndpoint(...args), false);
  }
});

test('the persistent direct driver drains each cohort and never reuses a buyer range', async () => {
  const trace = [];
  const run = async (start, rate, seconds) => {
    trace.push([start, rate, seconds]);
    return { writes: {} };
  };
  await cohorts(['800000000 10 60', '800300000 100 30'], run, async result => {
    trace.push(result.writes.cohort);
    assert.equal(result.writes.idle_before, 0);
  });
  assert.deepEqual(trace, [[800000000, 10, 60], 0, [800300000, 100, 30], 1]);
  for (const lines of [['800000000 10 60', '800000000 100 30'], ['800000000 9000 60'],
    ['800000000 100 30 extra'], ['800300000 100 30'], ['-1 100 30']]) {
    await assert.rejects(cohorts(lines, run, async () => {}), /cohort/);
  }
  const many = Array.from({ length: 17 }, (_, index) => String(first + index * cohortStride) + ' 10 60');
  await assert.rejects(cohorts(many, run, async () => {}), /cohort/);
});

test('the session entry point is unavailable outside a hosted direct run', () => {
  const cli = require('node:child_process').spawnSync(process.execPath, ['cloud-claims.cjs', '--session'],
    { cwd: __dirname, env: {}, encoding: 'utf8', input: '800000000 10 60\n' });
  assert.notEqual(cli.status, 0);
  assert.match(cli.stderr, /invalid_session/);
});

test('only fixed cohorts with bounded arrivals are allowed', () => {
  assert.doesNotThrow(() => validate(first, 1000, 60));
  for (const invalid of [[0, 25, 30], [first, 2500, 30], [first, 10, 90]]) {
    assert.throws(() => validate(...invalid));
  }
  assert.throws(() => receiptId({ ...accepted(first), userCouponId: '123' }));
  assert.throws(() => receiptId({ ...accepted(first), state: 'OTHER' }));
});

test('identity setup signs each buyer once without submitting any requests', () => {
  const signed = [];
  const take = prepareBuyers(first, 10, 15, user => {
    signed.push(user);
    return 'identity-' + user;
  });
  assert.equal(signed.length, 150);
  assert.equal(new Set(signed).size, 150);
  assert.equal(take(first + 149), 'identity-' + (first + 149));
  assert.equal(take(first), 'identity-' + first);
  for (const invalid of [first, first - 1, first + 150, first + 2.5]) {
    assert.throws(() => take(invalid), /unexpected_buyer/);
  }
  assert.throws(() => prepareBuyers(first, 4001, 30, () => 'unused'), /invalid_cohort/);
});

test('independent arrivals use one key per buyer and no polling or payment', async () => {
  let clock = 0;
  const row = await drive(first, 10, 15, '123', async (buyer, path, key) => {
    assert.equal(key, 'issue-' + buyer);
    assert.equal(path, '/api/coupon/claim/123/requests?receiptVersion=2');
    return accepted(buyer);
  }, () => clock, async delta => { clock += delta; });
  assert.equal(row.stop, '');
  assert.equal(row.first_error, null);
  assert.equal(row.samples.length, 150);
  assert.deepEqual(row.samples.map(s => s[1]), Array.from({length: 150}, (_, i) => 100 * i));
  assert.equal(new Set(row.samples.map(s => s[3])).size, 150);
});

test('driver starvation and rejected requests stop further arrivals', async () => {
  let clock = 0;
  const starved = await drive(first, 25, 30, '123', async user => accepted(user), () => clock, async () => { clock += 180; });
  assert.equal(starved.stop, 'scheduler');
  clock = 0;
  const rejected = await drive(first, 25, 30, '123', async () => { throw new Error('not_forwarded'); },
    () => clock, async delta => { clock += delta; });
  assert.equal(rejected.stop, 'request_failed');
  assert.equal(rejected.first_error.reason, 'not_forwarded');
  assert.ok(rejected.first_error.client_pending > 0);
  assert.ok(rejected.first_error.sent_10ms <= rejected.first_error.sent_100ms);
  assert.ok(rejected.samples.length < 750);
  assert.equal(rejected.failures.not_forwarded, rejected.samples.length);
  assert.ok(rejected.samples.every(s => s[3] === null));
});

test('transport failures preserve only bounded phase labels and stop issuance', async () => {
  const { transportError } = require('./cloud-checkout.cjs');
  const socket = { connecting: true };
  assert.equal(transportError({}, 'timeout', false).phase, 'no_socket');
  assert.equal(transportError({ socket }, 'network', false).phase, 'connecting');
  assert.equal(transportError({ socket: {} }, 'network', false).phase, 'writing');
  assert.equal(transportError({ writableFinished: true }, 'read_error', true).phase, 'response_started');
  let clock = 0;
  const counters = await drive(first, 25, 30, '123', async () => {
    throw transportError({ writableFinished: true, reusedSocket: true }, 'timeout', false);
  }, () => clock, async delta => { clock += delta; });
  assert.equal(counters.stop, 'request_failed');
  assert.deepEqual(counters.transport, { 'timeout.flushed.reused': counters.failures.timeout });
  assert.ok(counters.samples.length < 750);
});

test('intermediate claim probes retain non-overlapping cohort limits', () => {
  for (const rate of [1100, 1200, 1400, 1600]) {
    assert.doesNotThrow(() => validate(first, rate, 60));
    assert.ok(rate * 60 < 100000);
  }
  assert.throws(() => validate(first, 1601, 30));
});

test('submillisecond tail parking holds the original absolute deadline', () => {
  const parks = [];
  for (const remaining of [-2, 0, 0.1, 0.15, 0.5, 2, 3, 10]) {
    parkBeforeDeadline(remaining, () => 0, ms => parks.push(ms));
  }
  assert.deepEqual(parks, [0.35, 1.85]);
});

test('the last fractional millisecond arrival stays within the original window', async () => {
  let clock = 0;
  let yields = 0;
  const result = await drive(first, 1100, 15, '123', async user => accepted(user), () => clock,
    async delay => { clock += Math.max(1, delay); },
    async () => { clock += 0.125; yields++; });
  assert.equal(result.stop, '');
  assert.ok(yields > 0 && yields < 100);
  assert.equal(result.samples.length, 16500);
  assert.ok(result.samples.every((sample, i) => sample[1] >= i * 1000 / 1100 && sample[1] < 15000));
});

test('boundary yields receive the original absolute deadline without advancing a buyer', async () => {
  let clock = 123;
  const deadlines = [];
  const result = await drive(first, 1000, 15, '123', async user => accepted(user), () => clock,
    async delay => { clock += delay; }, async due => {
      assert.ok(due > clock);
      deadlines.push(due);
      clock = due;
    });
  assert.equal(result.samples.length, 15000);
  assert.equal(result.stop, '');
  assert.equal(deadlines.at(-1), 15122);
  assert.ok(result.samples.every((sample, i) => sample[1] === i));
});

test('an actual scheduling overrun never launches a late final buyer', async () => {
  let clock = 0;
  const result = await drive(first, 400, 15, '123', async user => accepted(user), () => clock,
    async delay => { clock += delay; }, async () => { clock = 15000; });
  assert.equal(result.stop, 'scheduler');
  assert.equal(result.stop_at.reason, 'window_end');
  assert.equal(result.stop_at.remaining, 6000 - result.samples.length);
  assert.ok(result.stop_at.remaining > 0);
  assert.equal(result.stop_at.observed_ms, 15000);
  assert.ok(result.samples.every(sample => sample[1] < 15000));
});

test('tight tail scheduling records the final socket handoff and preserves absolute launch times', async () => {
  for (const mode of ['tick', 'loop']) {
    let clock = 430;
    let calls = 0;
    const result = await drive(first, 2000, 15, '123', async (buyer, path, key, flush) => {
      flush(buyer % 2 === 0);
      return accepted(buyer);
    }, () => clock, async delta => { clock += delta; }, async (deadline, precise) => {
      assert.equal(precise, mode === 'tick');
      assert.ok(deadline > clock && deadline >= 15420);
      clock = deadline;
      calls++;
    }, true, mode);
    assert.ok(calls > 0);
    assert.equal(result.stop, '');
    assert.equal(result.writes.observed, 30000);
    assert.equal(result.writes.connections.fresh.count, 15000);
    assert.equal(result.writes.connections.reused.count, 15000);
    assert.equal(result.writes.connections.fresh.max_write_us, 0);
    assert.equal(result.writes.connections.fresh.total_write_us, 0);
    assert.equal(result.writes.connections.reused.total_write_us, 0);
    assert.equal(result.writes.early, 0);
    assert.equal(result.writes.past_end, 0);
    assert.equal(result.writes.end_margin_us, 500);
    assert.equal(result.writes.tail.length, 20);
    assert.deepEqual(result.writes.tail.at(-1), [500, 500, 500, 0]);
    assert.ok(result.samples.every((s, index) => s[1] >= index * 0.5 && s[1] < 15000));
  }
});

test('new connections at the end of a window get a poll turn without moving the deadlines', async () => {
  for (const idle of [0, 30]) {
    let clock = 0;
    const waiting = [];
    const requested = [];
    const result = await drive(first, 1000, 15, '123', async (user, path, key, written) => {
      if (clock >= 14990 && clock < 14999 && idle === 0) waiting.push(written);
      else written(true);
      return accepted(user);
    }, () => clock, async ms => { clock += ms; }, async (due, precise, poll) => {
      assert.ok(precise && due > clock);
      if (poll) waiting.splice(0).forEach(notify => notify(false));
      requested.push(poll);
      clock = due;
    }, true, 'tick', () => idle);
    assert.equal(result.stop, '');
    assert.ok(requested.length > 0);
    assert.equal(requested.every(v => v === (idle === 0)), true);
    assert.equal(result.writes.boundary.polls, idle ? 0 : requested.length);
    assert.equal(result.writes.observed, 15000);
    assert.equal(result.writes.past_end, 0);
    assert.equal(result.writes.early, 0);
    assert.equal(result.samples.at(-1)[1], 14999);
  }
});

test('queued socket handoffs get a turn before polling unrelated responses', async () => {
  for (const stalled of [false, true]) {
    let clock = 0;
    const waiting = [];
    const row = await drive(first, 1000, 15, '123', async (user, path, key, written) => {
      if (clock < 14990 || clock >= 14999) written(true);
      else if (stalled) waiting.push(written);
      else process.nextTick(written, true);
      return accepted(user);
    }, () => clock, async ms => { clock += ms; }, async (due, precise, poll) => {
      assert.equal(precise, true);
      if (poll) waiting.splice(0).forEach(done => done(true));
      clock = due;
    }, true, 'tick', () => 32);
    const b = row.writes.boundary;
    assert.ok(b.flushTurns > 0);
    assert.equal(b.flushed, stalled ? 0 : b.flushTurns);
    assert.equal(b.polls, stalled ? b.flushTurns : 0);
    assert.equal(row.writes.observed, 15000);
    assert.equal(row.writes.early + row.writes.past_end, 0);
    assert.equal(row.samples.at(-1)[1], 14999);
    assert.equal(row.stop, '');
  }
});

test('an on-time call with a late socket write never qualifies', async () => {
  let clock = 0;
  const result = await drive(first, 10, 15, '123', async (buyer, path, key, flush) => {
    if (buyer === first + 149) clock = 15000;
    flush();
    return accepted(buyer);
  }, () => clock, async delta => { clock += delta; }, undefined, true, 'tick');
  assert.equal(result.stop, 'scheduler');
  assert.equal(result.writes.observed, 150);
  assert.deepEqual(result.stop_at, { reason: 'late_write', remaining: 0, past_end: 1 });
  assert.equal(result.samples.at(-1)[1], 14900);
  await assert.rejects(drive(first, 10, 15, '123', async buyer => accepted(buyer),
    () => clock, async delta => { clock += delta; }, undefined, true, 'loop'), /incomplete_write_timing/);
  await assert.rejects(drive(first, 10, 15, '123', async buyer => accepted(buyer),
    undefined, undefined, undefined, false, 'tick'), /invalid_pacing/);
});

test('only the wide claim experiment can use the high rates with disjoint cohorts', () => {
  for (const rate of [2000, 2250, 2500, 3000, 4000]) {
    assert.throws(() => validate(first, rate, 60));
    assert.doesNotThrow(() => validate(first, rate, 60, true));
    assert.ok(rate * 60 < cohortStride);
  }
  assert.throws(() => validate(first, 3001, 30, true));
  assert.throws(() => validate(first, 4001, 30, true));
  assert.ok(first + 16 * cohortStride < 809000000);
});

test('paired connections balance both inventory buckets within each eight arrivals', async () => {
  const { assignedPool, connectionTrial } = require('./cloud-claims.cjs');
  for (let start = 0; start < 1536; start += 8) {
    const counts = [0, 0, 0, 0];
    for (let n = start; n < start + 8; n++) counts[assignedPool(n) * 2 + n % 2]++;
    assert.deepEqual(counts, [2, 2, 2, 2]);
  }
  await assert.rejects(connectionTrial(), /unexpected_burst_host/);
});

test('the short burst is separate from the sustained cohorts', async () => {
  const run = async () => ({ writes: {} });
  const publish = async () => {};
  assert.throws(() => validate(first, 10000, 15));
  for (const seconds of [30, 60]) assert.throws(() => validate(first, 10000, seconds, true));
  await assert.rejects(cohorts(['800000000 10000 15'], run, publish));
  const ramp = [100, 200, 400, 600, 1000].map((rate, i) => [first + (i + 1) * cohortStride, rate, 30].join(' '));
  await cohorts(['800000000 10 60', ...ramp, '801800000 10000 15'], run, publish);
  assert.ok(10000 * 15 < cohortStride);
});

test('ten templates each receive both quota buckets at the same total arrival rate', async () => {
  let clock = 0;
  const assignments = new Map();
  const ids = Array.from({ length: 10 }, (_, i) => String(i + 1));
  const send = async (user, path, key, write) => {
    write(true);
    assert.equal(key, 'issue-' + user);
    const template = String(1 + Math.floor((user - first) / 2) % 10);
    assert.equal(path, '/api/coupon/claim/' + template + '/requests?receiptVersion=2');
    if (!assignments.has(template)) assignments.set(template, [0, 0]);
    assignments.get(template)[user % 2]++;
    return accepted(user);
  };
  const sample = await drive(first, 100, 30, ids, send, () => clock,
    async ms => { clock += ms; }, async due => { clock = due; }, true, 'tick');
  assert.equal(sample.samples.length, 3000);
  assert.equal(assignments.size, 10);
  for (const counts of assignments.values()) assert.deepEqual(counts, [150, 150]);
  await assert.rejects(drive(first, 100, 30, ids, send), /invalid_template/);
  await assert.rejects(drive(first, 100, 30, Array(10).fill('1'), send), /invalid_template/);
});

test('the wider client refuses a 1537th outstanding claim and drains the rest', async () => {
  let clock = 0;
  let release;
  const barrier = new Promise(resolve => { release = resolve; });
  const row = await drive(first, 3000, 15, '123', async user => {
    if (user === first + 1535) setImmediate(release);
    await barrier;
    return accepted(user);
  }, () => clock, async delta => { clock += delta; }, undefined, true);
  assert.equal(row.stop, 'inflight');
  assert.equal(row.peak, 1536);
  assert.equal(row.client_limit, 1536);
  assert.equal(row.samples.length, 1536);
  assert.ok(row.samples.every(sample => sample[3] === String(sample[0])));
});

test('direct traffic is restricted to the coupon loopback port on the hosted capacity runner', () => {
  const { execFileSync } = require('node:child_process');
  function selected(extra) {
    return Number(execFileSync(process.execPath, ['-e', "console.log(require('./cloud-checkout.cjs').port)"],
      { cwd: __dirname, env: { ...process.env, CLAIM_DIRECT: 'true', GITHUB_ACTIONS: 'true', CLAIM_CAPACITY_RUN: 'true',
        CHECKOUT_SECOND_STACK: 'false', RUNNER_ENVIRONMENT: 'github-hosted', ...extra } }));
  }
  assert.equal(selected({}), 23181);
  assert.equal(selected({ CHECKOUT_SECOND_STACK: 'true' }), 24181);
  assert.equal(selected({ RUNNER_ENVIRONMENT: 'self-hosted' }), 23180);
  assert.equal(selected({ CLAIM_DIRECT: 'false' }), 23180);
  assert.equal(selected({ CLAIM_CAPACITY_RUN: 'false' }), 23180);
});

test('arrival samples preserve buyer keys and response times across reversed completion', async () => {
  let clock = 0;
  let respond;
  const send = user => {
    if (user === first) return new Promise(resolve => { respond = resolve; });
    if (user === first + 3) respond(accepted(first));
    return Promise.resolve(accepted(user));
  };
  const row = await drive(first, 10, 15, '123', send, () => clock, async d => { clock += d; });
  assert.equal(row.samples.length, 150);
  assert.ok(row.samples[0][2] > row.samples[1][2]);
  assert.ok(row.samples.every(([user, timestamp, end, coupon], i) =>
    user === first + i && end >= timestamp && coupon === accepted(user).claimId));
});

test('the same issuer cohort sizes receive a balanced cold and preconnected sequence', async () => {
  const { preloadCount, preloadedPool } = require('./cloud-claims.cjs');
  const start = i => 800000000 + i * cohortStride;
  assert.equal(preloadCount(start(0), 10, 60), null);
  assert.equal(preloadCount(start(1), 400, 30), null);
  assert.deepEqual([2, 3, 4, 5].map(i => preloadCount(start(i), 1600, 30)), [0, 256, 256, 0]);
  assert.throws(() => preloadCount(start(2), 2000, 30));
  assert.throws(() => preloadCount(start(3) + 1, 1600, 30));
  assert.throws(() => preloadCount(start(6), 1600, 30));
  await assert.rejects(preloadedPool(257), /unexpected_pool_host/);
});

test('only the isolated preload ladder can opt into a new pool on sustained tiers', () => {
  const { reserveForStage } = require('./cloud-claims.cjs');
  const env = { CLAIM_PRELOAD_LADDER: 'true' };
  assert.equal(reserveForStage(first, 400, 30, env), null);
  assert.equal(reserveForStage(first, 2000, 60, {}), null);
  assert.equal(reserveForStage(first + cohortStride * 9, 3000, 60, env), 256);
  assert.throws(() => reserveForStage(first, 10000, 15, env));
  assert.throws(() => reserveForStage(first, 1600, 30, { ...env, CLAIM_PRELOAD_PAIR: 'true' }));
});
