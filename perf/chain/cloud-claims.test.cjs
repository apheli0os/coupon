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

test('connection turnover tracks each socket once and splits new and reused write latency', () => {
  const { connectionTrace } = require('./cloud-claims.cjs');
  const trace = connectionTrace(102);
  const socket = {};
  trace.record(socket, false, 3500);
  for (let micros = 100; micros > 0; micros--) trace.record(socket, true, micros);
  trace.record({}, false, 2000);
  for (const connection of ['close', 'keep-alive, CLOSE', 'keep-alive', 'disclose', undefined]) {
    trace.response({ connection });
  }
  assert.deepEqual(trace.snapshot(), { sockets: 2, max_writes_per_socket: 101, missing_socket: 0, replies: 5,
    close_headers: 2, fresh_p99_us: 3500, reused_p99_us: 99 });
  const next = connectionTrace(2);
  next.record(socket, true, 23);
  next.record(null, true, 25);
  assert.deepEqual(next.snapshot(), { sockets: 1, max_writes_per_socket: 1, missing_socket: 1, replies: 0,
    close_headers: 0, fresh_p99_us: null, reused_p99_us: 25 });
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

test('paged buyer storage preserves variable-length ASCII tokens once across page boundaries', () => {
  const original = user => 'h.' + 'A'.repeat(user === first ? 65532 : user === first + 1 ? 65537 : user % 13)
    + '.s-' + user;
  let signed = 0;
  const take = prepareBuyers(first, 10, 15, user => {
    assert.equal(user, first + signed++);
    return original(user);
  }, 'buffer');
  assert.equal(signed, 150);
  for (const buyer of [first - 1, first + 150, first + 2.5, NaN, String(first)]) {
    assert.throws(() => take(buyer), /unexpected_buyer/);
  }
  for (let i = 0; i < 150; i++) {
    const user = first + (i * 37) % 150;
    assert.ok(take(user) === original(user));
    assert.throws(() => take(user), /unexpected_buyer/);
  }
  assert.equal(signed, 150);
  for (const token of [null, '', 'private-非ASCII', 'private-\n']) {
    assert.throws(() => prepareBuyers(first, 10, 15, () => token, 'buffer'), { message: 'invalid_buyer_token' });
  }
  assert.throws(() => prepareBuyers(first, 10, 15, original, 'other'), /invalid_buyer_storage/);
});

test('buffered claims keep every independently signed JWT and its original expiry', t => {
  const { credential } = require('./cloud-checkout.cjs');
  const old = process.env.JWT_SECRET;
  process.env.JWT_SECRET = require('node:crypto').randomBytes(32).toString('hex');
  t.after(() => {
    if (old === undefined) delete process.env.JWT_SECRET;
    else process.env.JWT_SECRET = old;
  });
  let clock = 1800000000000;
  t.mock.method(Date, 'now', () => clock);
  const tokens = new Map();
  const take = prepareBuyers(first, 25, 15, user => {
    const token = credential(user);
    tokens.set(user, token);
    clock += 1000;
    return token;
  }, 'buffer');
  assert.equal(tokens.size, 375);
  for (const [user, original] of tokens) {
    const token = take(user);
    assert.ok(token === original);
    const payload = JSON.parse(Buffer.from(token.split('.')[1], 'base64url').toString());
    assert.equal(payload.userId, user);
    assert.equal(payload.iat, 1800000000 + user - first);
    assert.equal(payload.exp - payload.iat, 900);
  }
});

test('only the two striped buffer arms can record buyer storage diagnostics', () => {
  const { buyerStorage } = require('./cloud-claims.cjs');
  assert.equal(buyerStorage({}), null);
  assert.equal(buyerStorage({ ISSUER_CONTROL: 'striped-wake', CLAIM_CONNECTION_TRACE: 'true' }), null);
  for (const [stack, storage] of [['false', 'buffer'], ['true', 'array']]) {
    const env = { ISSUER_CONTROL: 'striped-buffer', CLAIM_CONNECTION_TRACE: 'true',
      CHECKOUT_SECOND_STACK: stack, CLAIM_BUYER_STORAGE: storage };
    assert.equal(buyerStorage(env), storage);
    for (const change of [{ ISSUER_CONTROL: 'striped-wake' }, { CLAIM_CONNECTION_TRACE: 'false' },
      { CHECKOUT_SECOND_STACK: String(stack !== 'true') }, { CHECKOUT_SECOND_STACK: 'unknown' },
      { CLAIM_BUYER_STORAGE: undefined }]) {
      assert.throws(() => buyerStorage({ ...env, ...change }), /invalid_buyer_storage/);
    }
  }
});

test('GC intersections clip to the blocked buyer and never double count overlapping observations', () => {
  const { clientPhase, worstDelay } = require('./cloud-claims.cjs');
  const { NODE_PERFORMANCE_GC_MAJOR: major, NODE_PERFORMANCE_GC_MINOR: minor } = require('node:perf_hooks').constants;
  const entry = (startTime, duration, kind) => ({ startTime, duration, detail: { kind } });
  const entries = [entry(850, 150, major), entry(1750, 40, minor), entry(1780, 95, major), entry(1900, 100, minor)];
  const before = { at: 1000, cpu: { user: 300, system: 100 }, schedule: [4000000, 800000] };
  const after = { at: 1900, cpu: { user: 2500, system: 900 }, schedule: [19000000, 1100000] };
  assert.deepEqual(clientPhase(before, after, entries), {
    elapsed_ms: 900, user_us: 2200, system_us: 800, main_runtime_ms: 15, main_runnable_ms: 0.3,
    gc: { count: 2, major_count: 1, total_ms: 125, max_ms: 95, max_at_ms: 780 }
  });
  assert.equal(clientPhase(before, { ...after, schedule: [] }, entries).main_runnable_ms, null);
  const stop = { reason: 'late', due_ms: 757.75, observed_ms: 870.21 };
  assert.deepEqual(worstDelay(1000, 4000, [1, 3, 4], stop, entries), {
    due_ms: 757.75, observed_ms: 870.21, gc_count: 2, gc_major_count: 1, gc_overlap_ms: 112.46 });
  assert.deepEqual(worstDelay(1000, 4000, [1, 3, 4], { reason: 'late_write' }, entries), {
    due_ms: 0.5, observed_ms: 4, gc_count: 0, gc_major_count: 0, gc_overlap_ms: 0 });
});

test('both instrumented clients retain diagnostics after scheduler failure without exposing identities', async () => {
  const { clientDiagnostics } = require('./cloud-claims.cjs');
  for (const storage of ['buffer', 'array']) {
    const diagnostics = clientDiagnostics(storage);
    try {
      const take = prepareBuyers(first, 25, 15, user => 'test.buyer-' + user + '.sig', storage);
      diagnostics.prepared();
      let clock = performance.now();
      const result = await drive(first, 25, 15, '123', async (user, path, key, write) => {
        assert.ok(take(user) === 'test.buyer-' + user + '.sig');
        write(true);
        return accepted(user);
      }, () => clock, async () => { clock += 180; }, undefined, true, 'tick', null, diagnostics);
      assert.equal(result.stop, 'scheduler');
      assert.equal(result.samples.length, 1);
      assert.equal(result.client_limit, 1536);
      assert.equal(result.delay_ms, 140);
      const evidence = result.writes.client_diagnostics;
      assert.equal(evidence.storage, storage);
      assert.equal(evidence.worst_delay.due_ms, 40);
      assert.equal(evidence.worst_delay.observed_ms, 180);
      assert.equal(evidence.window.elapsed_ms, 180);
      assert.equal(evidence.event_loop.resolution_ms, 10);
      assert.ok(evidence.preparation.elapsed_ms >= 0);
      for (const name of ['before_prepare', 'after_prepare', 'window_start', 'window_end']) {
        const point = evidence.memory_bytes[name];
        assert.ok(point.heap_used > 0 && point.external > 0 && point.rss > 0);
      }
      assert.ok(!JSON.stringify(result).includes('test.buyer-'));
    } finally {
      diagnostics.close();
    }
  }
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

test('fixed probes yield during catch-up and only avoid parking at the tail with idle sockets', async () => {
  for (const idle of [0, 64]) {
    let clock = 0;
    let spins = 0;
    const result = await drive(first, 1000, 15, '123', async (user, path, key, write) => {
      write(true);
      return accepted(user);
    }, () => clock, async delay => { clock += clock === 0 ? 43 : delay; }, async (due, precise, poll, spin) => {
      assert.ok(precise);
      if (spin) {
        assert.ok(!poll && clock >= 14995 && due < 15000);
        spins++;
      }
      clock = due;
    }, true, 'tick', () => idle, null, 1000);
    assert.equal(result.writes.boundary.responseTurns, 2);
    assert.equal(result.writes.boundary.tailSpins, spins);
    assert.equal(spins > 0, idle > 0);
    assert.equal(result.stop, '');
    assert.equal(result.samples.length, 15000);
    assert.ok(result.samples.every((sample, i) => sample[1] >= i && sample[1] < 15000));
  }
});

test('submillisecond tail parking holds the original absolute deadline', () => {
  const parks = [];
  for (const remaining of [-2, 0, 0.1, 0.15, 0.5, 2, 3, 10]) {
    parkBeforeDeadline(remaining, () => 0, ms => parks.push(ms));
  }
  assert.deepEqual(parks, [0.35, 1.85]);
});

test('startup observation uses planned slots and includes writes completed after the first 100 ms', async () => {
  async function measure(mode) {
    let clock = 40;
    let lastStartupWrite;
    return drive(first, 4000, 30, '123', async (user, path, key, write) => {
      const index = user - first;
      if (index === 399) lastStartupWrite = write;
      else write(index !== 0 && index !== 400);
      if (index === 400) {
        clock += 5;
        lastStartupWrite(false);
        clock += 100;
      }
      return accepted(user);
    }, () => clock, async delay => { clock += delay; }, undefined,
    true, 'tick', () => 64, null, 4000, 5, false, mode);
  }

  const baseline = await measure();
  const observed = await measure('observe');
  const { startup, ...writes } = observed.writes;
  assert.equal(baseline.writes.startup, undefined);
  assert.deepEqual(writes, baseline.writes);
  assert.deepEqual(observed.samples, baseline.samples);
  assert.deepEqual(observed.stop_at, baseline.stop_at);
  assert.equal(observed.samples.length, 401);
  assert.equal(observed.samples.at(-1)[1], 100);
  assert.deepEqual(startup, {
    mode: 'observe', slots: 400, launched: 400, observed: 400, fresh: 2,
    max_launch_lag_us: 750, max_write_lag_us: 5250, turns: 0,
  });
});

test('startup pacing spaces overdue launches through a bounded transition', async () => {
  let clock = 0;
  const pauses = [];
  const targets = [];
  const result = await drive(first, 4000, 30, '123', async (user, path, key, write) => {
    write(true);
    return accepted(user);
  }, () => clock, async delay => {
    pauses.push(clock);
    clock += 101 + delay;
  }, async (target, precise, poll) => {
    assert.ok(precise && poll);
    assert.ok(target >= clock);
    targets.push(target);
    clock = target === 99.75 ? target + 2 : target;
  }, true, 'tick', () => 64, null, 4000, 5, false, 'paced');

  assert.deepEqual(result.writes.startup, {
    mode: 'paced', slots: 400, launched: 400, observed: 400, fresh: 0,
    max_launch_lag_us: 2000, max_write_lag_us: 2000, turns: 399,
  });
  assert.equal(result.writes.early, 0);
  assert.equal(result.samples[399][1], 101.75);
  assert.equal(targets.length, 400);
  assert.ok(targets.at(-1) > 100 && targets.at(-1) < 102);
  assert.equal(result.writes.boundary.responseTurns, 1);
  assert.equal(pauses.length, 1);
  assert.ok(pauses[0] > 100);
  assert.equal(result.stop_at.reason, 'late');
  assert.equal(result.stop_at.remaining, 120000 - result.samples.length);
  assert.ok(result.samples.every(([user, sent], index) => user === first + index && sent >= index / 4));
  assert.ok(result.samples.slice(0, 401).every(([, sent], index) =>
    (index === 0 || sent - result.samples[index - 1][1] >= 0.224999)));
});

test('startup pacing hands overdue work back to the baseline I/O batches', async () => {
  let clock = 0;
  let turns = 0;
  const result = await drive(first, 4000, 30, '123', async (user, path, key, write) => {
    write(true);
    return accepted(user);
  }, () => clock, async delay => { clock += 101 + delay; }, async target => {
    turns++;
    clock = target === 99.75 ? target + 20 : target;
  }, true, 'tick', () => 64, null, 4000, 5, false, 'paced');

  assert.equal(turns, 399);
  assert.equal(result.writes.startup.turns, 399);
  assert.equal(result.writes.boundary.responseTurns, 5);
  assert.equal(result.samples.length, 480);
  assert.equal(result.writes.early, 0);
  assert.equal(result.stop_at.reason, 'late');
});

test('startup pacing allows an injected clock to advance through the pause fallback', async () => {
  let clock = 1e9;
  const result = await drive(first, 8000, 30, '123', async (user, path, key, write) => {
    write(true);
    return accepted(user);
  }, () => clock, async delay => { clock += delay + 101; }, undefined,
  true, 'tick', () => 64, null, 8000, 5, false, 'paced');

  assert.deepEqual(result.writes.startup, {
    mode: 'paced', slots: 800, launched: 1, observed: 1, fresh: 0,
    max_launch_lag_us: 0, max_write_lag_us: 0, turns: 1,
  });
  assert.equal(result.stop_at.reason, 'late');
  assert.equal(result.stop_at.due_ms, 0.125);
});

test('startup pacing exits if neither the I/O turn nor the pause advances the clock', async () => {
  let launched = 0;
  await assert.rejects(drive(first, 4000, 30, '123', async (user, path, key, write) => {
    launched++;
    write(true);
    return accepted(user);
  }, () => 0, async () => {}, async () => {}, true, 'tick', () => 64, null, 4000, 5, false, 'paced'),
  /pacing_clock_stalled/);
  assert.equal(launched, 1);
});

test('startup modes are restricted to strict fixed high-rate probes', async () => {
  for (const [rate, fixedRate, explore, mode] of [
    [2000, 2000, false, 'observe'], [4000, null, false, 'paced'],
    [4000, 4000, true, 'paced'], [4000, 4000, false, 'invalid'],
  ]) {
    await assert.rejects(drive(first, rate, 30, '123', undefined, undefined, undefined, undefined,
      true, 'tick', () => 64, null, fixedRate, 5, explore, mode), /invalid_first_pace/);
  }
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
    assert.equal(result.writes.client_diagnostics, undefined);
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

test('measuring the last dispatch separates preemption, launch and finish without moving any slot', async () => {
  const { clientDiagnostics } = require('./cloud-claims.cjs');
  const run = async outcome => {
    let clock = 0;
    const diagnostics = clientDiagnostics('buffer', 'auto');
    diagnostics.prepared();
    try {
      return await drive(first, 1000, 15, '123', async (buyer, path, key, write) => {
        if (buyer === first + 14999 && outcome === 'write') clock = 15000;
        write(true);
        return accepted(buyer);
      }, () => clock, async ms => { clock += ms; }, async (due, precise, poll, spin, trace) => {
        assert.ok(precise && !poll);
        trace.resume = clock + .125;
        trace.wake = trace.resume;
        clock = due + (due === 14999 && outcome === 'launch' ? 1.5 : 0);
      }, true, 'tick', required => {
        assert.ok(required > 0 && required <= 10);
        return required;
      }, diagnostics, 1000, 1.5);
    } finally {
      diagnostics.close();
    }
  };
  for (const [outcome, expected, reason] of [['ok', 15000, undefined], ['launch', 14999, 'window_end'],
    ['write', 15000, 'late_write']]) {
    const row = await run(outcome);
    const timing = row.writes.timing;
    assert.equal(row.stop_at?.reason, reason);
    assert.equal(row.samples.length, expected);
    assert.ok(row.samples.every((sample, i) => sample[1] === i));
    assert.equal(timing.preparation_gc, 'auto');
    assert.equal(timing.last_wait.due_before_end_us, 1000);
    assert.equal(timing.last_wait.yield_us, 125);
    assert.equal(timing.last_wait.overshoot_us, outcome === 'launch' ? 1500 : 0);
    assert.equal(timing.last_write_before_end_us, outcome === 'write' ? 0 : outcome === 'launch' ? 2000 : 1000);
    assert.ok(timing.opening.elapsed_ms >= 0 && timing.tail.elapsed_ms >= 0);
  }
});

test('a completed socket flush replaces only the redundant turn when the rest of the window has capacity', async () => {
  const { clientDiagnostics } = require('./cloud-claims.cjs');
  for (const scenario of ['control', 'ready', 'shortage', 'stalled']) {
    const diagnostics = clientDiagnostics('buffer', 'auto', scenario !== 'control');
    let clock = 0;
    let pendingWrite;
    let checked = 0;
    diagnostics.prepared();
    try {
      const row = await drive(first, 1000, 15, '123', async (buyer, path, key, written) => {
        if (clock < 14990 || clock >= 14999) written(true);
        else if (scenario === 'stalled') pendingWrite = written;
        else process.nextTick(written, true);
        return accepted(buyer);
      }, () => clock, async ms => { clock += ms; }, async (due, precise, poll, spin, trace) => {
        assert.equal(trace.reuse, scenario === 'ready');
        assert.equal(poll, scenario === 'shortage' || scenario === 'stalled');
        if (pendingWrite) {
          pendingWrite(false);
          pendingWrite = undefined;
        }
        clock = due;
      }, true, 'tick', needed => scenario === 'shortage' && ++checked % 2 === 0 ? 0 : needed,
      diagnostics, 1000, 1.5);
      assert.equal(row.stop, '');
      assert.equal(row.writes.timing.reused_turns, scenario === 'ready' ? 9 : 0);
      assert.equal(row.writes.timing.last_wait.reused_flush, scenario === 'ready');
      assert.equal(row.writes.observed, 15000);
      assert.equal(row.writes.past_end + row.writes.early, 0);
    } finally {
      diagnostics.close();
    }
  }
});

test('timing reports the runtime mode on reused flushes and preserves late slot and callback evidence', async () => {
  const { clientDiagnostics } = require('./cloud-claims.cjs');
  for (const scenario of ['ready', 'shortage', 'launch', 'write']) {
    const diagnostics = clientDiagnostics('buffer', 'auto', true);
    let clock = 0;
    let finalFlush = false;
    let polls = 0;
    diagnostics.prepared();
    try {
      const row = await drive(first, 2000, 15, '123', async (buyer, path, key, written) => {
        if (buyer === first + 29998) {
          process.nextTick(() => {
            written(true);
            finalFlush = true;
          });
        } else {
          if (buyer === first + 29999 && scenario === 'write') clock = 15000;
          written(true);
        }
        return accepted(buyer);
      }, () => clock, async ms => { clock += ms; }, async (due, precise, poll, spin, trace) => {
        if (poll) polls++;
        trace.resume = trace.wake = clock;
        clock = due === 14999.5 && scenario === 'launch' ? 15000 : due;
      }, true, 'tick', needed => scenario === 'shortage' && finalFlush ? 0 : needed, diagnostics, 2000, 1.5);
      assert.equal(row.writes.timing.serial_v8, process.execArgv.includes('--single-threaded'));
      assert.equal(row.writes.timing.last_wait.reused_flush, scenario !== 'shortage');
      assert.ok(Object.hasOwn(row.writes.timing.opening, 'main_slices'));
      assert.equal(polls, Number(scenario === 'shortage'));
      assert.equal(row.stop_at?.reason, scenario === 'launch' ? 'window_end' : scenario === 'write' ? 'late_write' : undefined);
      assert.equal(row.samples.length, scenario === 'launch' ? 29999 : 30000);
      assert.equal(row.writes.observed, row.samples.length);
      assert.equal(row.writes.early, 0);
      assert.equal(row.writes.past_end, Number(scenario === 'write'));
    } finally {
      diagnostics.close();
    }
  }
});

test('a saturated client reports its partial opening without inventing a final wait', async () => {
  const { clientDiagnostics } = require('./cloud-claims.cjs');
  const diagnostics = clientDiagnostics('buffer', 'forced');
  diagnostics.prepared();
  let clock = 0;
  try {
    const row = await drive(first, 4000, 30, '123', async (buyer, path, key, finish) => {
      finish(false);
      return accepted(buyer);
    }, () => clock, async () => { clock += 120; }, undefined, true, 'tick', () => 0, diagnostics, 4000);
    assert.equal(row.samples.length, 1);
    assert.equal(row.stop_at.reason, 'late');
    assert.equal(row.writes.timing.last_wait, null);
    assert.equal(row.writes.timing.tail, undefined);
    assert.equal(row.writes.timing.preparation_gc, 'forced');
  } finally {
    diagnostics.close();
  }
});

test('timed fixed probes report raw slow writes by planned slot in completion order', async () => {
  for (const [fixedRate, preparationGc] of [[1000, 'auto'], [1000, null], [null, 'forced']]) {
    let clock = 50;
    const finishes = [];
    const diagnostics = {
      preparationGc,
      start: () => ({ at: 0, cpu: { user: 0, system: 0 }, schedule: [] }),
      finish: () => null,
    };
    const row = await drive(first, 1000, 15, '123', (buyer, path, key, written) => new Promise(resolve => {
      finishes.push(reused => {
        written(reused);
        resolve(accepted(buyer));
      });
    }), () => clock, async delay => {
      if (finishes.length < 3) {
        clock += delay;
        return;
      }
      clock = 151;
      finishes[1](true);
      clock = 152.00048828125;
      finishes[2](true);
      clock = 153.12548828125;
      finishes[0](false);
    }, undefined, true, 'tick', () => 0, diagnostics, fixedRate);

    assert.equal(row.stop_at.reason, 'late');
    assert.deepEqual(row.samples.map(sample => sample[1]), [0, 1, 2]);
    assert.equal(row.writes.observed, 3);
    assert.equal(row.writes.connections.reused.over_100ms, 1);
    assert.equal(row.writes.connections.fresh.over_100ms, 1);
    assert.equal(Object.hasOwn(row.writes, 'slow_writes'), false);
    if (fixedRate && preparationGc) {
      assert.deepEqual(row.slow_writes, [[2, 100.00048828125, true], [0, 103.12548828125, false]]);
    } else {
      assert.equal(Object.hasOwn(row, 'slow_writes'), false);
    }
  }
});

test('short final spin preserves the exact arrival grid and write deadline', async () => {
  for (const [window, spins] of [[undefined, 9], [1.5, 2]]) {
    let clock = 0;
    const row = await drive(first, 2000, 15, '123', async (user, path, key, written) => {
      written(true);
      return accepted(user);
    }, () => clock, async ms => { clock += ms; }, async due => { clock = due; },
    true, 'tick', () => 64, null, 2000, window);
    assert.equal(row.stop, '');
    assert.equal(row.writes.boundary.tailSpins, spins);
    assert.equal(row.writes.observed, 30000);
    assert.equal(row.samples.at(-1)[1], 14999.5);
    assert.equal(row.writes.end_margin_us, 500);
    assert.equal(row.writes.early + row.writes.past_end, 0);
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

test('a lagging exploration resets its pacing without backfilling the missed burst', async () => {
  for (const explore of [false, true]) {
    let clock = 0;
    const row = await drive(first, 10, 15, '123', async (buyer, path, key, written) => {
      written(true);
      if (buyer === first) clock = 450;
      return accepted(buyer);
    }, () => clock, async ms => { clock += ms; }, async due => { clock = due; },
    true, 'tick', () => 8, null, 10, 1.5, explore);
    assert.equal(row.delay_ms, 350);
    if (!explore) {
      assert.equal(row.samples.length, 1);
      assert.equal(row.stop_at.reason, 'late');
      assert.equal(row.writes.exploration, undefined);
      continue;
    }
    assert.deepEqual(row.samples.slice(0, 4).map(s => s[1]), [0, 450, 550, 650]);
    assert.equal(row.stop_at.reason, 'window_end');
    assert.equal(row.stop_at.remaining, 3);
    assert.equal(row.writes.exploration.late_resets, 1);
    assert.equal(row.writes.exploration.offset_ms, 350);
    assert.equal(row.writes.observed, 147);
    assert.equal(row.writes.early + row.writes.past_end, 0);
  }
});

test('exploration waits at the in-flight limit, resumes on completion, and stops on an error', async () => {
  let clock = 0;
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  const row = await drive(first, 200, 15, '123', async (buyer, path, key, written) => {
    written(true);
    if (buyer < first + 1536) {
      if (buyer === first + 1535) setImmediate(() => { clock += 30; release(); });
      await gate;
    } else {
      throw new Error('network');
    }
    return accepted(buyer);
  }, () => clock, async ms => { clock += ms; }, async due => { clock = due; },
  true, 'tick', () => 8, null, 200, 1.5, true);
  assert.equal(row.peak, 1536);
  assert.equal(row.writes.exploration.capacity_waits, 1);
  assert.equal(row.writes.exploration.capacity_wait_ms, 30);
  assert.equal(row.writes.exploration.offset_ms, 30);
  assert.equal(row.stop, 'request_failed');
  assert.ok(row.failures.network > 0);
  assert.ok(row.samples.length >= 1537 && row.samples.length < 3000);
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
  for (const rate of [2000, 2250, 2500, 3000, 4000, 4500]) {
    assert.throws(() => validate(first, rate, 60));
    assert.doesNotThrow(() => validate(first, rate, 60, true));
    assert.ok(rate * 60 < cohortStride);
  }
  assert.throws(() => validate(first, 3001, 30, true));
  assert.throws(() => validate(first, 4001, 30, true));
  assert.throws(() => validate(first, 4501, 30, true));
  assert.throws(() => validate(first, 4500, 15, true));
  assert.ok(first + 16 * cohortStride < 809000000);
});

test('the striped 4500 ladder permits exactly two boundary rechecks and one long cohort', async () => {
  const { buyerStorage } = require('./cloud-claims.cjs');
  for (const control of ['striped-wake', 'striped-keepalive', 'striped-buffer']) {
    const env = { ISSUER_CONTROL: control, CHECKOUT_SECOND_STACK: 'false', CLAIM_CONNECTION_TRACE: 'true' };
    if (control === 'striped-buffer') env.CLAIM_BUYER_STORAGE = 'buffer';
    assert.doesNotThrow(() => buyerStorage(env, 4500));
    assert.throws(() => buyerStorage({ ...env, CLAIM_CONNECTION_TRACE: 'false' }, 4500), /invalid_diagnostic_target/);
  }
  assert.throws(() => buyerStorage({ ISSUER_CONTROL: 'none', CLAIM_CONNECTION_TRACE: 'true' }, 4500),
    /invalid_diagnostic_target/);
  const probes = [100, 200, 400, 600, 1000, 1600, 2000, 2250, 2500, 3000, 4000, 4000, 4500, 4500];
  const lines = [10, ...probes, 4500].map((rate, i) => [first + i * cohortStride, rate, i === 0 || i === 15 ? 60 : 30].join(' '));
  let end = first;
  const run = async (user, rate, seconds) => {
    assert.ok(user >= end);
    end = user + rate * seconds;
    return { writes: {} };
  };
  await cohorts(lines, run, async () => {});
  assert.equal(end, 804770000);
  await assert.rejects(cohorts([...lines, '804800000 4500 60'], async () => ({ writes: {} }), async () => {}),
    /invalid_cohort/);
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

test('Kafka intake preconnect opens 1536 TCP sockets on either hosted stack and cleans up on failure', async t => {
  const { preloadedPool } = require('./cloud-claims.cjs');
  const { EventEmitter } = require('node:events');
  const net = require('node:net');
  const base = {
    GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    GITHUB_EVENT_NAME: 'workflow_dispatch', CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true',
    CHECKOUT_SCALE: 'true', CHECKOUT_SECOND_STACK: 'false', CHECKOUT_GATEWAY_PORT: '23180',
    WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_KAFKA_PAIR: 'true',
    WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000', WALLET_INTAKE_ONLY: 'true',
    WALLET_ARM: 'redis', WALLET_PRECONNECT: '1536',
  };
  for (const [second, gateway, listener] of [['false', '23180', 23181], ['true', '24180', 24181]]) {
    const env = { ...base, CHECKOUT_SECOND_STACK: second, CHECKOUT_GATEWAY_PORT: gateway };
    const sockets = [];
    const restore = t.mock.method(net, 'createConnection', options => {
      assert.deepEqual(options, { host: '127.0.0.1', port: listener });
      const socket = Object.assign(new EventEmitter(), {
        writable: true, destroyed: false,
        destroy() { this.destroyed = true; this.writable = false; },
      });
      sockets.push(socket);
      queueMicrotask(() => socket.emit('connect'));
      return socket;
    });
    let pool;
    try {
      pool = await preloadedPool(1536, env, listener);
      assert.equal(sockets.length, 1536);
      const trial = pool.trial();
      assert.equal(trial.index, null);
      sockets.at(-1).destroy();
      assert.equal(pool.free(40), 40);
      const first = trial.agent.createConnection();
      assert.equal(first, sockets.at(-2));
      trial.record(first, false);
      trial.record(first, true);
      trial.record({}, false);
      first.destroy();
      const snap = pool.snapshot();
      assert.equal(snap.requested, 1536);
      assert.equal(snap.used, 1);
      assert.equal(snap.reused, 1);
      assert.equal(snap.cold, 1);
      assert.equal(snap.unused, 1534);
      assert.equal(snap.expired, 1);
      sockets[0].destroy();
      assert.equal(pool.snapshot().unused, 1533);
      assert.equal(pool.snapshot().expired, 2);
      assert.equal(snap.used + snap.expired + snap.unused, snap.requested);
      assert.equal(snap.free, 0);
      assert.equal(typeof snap.setup_ms, 'number');
    } finally {
      restore.mock.restore();
      pool?.dispose();
    }
    assert.ok(sockets.every(s => s.destroyed));
  }
  const partial = [];
  const failRestore = t.mock.method(net, 'createConnection', () => {
    const socket = Object.assign(new EventEmitter(), {
      writable: true, destroyed: false,
      destroy() { this.destroyed = true; this.writable = false; },
    });
    partial.push(socket);
    const index = partial.length;
    queueMicrotask(() => socket.emit(index === 18 ? 'error' : 'connect', new Error('refused')));
    return socket;
  });
  try {
    await assert.rejects(preloadedPool(1536, { ...base, CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' }, 24181));
  } finally {
    failRestore.mock.restore();
  }
  assert.equal(partial.length, 32);
  assert.ok(partial.every(s => s.destroyed));
});

test('preloadedPool rejects wrong Kafka preconnect scopes and keeps burst and 256 pools on the first stack', async () => {
  const { preloadedPool } = require('./cloud-claims.cjs');
  const intake = {
    GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    GITHUB_EVENT_NAME: 'workflow_dispatch', CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true',
    CHECKOUT_SCALE: 'true', CHECKOUT_SECOND_STACK: 'false', CHECKOUT_GATEWAY_PORT: '23180',
    WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_KAFKA_PAIR: 'true',
    WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000', WALLET_INTAKE_ONLY: 'true',
    WALLET_ARM: 'redis', WALLET_PRECONNECT: '1536',
  };
  for (const [patch, count, listener] of [
    [{}, 256, 23181], [{}, 1536, 24181], [{}, 1536, 23180],
    [{ CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180' }, 1536, 23181],
    [{ CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '23180' }, 1536, 24181],
    [{ WALLET_PRECONNECT: '256' }, 1536, 23181],
    [{ WALLET_INTAKE_ONLY: undefined }, 1536, 23181],
    [{ WALLET_FIXED_TARGET: '6000' }, 1536, 23181],
    [{ WALLET_COMMIT_CLOCK: 'false' }, 1536, 23181],
    [{ WALLET_KAFKA_PAIR: undefined }, 1536, 23181],
    [{ WALLET_REDIS_PAIR: 'false' }, 1536, 23181],
    [{ WALLET_REDIS_SCALE: 'false' }, 1536, 23181],
    [{ WALLET_ARM: 'direct' }, 1536, 23181],
    [{ WALLET_SCHEDULE: 'strict' }, 1536, 23181],
    [{ GITHUB_EVENT_NAME: 'push' }, 1536, 23181],
    [{ RUNNER_OS: 'Windows' }, 1536, 23181],
    [{ RUNNER_ENVIRONMENT: 'self-hosted' }, 1536, 23181],
    [{ CHECKOUT_ROUTE: 'direct' }, 1536, 23181],
  ]) {
    await assert.rejects(preloadedPool(count, { ...intake, ...patch }, listener), /unexpected_pool_host/);
  }
  const burst = {
    CLAIM_DIRECT: 'true', GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180', WALLET_STEADY: 'true',
    WALLET_ARM: 'direct', WALLET_AUTH: 'plain', WALLET_BURST_RATE: '4000',
  };
  await assert.rejects(preloadedPool(1536, burst, 24181), /unexpected_pool_host/);
  await assert.rejects(preloadedPool(256, {
    CLAIM_DIRECT: 'true', GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted',
    CHECKOUT_SECOND_STACK: 'true', CHECKOUT_GATEWAY_PORT: '24180',
  }, 24181), /unexpected_pool_host/);
});

test('bounded catchup yields up to 125 requests or 4ms while keeping legacy 16-request behavior unchanged', async () => {
  async function runOverdue(policy, stepMs) {
    let clock = 0;
    let jumped = false;
    return drive(first, 4000, 30, '123', async (user, path, key, write) => {
      clock += stepMs;
      write(true);
      return accepted(user);
    }, () => clock, async delay => {
      if (!jumped && clock > 0) {
        jumped = true;
        clock += 40;
        return;
      }
      if (clock >= 50) {
        clock += 105;
        return;
      }
      clock += delay;
    }, undefined, true, 'tick', () => 64, null, 4000, 1.5, false, 'observe', policy);
  }

  const legacy = await runOverdue('legacy', 0.01);
  const bounded = await runOverdue('bounded', 0.01);
  assert.equal(legacy.writes.catchup.policy, 'legacy');
  assert.equal(legacy.writes.catchup.max_batch, 16);
  assert.equal(legacy.writes.catchup.max_run_ms, 0);
  assert.equal(legacy.writes.catchup.yields, legacy.writes.boundary.responseTurns);
  assert.ok(legacy.writes.catchup.yields >= 9);
  assert.ok(legacy.writes.catchup.max_turn_ms >= 0);

  assert.equal(bounded.writes.catchup.policy, 'bounded');
  assert.equal(bounded.writes.catchup.max_batch, 125);
  assert.equal(bounded.writes.catchup.max_run_ms, 4);
  assert.equal(bounded.writes.catchup.yields, bounded.writes.boundary.responseTurns);
  assert.equal(bounded.writes.catchup.yields, 1);
  assert.ok(bounded.writes.catchup.max_turn_ms >= 1.2 && bounded.writes.catchup.max_turn_ms < 4);
  assert.equal(bounded.stop_at.reason, 'late');

  const timeCapped = await runOverdue('bounded', 0.2);
  assert.equal(timeCapped.writes.catchup.policy, 'bounded');
  assert.equal(timeCapped.writes.catchup.yields, timeCapped.writes.boundary.responseTurns);
  assert.ok(timeCapped.writes.catchup.yields >= 4);
  assert.ok(timeCapped.writes.catchup.max_turn_ms >= 4);
});

test('bounded catchup still yields at 16 under high inflight and preserves 100ms, 1536 and tail cutoffs', async () => {
  let clock = 0;
  let jumped = false;
  const held = [];
  let released = false;
  const highInflight = await drive(first, 4000, 30, '123', (user, path, key, write) => {
    clock += 0.01;
    write(true);
    if (!released && user < first + 400) {
      return new Promise(resolve => { held.push(() => resolve(accepted(user))); });
    }
    return Promise.resolve(accepted(user));
  }, () => clock, async delay => {
    if (!jumped && held.length >= 384) {
      jumped = true;
      setImmediate(() => {
        released = true;
        held.splice(0).forEach(done => done());
      });
      clock += 40;
      return;
    }
    if (jumped && released && clock > 140) {
      clock += 105;
      return;
    }
    clock += delay;
  }, undefined, true, 'tick', () => 64, null, 4000, 1.5, false, 'observe', 'bounded');
  assert.equal(highInflight.writes.catchup.policy, 'bounded');
  assert.equal(highInflight.writes.catchup.yields, highInflight.writes.boundary.responseTurns);
  assert.equal(highInflight.writes.catchup.yields, 2);
  assert.equal(highInflight.stop_at.reason, 'late');

  let tailClock = 0;
  let tailJumped = false;
  let tailSpins = 0;
  const tailRun = await drive(first, 4000, 30, '123', async (user, path, key, write) => {
    if (user === first + 119999) process.nextTick(() => write(true));
    else write(true);
    return accepted(user);
  }, () => tailClock, async delay => {
    if (!tailJumped && tailClock >= 29989) {
      tailJumped = true;
      tailClock = 29995;
      return;
    }
    tailClock += delay;
  }, async (due, precise, poll, spin) => {
    assert.ok(precise);
    if (spin) tailSpins++;
    tailClock = due;
  }, true, 'tick', () => 64, null, 4000, 1.5, false, 'observe', 'bounded');
  assert.equal(tailRun.stop, '');
  assert.equal(tailRun.samples.length, 120000);
  assert.equal(tailRun.writes.catchup.yields, 0);
  assert.deepEqual(tailRun.writes.catchup.final_flush,
    { missing: 1, outstanding: 0, before_us: 250, after_us: 250 });
  assert.equal(tailRun.writes.observed, 120000);
  assert.equal(tailRun.writes.boundary.responseTurns, 0);
  assert.ok(tailSpins > 0);
  assert.equal(tailRun.writes.early + tailRun.writes.past_end, 0);

  let capClock = 0;
  let releaseCap;
  const capGate = new Promise(resolve => { releaseCap = resolve; });
  const inflightStop = await drive(first, 4000, 30, '123', async (user, path, key, write) => {
    write(true);
    if (user === first + 1535) setImmediate(releaseCap);
    await capGate;
    return accepted(user);
  }, () => capClock, async delay => { capClock += delay; }, undefined,
  true, 'tick', () => 64, null, 4000, 1.5, false, 'observe', 'bounded');
  assert.equal(inflightStop.stop, 'inflight');
  assert.equal(inflightStop.peak, 1536);
  assert.equal(inflightStop.samples.length, 1536);
  assert.equal(inflightStop.writes.catchup.yields, inflightStop.writes.boundary.responseTurns);

  let endClock = 0;
  const windowEnd = await drive(first, 4000, 30, '123', async (user, path, key, write) => {
    write(true);
    return accepted(user);
  }, () => endClock, async delay => { endClock += delay; }, async due => {
    endClock = due >= 29999.75 ? 30000 : due;
  }, true, 'tick', () => 64, null, 4000, 1.5, false, 'observe', 'bounded');
  assert.equal(windowEnd.stop, 'scheduler');
  assert.equal(windowEnd.stop_at.reason, 'window_end');
  assert.equal(windowEnd.stop_at.remaining, 1);
  assert.equal(windowEnd.writes.catchup.final_flush, undefined);
  assert.equal(windowEnd.samples.length, 119999);
  assert.equal(windowEnd.writes.catchup.yields, windowEnd.writes.boundary.responseTurns);
  assert.ok(windowEnd.samples.every(sample => sample[1] < 30000));
});

test('the final write turn cannot move a late write back inside the measured window', async () => {
  let clock = 0;
  const result = await drive(first, 4000, 30, '123', async (user, path, key, write) => {
    if (user === first + 119999) {
      process.nextTick(() => {
        clock = 30000.5;
        write(true);
      });
    } else {
      write(true);
    }
    return accepted(user);
  }, () => clock, async delay => { clock += delay; }, async due => { clock = due; },
  true, 'tick', () => 64, null, 4000, 1.5, false, 'observe', 'bounded');
  assert.equal(result.stop, 'scheduler');
  assert.deepEqual(result.stop_at, { reason: 'late_write', remaining: 0, past_end: 1 });
  assert.deepEqual(result.writes.catchup.final_flush,
    { missing: 1, outstanding: 0, before_us: 250, after_us: -500 });
  assert.equal(result.writes.end_margin_us, -500);
});

test('bounded catchup rejects unsupported probes and omits pacing evidence at warmup', async () => {
  for (const [rate, seconds, fixedRate, explore, policy] of [
    [1000, 30, 1000, false, 'bounded'],
    [2000, 30, 2000, false, 'bounded'],
    [3000, 30, 3000, false, 'bounded'],
    [4500, 30, 4500, false, 'bounded'],
    [5000, 30, 5000, false, 'bounded'],
    [4000, 30, null, false, 'bounded'],
    [4000, 30, 4000, true, 'bounded'],
    [4000, 30, 4000, false, 'other'],
    [6000, 30, 6000, true, 'bounded'],
    [8000, 30, 8000, true, 'bounded'],
    [10000, 15, null, false, 'bounded'],
    [10000, 15, 10000, true, 'bounded'],
  ]) {
    await assert.rejects(drive(first, rate, seconds, '123', undefined, undefined, undefined, undefined,
      true, 'tick', () => 64, null, fixedRate, 1.5, explore, 'off', policy), /invalid_catchup/);
  }
  let clock = 0;
  const lowRate = await drive(first, 1000, 15, '123', async (user, path, key, write) => {
    write(true);
    return accepted(user);
  }, () => clock, async delay => { clock += delay; }, async due => { clock = due; },
  true, 'tick', () => 64, null, 1000, 1.5, false, 'off', 'legacy');
  assert.equal(lowRate.writes.catchup, undefined);
});

test('bounded catchup scales max_batch across 6000, 8000 and 10000 while keeping legacy high tiers untouched', async () => {
  const { preloadedPool } = require('./cloud-claims.cjs');
  for (const [rate, seconds, expectedBatch] of [[6000, 30, 188], [8000, 30, 250], [10000, 15, 313]]) {
    let clock = 0;
    let jumped = false;
    const bounded = await drive(first, rate, seconds, '123', async (user, path, key, write) => {
      clock += 0.01;
      write(true);
      return accepted(user);
    }, () => clock, async delay => {
      if (!jumped && clock > 0) {
        jumped = true;
        clock += 40;
        return;
      }
      if (clock >= 50) {
        clock += 105;
        return;
      }
      clock += delay;
    }, undefined, true, 'tick', () => 64, null, rate, 1.5, false, 'observe', 'bounded');
    assert.equal(bounded.writes.catchup.policy, 'bounded');
    assert.equal(bounded.writes.catchup.max_batch, expectedBatch);
    assert.equal(bounded.writes.catchup.max_run_ms, 4);
    assert.equal(bounded.writes.catchup.yields, bounded.writes.boundary.responseTurns);
    assert.equal(bounded.writes.catchup.yields, 1);
    assert.ok(bounded.writes.catchup.max_turn_ms >= expectedBatch * 0.01 - 0.05 && bounded.writes.catchup.max_turn_ms < 4);
    assert.equal(bounded.stop_at.reason, 'late');

    let legacyClock = 0;
    const legacy = await drive(first, rate, seconds, '123', async (user, path, key, write) => {
      write(true);
      return accepted(user);
    }, () => legacyClock, async () => { legacyClock += 120; }, undefined,
    true, 'tick', () => 64, null, rate, 1.5, false, 'observe', 'legacy');
    assert.equal(legacy.writes.catchup, undefined);
    assert.equal(legacy.stop_at.reason, 'late');
  }

  let capClock = 0;
  let capJumped = false;
  const timeCapped = await drive(first, 10000, 15, '123', async (user, path, key, write) => {
    capClock += 0.2;
    write(true);
    return accepted(user);
  }, () => capClock, async delay => {
    if (!capJumped && capClock > 0) {
      capJumped = true;
      capClock += 40;
      return;
    }
    if (capClock >= 50) {
      capClock += 105;
      return;
    }
    capClock += delay;
  }, undefined, true, 'tick', () => 64, null, 10000, 1.5, false, 'observe', 'bounded');
  assert.equal(timeCapped.writes.catchup.max_batch, 313);
  assert.equal(timeCapped.writes.catchup.yields, timeCapped.writes.boundary.responseTurns);
  assert.ok(timeCapped.writes.catchup.yields >= 4);
  assert.ok(timeCapped.writes.catchup.max_turn_ms >= 4);
  assert.equal(timeCapped.stop_at.reason, 'late');

  let inflightClock = 0;
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  const inflightStop = await drive(first, 10000, 15, '123', async (user, path, key, write) => {
    write(true);
    if (user === first + 1535) setImmediate(release);
    await gate;
    return accepted(user);
  }, () => inflightClock, async delay => { inflightClock += delay; }, undefined,
  true, 'tick', () => 64, null, 10000, 1.5, false, 'observe', 'bounded');
  assert.equal(inflightStop.stop, 'inflight');
  assert.equal(inflightStop.peak, 1536);
  assert.equal(inflightStop.samples.length, 1536);
  assert.equal(inflightStop.writes.catchup.max_batch, 313);

  let tailClock = 0;
  const tailRun = await drive(first, 10000, 15, '123', async (user, path, key, write) => {
    if (user === first + 149999) process.nextTick(() => write(true));
    else write(true);
    return accepted(user);
  }, () => tailClock, async delay => { tailClock += delay; }, async due => { tailClock = due; },
  true, 'tick', () => 64, null, 10000, 1.5, false, 'observe', 'bounded');
  assert.equal(tailRun.stop, '');
  assert.equal(tailRun.samples.length, 150000);
  assert.equal(tailRun.writes.observed, 150000);
  assert.equal(tailRun.writes.catchup.max_batch, 313);
  assert.equal(tailRun.writes.catchup.final_flush.missing, 1);
  assert.equal(tailRun.writes.catchup.final_flush.outstanding, 0);
  assert.ok(tailRun.writes.catchup.final_flush.before_us >= tailRun.writes.catchup.final_flush.after_us
    && tailRun.writes.catchup.final_flush.after_us >= 0);
  assert.equal(tailRun.writes.early + tailRun.writes.past_end, 0);

  let lateClock = 0;
  const lateWrite = await drive(first, 10000, 15, '123', async (user, path, key, write) => {
    if (user === first + 149999) {
      process.nextTick(() => {
        lateClock = 15000.5;
        write(true);
      });
    } else {
      write(true);
    }
    return accepted(user);
  }, () => lateClock, async delay => { lateClock += delay; }, async due => { lateClock = due; },
  true, 'tick', () => 64, null, 10000, 1.5, false, 'observe', 'bounded');
  assert.equal(lateWrite.stop, 'scheduler');
  assert.deepEqual(lateWrite.stop_at, { reason: 'late_write', remaining: 0, past_end: 1 });
  assert.equal(lateWrite.writes.end_margin_us, -500);
  assert.equal(lateWrite.writes.catchup.final_flush.after_us, -500);

  await assert.rejects(preloadedPool(1536, {
    GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', RUNNER_OS: 'Linux',
    GITHUB_EVENT_NAME: 'workflow_dispatch', CLAIM_DIRECT: 'true', CLAIM_CAPACITY_RUN: 'true',
    CHECKOUT_SCALE: 'true', CHECKOUT_SECOND_STACK: 'false', CHECKOUT_GATEWAY_PORT: '23180',
    WALLET_REDIS_PAIR: 'true', WALLET_REDIS_SCALE: 'true', WALLET_KAFKA_PAIR: 'true',
    WALLET_COMMIT_CLOCK: 'true', WALLET_FIXED_TARGET: '4000', WALLET_INTAKE_ONLY: 'true',
    WALLET_ARM: 'redis', WALLET_PRECONNECT: '1536', WALLET_LADDER: 'bounded',
  }, 23181), /unexpected_pool_host/);
});

test('flush catchup is restricted to strict 30s 2000 and 3000 probes and records only boundary final_flush', async () => {
  for (const [rate, seconds, fixedRate, available, explore] of [
    [1000, 30, 1000, () => 64, false],
    [4000, 30, 4000, () => 64, false],
    [6000, 30, 6000, () => 64, false],
    [2000, 15, 2000, () => 64, false],
    [2000, 60, 2000, () => 64, false],
    [3000, 15, 3000, () => 64, false],
    [3000, 60, 3000, () => 64, false],
    [2000, 30, null, () => 64, false],
    [3000, 30, 3000, null, false],
    [2000, 30, 2000, () => 64, true],
  ]) {
    await assert.rejects(drive(first, rate, seconds, '123', undefined, undefined, undefined, undefined,
      true, 'tick', available, null, fixedRate, 1.5, explore, 'off', 'flush'), /invalid_catchup/);
  }

  for (const [rate, expectedMargin] of [[2000, 500], [3000, 333]]) {
    const lastBuyer = first + rate * 30 - 1;
    let okClock = 0;
    const onTime = await drive(first, rate, 30, '123', async (user, path, key, write) => {
      if (user === lastBuyer) process.nextTick(() => write(true));
      else write(true);
      return accepted(user);
    }, () => okClock, async delay => { okClock += delay; }, async due => { okClock = due; },
    true, 'tick', () => 64, null, rate, 1.5, false, 'off', 'flush');
    assert.equal(onTime.stop, '');
    assert.equal(onTime.samples.length, rate * 30);
    assert.equal(onTime.writes.observed, rate * 30);
    assert.equal(onTime.writes.early + onTime.writes.past_end, 0);
    assert.equal(onTime.writes.catchup, undefined);
    assert.deepEqual(onTime.writes.boundary.final_flush,
      { missing: 1, outstanding: 0, before_us: expectedMargin, after_us: expectedMargin });

    let lateClock = 0;
    const lateWrite = await drive(first, rate, 30, '123', async (user, path, key, write) => {
      if (user === lastBuyer) {
        process.nextTick(() => {
          lateClock = 30000.5;
          write(true);
        });
      } else {
        write(true);
      }
      return accepted(user);
    }, () => lateClock, async delay => { lateClock += delay; }, async due => { lateClock = due; },
    true, 'tick', () => 64, null, rate, 1.5, false, 'off', 'flush');
    assert.equal(lateWrite.stop, 'scheduler');
    assert.deepEqual(lateWrite.stop_at, { reason: 'late_write', remaining: 0, past_end: 1 });
    assert.equal(lateWrite.writes.catchup, undefined);
    assert.equal(lateWrite.writes.end_margin_us, -500);
    assert.deepEqual(lateWrite.writes.boundary.final_flush,
      { missing: 1, outstanding: 0, before_us: expectedMargin, after_us: -500 });
  }

  let clock = 0;
  let jumped = false;
  const legacyYields = await drive(first, 2000, 30, '123', async (user, path, key, write) => {
    clock += 0.01;
    write(true);
    return accepted(user);
  }, () => clock, async delay => {
    if (!jumped && clock > 0) {
      jumped = true;
      clock += 40;
      return;
    }
    if (clock >= 50) {
      clock += 105;
      return;
    }
    clock += delay;
  }, undefined, true, 'tick', () => 64, null, 2000, 1.5, false, 'off', 'flush');
  assert.equal(legacyYields.writes.catchup, undefined);
  assert.equal(legacyYields.writes.boundary.final_flush, undefined);
  assert.ok(legacyYields.writes.boundary.responseTurns >= 4);
  assert.equal(legacyYields.stop_at.reason, 'late');
});
