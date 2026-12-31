const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { createRequire } = require('node:module');
const { compileFunction } = require('node:vm');
const { test } = require('node:test');

const path = require.resolve('./capacity.cjs');
const localRequire = createRequire(path);
const fixture = { exports: {} };
compileFunction(readFileSync(path, 'utf8'), ['require', 'module', 'process'], { filename: path })(
  name => name === 'node:fs' ? { readFileSync: () => 'BENCH_JWT_SECRET=fixture\nBENCH_DB_PASSWORD=fixture-password' } : localRequire(name),
  fixture, { env: {}, argv: [] });
const { readSmokeTimingBaseline, baselineFailure, runSmoke, metricsEndpoint, prepareSmokeCountQuery } = fixture.exports;

test('hosted smoke selects free loopback ports while monitored runs retain the scrape target', async () => {
  const hosted = { GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', BENCH_METRICS_BIND: '0.0.0.0' };
  assert.deepEqual(metricsEndpoint(false, hosted), { port: 33184, host: '0.0.0.0' });
  assert.deepEqual(metricsEndpoint(true, {}), { port: 33184, host: '127.0.0.1' });
  const endpoint = metricsEndpoint(true, hosted);
  assert.deepEqual(endpoint, { port: 0, host: '127.0.0.1' });
  const servers = [require('node:http').createServer(), require('node:http').createServer()];
  try {
    for (const server of servers) {
      await new Promise((resolve, reject) => server.once('error', reject).listen(endpoint, resolve));
      assert.equal(server.address().address, '127.0.0.1');
      assert.ok(server.address().port > 0);
    }
    assert.notEqual(servers[0].address().port, servers[1].address().port);
  } finally {
    await Promise.all(servers.map(server => new Promise(resolve => server.close(resolve))));
  }
});

function sampleFetchClients(clients) {
  return async (observation) => {
    observation.probe = 'kafka_fetch_counters';
    observation.kafka_fetch_clients = clients.shift();
    if (observation.kafka_fetch_clients !== 8) throw new Error('Order fetch counters did not cover all eight Kafka consumers');
    return { complete: true };
  };
}

test('waits for all eight startup fetch counters before returning a smoke baseline', async () => {
  const observation = {};
  const pauses = [];
  const result = await readSmokeTimingBaseline(observation, sampleFetchClients([5, 7, 8]), async ms => pauses.push(ms));
  assert.deepEqual(result, { complete: true });
  assert.deepEqual(pauses, [1000, 1000]);
  assert.equal(observation.timing_samples, 3);
  assert.equal(observation.kafka_fetch_clients, 8);
});

test('stops waiting when the eight fetch counters never appear', async () => {
  const observation = {};
  const clients = Array(16).fill(7);
  await assert.rejects(readSmokeTimingBaseline(observation, sampleFetchClients(clients), async () => {}), /eight Kafka consumers/);
  assert.equal(observation.timing_samples, 16);
  assert.equal(observation.kafka_fetch_clients, 7);
});

test('rejects extra consumers and SQL errors without another startup fetch sample', async () => {
  const unexpectedKafka = {};
  await assert.rejects(readSmokeTimingBaseline(unexpectedKafka, sampleFetchClients([9]), async () => assert.fail()), /eight Kafka consumers/);
  assert.equal(unexpectedKafka.timing_samples, 1);
  const sql = {};
  const error = new Error('ERROR 1146 (42S02): missing synthetic schema/table');
  await assert.rejects(readSmokeTimingBaseline(sql, async observation => {
    observation.probe = 'mysql_order_digests';
    throw error;
  }, async () => assert.fail()), error);
  assert.equal(sql.timing_samples, 1);
});

test('emits only known failure categories and status codes from the baseline', () => {
  assert.deepEqual(baselineFailure(new Error('private SQL ERROR 1146 (42S02): private schema')),
    { failure: 'mysql_error', mysql_errno: 1146 });
  assert.deepEqual(baselineFailure(new Error('private URL, HTTP 503')),
    { failure: 'http_error', http_status: 503 });
  assert.deepEqual(baselineFailure(new Error('Missing histogram: private request')), { failure: 'missing_histogram' });
  assert.deepEqual(baselineFailure(new Error('Insufficient free host RAM after preparing the stage')), { failure: 'memory_reserve' });
  assert.deepEqual(baselineFailure(new Error('private diagnostic')), { failure: 'invalid_or_unavailable_sample' });
});

function smokeResult(rate, seconds, phase, activityId) {
  const planned = rate * seconds;
  return { phase, activity_id: activityId, planned, scheduled: planned, launched: planned, accepted: planned,
    accounting_passed: true, receipt_audit: { matched: planned }, visible_sample: planned, visible_missing: 0 };
}

test('normal smoke still runs only the original thirty-purchase stage', async () => {
  const stages = [];
  await runSmoke(false, async (rate, seconds, phase) => {
    stages.push([rate, seconds, phase]);
    return smokeResult(rate, seconds, phase, '1002');
  }, async () => assert.fail());
  assert.deepEqual(stages, [[10, 3, 'smoke']]);
});

test('CI settles one cold purchase and waits for both guards before starting the thirty-purchase stage', async () => {
  const calls = [];
  await runSmoke(true, async (rate, seconds, phase) => {
    calls.push([rate, seconds, phase]);
    return smokeResult(rate, seconds, phase, phase === 'smoke-preflight' ? '1001' : '1002');
  }, async () => calls.push('guards ready'));
  assert.deepEqual(calls, [[1, 1, 'smoke-preflight'], 'guards ready', [10, 3, 'smoke']]);
});

test('failed or missing cold purchase evidence prevents the measured stage', async () => {
  for (const evidence of [undefined, { ...smokeResult(1, 1, 'smoke-preflight', '1001'), visible_missing: 1 }]) {
    const calls = [];
    await assert.rejects(runSmoke(true, async (_rate, _seconds, phase) => {
      calls.push(phase);
      return evidence;
    }, async () => assert.fail()), /Smoke preflight accounting failed/);
    assert.deepEqual(calls, ['smoke-preflight']);
  }
});

test('a guard that remains closed prevents the thirty-purchase stage', async () => {
  const calls = [];
  await assert.rejects(runSmoke(true, async (rate, seconds, phase) => {
    calls.push(phase);
    return smokeResult(rate, seconds, phase, '1001');
  }, async () => { throw new Error('guards did not reopen'); }), /guards did not reopen/);
  assert.deepEqual(calls, ['smoke-preflight']);
});

test('CI rejects a missing measured stage, partial success, and reuse of the cold activity', async () => {
  const measured = smokeResult(10, 3, 'smoke', '1002');
  for (const [result, expected] of [
    [undefined, /Smoke accounting failed/],
    [{ ...measured, accepted: 22 }, /Smoke accounting failed/],
    [{ ...measured, activity_id: '1001' }, /distinct activities/],
  ]) {
    const calls = [];
    await assert.rejects(runSmoke(true, async (rate, seconds, phase) => {
      calls.push(phase);
      return phase === 'smoke-preflight' ? smokeResult(rate, seconds, phase, '1001') : result;
    }, async () => {}), expected);
    assert.deepEqual(calls, ['smoke-preflight', 'smoke']);
  }
});

const hostedCompose = { GITHUB_ACTIONS: 'true', RUNNER_ENVIRONMENT: 'github-hosted', BENCH_MYSQL_IN_COMPOSE: '1' };
const smokeEnv = { ...hostedCompose, BENCH_CI_PORT_PREFIX: '22' };
const serverUuid = '11111111-2222-3333-4444-555555555555';

test('only hosted compose smoke uses an assigned benchmark port block', () => {
  const { chainPorts } = require('./chain-ports.cjs');
  assert.deepEqual(chainPorts({}), { gateway: 33180, seckill: 33182, order: 33183, mysql: 33406 });
  assert.deepEqual(chainPorts(smokeEnv), { gateway: 22180, seckill: 22182, order: 22183, mysql: 22406 });
  for (const prefix of ['20', '29']) {
    assert.equal(chainPorts({ ...hostedCompose, BENCH_CI_PORT_PREFIX: prefix }).mysql, Number(prefix) * 1000 + 406);
  }
  assert.throws(() => chainPorts({ BENCH_CI_PORT_PREFIX: '22' }));
  for (const prefix of ['33', '11', '223', '-1', '26\n', '127.0.0.1:20']) {
    assert.throws(() => chainPorts({ ...hostedCompose, BENCH_CI_PORT_PREFIX: prefix }));
  }
});

test('verified hosted smoke counts through the mapped TCP socket without a cutoff fallback', async () => {
  const container = [], host = [];
  const sql = 'SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id=21';
  let at = 1000;
  const count = await prepareSmokeCountQuery(true, smokeEnv, async statement => {
    container.push(statement);
    return serverUuid;
  }, async (command, args, options) => {
    host.push(args.at(-1));
    assert.equal(command, 'mysql');
    assert.deepEqual(args.slice(0, 4), ['--no-defaults', '--protocol=TCP', '--host=127.0.0.1', '--port=22406']);
    assert.equal(options.env.MYSQL_PWD, 'fixture-password');
    assert.equal(args.some(arg => arg.includes('fixture-password')), false);
    if (args.at(-1) === 'SELECT @@server_uuid') return { stdout: serverUuid + '\n' };
    if (host.length > 2) throw new Error('private connection details');
    at += 251;
    return { stdout: '1\n' };
  });
  const { readCutoff } = require('./capacity-observation.cjs');
  const { values } = await readCutoff(0, 1000, new AbortController().signal, () => count(sql), {}, () => at);
  assert.equal(values.commit.rows, 1);
  assert.equal(values.commit.sent_after_start_ms, 1000);
  assert.equal(values.commit.returned_after_start_ms, 1251);
  assert.equal(values.commit.within_cutoff_tolerance, false);
  assert.deepEqual(host, ['SELECT @@server_uuid', sql]);
  await assert.rejects(count(sql), { message: 'Hosted smoke MySQL count query failed' });
  assert.deepEqual(host, ['SELECT @@server_uuid', sql, sql]);
  assert.deepEqual(container, ['SELECT @@server_uuid']);
});

test('smoke requires two matching valid server identities and otherwise keeps existing routing rules', async () => {
  const original = async () => '0';
  for (const [smoke, env] of [[false, smokeEnv], [true, hostedCompose], [true, {}]]) {
    assert.equal(await prepareSmokeCountQuery(smoke, env, original, assert.fail), original);
  }
  for (const key of Object.keys(hostedCompose)) {
    await assert.rejects(prepareSmokeCountQuery(true, { ...smokeEnv, [key]: undefined }, assert.fail, assert.fail),
      { message: 'Unexpected smoke port settings' });
  }
  for (const [containerUuid, hostUuid] of [[serverUuid, serverUuid.replace(/^1/, '2')], ['bad', 'bad'], [serverUuid, null]]) {
    const calls = [];
    await assert.rejects(prepareSmokeCountQuery(true, smokeEnv, async sql => {
      calls.push(sql);
      return containerUuid;
    }, async (_command, args) => {
      calls.push(args.at(-1));
      if (hostUuid === null) throw new Error('private connection details');
      return { stdout: hostUuid };
    }), { message: hostUuid === null ? 'Smoke MySQL server identity probe failed' : 'Smoke MySQL server identity mismatch' });
    assert.deepEqual(calls, ['SELECT @@server_uuid', 'SELECT @@server_uuid']);
  }
});
