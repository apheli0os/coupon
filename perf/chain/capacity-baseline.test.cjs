const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { createRequire } = require('node:module');
const { compileFunction } = require('node:vm');
const { test } = require('node:test');

const path = require.resolve('./capacity.cjs');
const localRequire = createRequire(path);
const fixture = { exports: {} };
compileFunction(readFileSync(path, 'utf8'), ['require', 'module', 'process'], { filename: path })(
  name => name === 'node:fs' ? { readFileSync: () => 'BENCH_JWT_SECRET=fixture' } : localRequire(name),
  fixture, { env: {}, argv: [] });
const { readSmokeTimingBaseline, baselineFailure } = fixture.exports;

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
