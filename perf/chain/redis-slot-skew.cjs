const assert = require('node:assert/strict');
const { execFile, spawn } = require('node:child_process');
const { createHash, randomUUID } = require('node:crypto');
const fs = require('node:fs');
const { freemem } = require('node:os');
const { dirname, join } = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');
const { promisify } = require('node:util');

const image = 'redis:7.2-alpine';
const group = 'mall-slot-' + randomUUID();
const nodes = [0, 1, 2].map(i => group + '-' + i);
const label = 'mall.drill=' + group;
const floor = Number(process.env.BENCH_FREE_GIB || 5);
assert.ok(Number.isFinite(floor) && floor >= 5);
const stop = new AbortController();
const project = fs.readFileSync(join(__dirname, '../../mall-common/src/main/resources/lua/seckill_admission_projection.lua'), 'utf8');
const sha = createHash('sha1').update(project).digest('hex');
const runFile = promisify(execFile);
const report = { started_utc: new Date().toISOString(), image, lua_sha1: sha, memory_limit_mib_per_node: 48,
  reserve_gib: floor, phases: [], passed: false, cleanup: false };
let minimumFree = Infinity;

function sample() {
  const available = freemem() / 1024 ** 3;
  minimumFree = Math.min(minimumFree, available);
  if (available < floor + 0.4 && !stop.signal.aborted) stop.abort(new Error('Training memory reserve reached'));
  return available;
}

async function docker(args, cleanup = false) {
  const { stdout } = await runFile('docker', args, { windowsHide: true, timeout: 20000, maxBuffer: 1024 ** 2,
    signal: cleanup ? undefined : stop.signal });
  return stdout.trim();
}

async function cli(i, ...command) {
  const output = await docker(['exec', nodes[i], 'redis-cli', '-2', '--json', ...command]);
  if ((command[0] === 'INFO' || command[0] === 'CLUSTER' && command[1] === 'INFO') && !output.startsWith('"')) return output;
  return JSON.parse(output);
}

function projectBatch(i, commands) {
  return new Promise((resolve, reject) => {
    const child = spawn('docker', ['exec', '-i', nodes[i], 'redis-cli', '-2', '--json'], {
      windowsHide: true, timeout: 10000, signal: stop.signal, stdio: ['pipe', 'pipe', 'pipe'] });
    let output = '', errors = '';
    child.stdout.setEncoding('utf8').on('data', data => output += data);
    child.stderr.setEncoding('utf8').on('data', data => errors += data);
    child.stdin.once('error', reject);
    child.once('error', reject);
    child.once('close', code => {
      if (code !== 0) return reject(new Error('Redis batch failed: ' + errors));
      try { resolve(output.trim().split(/\r?\n/).map(line => JSON.parse(line))); }
      catch (error) { reject(error); }
    });
    child.stdin.end(commands.map(command => command.map(value => JSON.stringify(String(value))).join(' ')).join('\n') + '\n');
  });
}

async function eventually(check, reason) {
  const deadline = Date.now() + 18000;
  do {
    stop.signal.throwIfAborted();
    if (await check()) return;
    await delay(150, undefined, { signal: stop.signal });
  } while (Date.now() < deadline);
  throw new Error(reason);
}

async function evalCounts() {
  return Promise.all(nodes.map(async (_, i) => {
    const info = await cli(i, 'INFO', 'commandstats');
    return Number(info.match(/^cmdstat_evalsha:calls=(\d+),/m)?.[1] || 0);
  }));
}

async function measure(name, allocations, topology) {
  const stock = 100;
  const activities = [];
  for (let i = 0; i < nodes.length; i++) {
    if (!allocations[i]) continue;
    const range = topology[i];
    const activity = await findOnNode(range, 710000 + report.phases.length * 1000);
    const prefix = 'seckill:{' + activity.id + '}:';
    const keys = Array.from({ length: 16 }, (_, n) => prefix + 'stock:' + n).concat(prefix + 'status');
    const keySlots = await projectBatch(i, keys.map(key => ['CLUSTER', 'KEYSLOT', key]));
    assert.deepEqual(keySlots, keys.map(() => activity.slot));
    assert.deepEqual(await cli(i, 'EVALSHA', sha, '17', ...keys, 'restore', '0', '0', '0', String(stock), '120'), [1, stock]);
    activities.push({ ...activity, node: i, keys, count: allocations[i] });
  }
  const before = await evalCounts();
  await Promise.all(activities.map(async ({ node, keys, count }) => {
    const commands = Array.from({ length: count }, (_, n) => ['EVALSHA', sha, 17, ...keys, 'change', n, stock - n, n + 1, stock - n - 1, 120]);
    assert.deepEqual(await projectBatch(node, commands), commands.map((_, n) => [1, stock - n - 1]));
  }));
  const after = await evalCounts();
  const calls = after.map((value, i) => value - before[i]);
  assert.deepEqual(calls, allocations);
  const snapshots = [];
  for (const { id, slot, node, keys, count } of activities) {
    const remaining = stock - count;
    const snapshot = await cli(node, 'MGET', ...keys);
    const buckets = snapshot.slice(0, 16).map(value => value === null ? null : Number(value));
    const status = snapshot[16];
    assert.deepEqual(buckets, Array.from({ length: 16 }, (_, n) => Math.floor(remaining / 16) + Number(n < remaining % 16)));
    assert.equal(status, 'D:' + count + ':' + remaining);
    snapshots.push({ activity: id, slot, primary: node, changes: count, remaining, buckets, status });
  }
  report.phases.push({ name, confirmed_projection_changes: allocations.reduce((a, b) => a + b), evalsha_calls_by_primary: calls, activities: snapshots });
}

async function findOnNode(range, start) {
  for (let id = start; id < start + 100; id++) {
    const slot = await cli(0, 'CLUSTER', 'KEYSLOT', 'seckill:{' + id + '}:status');
    if (range.from <= slot && slot <= range.to) return { id, slot };
  }
  throw new Error('No activity matched primary slot range');
}

async function run() {
  assert.ok(sample() >= floor + 1, 'Insufficient startup memory');
  const monitor = setInterval(sample, 250);
  const interrupt = () => stop.abort(new Error('Interrupted'));
  process.once('SIGINT', interrupt);
  process.once('SIGTERM', interrupt);
  try {
    report.image_id = await docker(['image', 'inspect', '-f', '{{.Id}}', image]);
    await docker(['network', 'create', '--internal', '--label', label, group]);
    for (const name of nodes) {
      await docker(['run', '--pull=never', '-d', '--name', name, '--label', label, '--network', group,
        '--memory=48m', '--memory-swap=48m', '--tmpfs', '/data:rw,size=8m,mode=1777', image,
        'redis-server', '--cluster-enabled', 'yes', '--cluster-node-timeout', '3000', '--save', '', '--appendonly', 'no']);
    }
    const addresses = [];
    for (const [i, name] of nodes.entries()) {
      await eventually(async () => (await cli(i, 'PING').catch(() => '')) === 'PONG', 'Redis did not start');
      const address = await docker(['inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}', name]);
      assert.match(address, /^\d+\.\d+\.\d+\.\d+$/);
      addresses.push(address);
    }
    await docker(['exec', nodes[0], 'redis-cli', '--cluster', 'create', ...addresses.map(ip => ip + ':6379'), '--cluster-replicas', '0', '--cluster-yes']);
    await eventually(async () => (await Promise.all(nodes.map((_, i) => cli(i, 'CLUSTER', 'INFO'))))
      .every(info => info.includes('cluster_state:ok') && info.includes('cluster_slots_ok:16384')), 'Cluster slots unavailable');
    const slots = await cli(0, 'CLUSTER', 'SLOTS');
    report.primaries = addresses.map(address => {
      const ranges = slots.filter(row => row[2][0] === address);
      assert.equal(ranges.length, 1);
      return { from: ranges[0][0], to: ranges[0][1] };
    });
    for (const i of nodes.keys()) assert.equal(await cli(i, 'SCRIPT', 'LOAD', project), sha);
    await measure('one_hot_activity', [96, 0, 0], report.primaries);
    await measure('three_activities_skewed', [76, 10, 10], report.primaries);
    await measure('three_activities_balanced', [32, 32, 32], report.primaries);
    stop.signal.throwIfAborted();
    report.passed = true;
  } catch (error) {
    report.error = (stop.signal.reason || error).message;
  } finally {
    clearInterval(monitor);
    const cleanupErrors = [];
    for (const [args, remove] of [
      [['ps', '-aq', '--filter', 'label=' + label], ['rm', '-fv']],
      [['network', 'ls', '-q', '--filter', 'label=' + label], ['network', 'rm']]]) {
      try {
        const ids = (await docker(args, true)).split(/\s+/).filter(Boolean);
        for (const id of ids) {
          assert.match(id, /^[a-f0-9]{12,64}$/);
          await docker([...remove, id], true);
        }
        assert.equal(await docker(args, true), '');
      } catch (error) { cleanupErrors.push(error.message); }
    }
    report.cleanup = cleanupErrors.length === 0;
    if (!report.cleanup) { report.passed = false; report.cleanup_errors = cleanupErrors; }
    process.removeListener('SIGINT', interrupt);
    process.removeListener('SIGTERM', interrupt);
    report.minimum_free_gib = +minimumFree.toFixed(3);
    report.finished_utc = new Date().toISOString();
    const file = report.passed ? join(__dirname, 'redis-slot-skew-results.json') : join(__dirname, '../../target/redis-slot-skew-last-failure.json');
    fs.mkdirSync(dirname(file), { recursive: true });
    fs.writeFileSync(file, JSON.stringify(report, null, 2) + '\n');
    console.log(JSON.stringify({ file, passed: report.passed, error: report.error, cleanup: report.cleanup, minimum_free_gib: report.minimum_free_gib }));
    if (!report.passed) process.exitCode = 1;
  }
}

run().catch(error => { console.error(error.message); process.exitCode = 1; });
