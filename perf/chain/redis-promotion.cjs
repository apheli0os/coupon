const fs = require('node:fs');
const os = require('node:os');
const { join, resolve } = require('node:path');
const { randomUUID, createHash } = require('node:crypto');
const { execFileSync } = require('node:child_process');
const { setTimeout: delay } = require('node:timers/promises');
const assert = require('node:assert/strict');
const { captureRedis } = require('./receipt-check.cjs');

const image = 'redis:7.2-alpine';
const floorGiB = 4.5;
const prefix = 'mall-rdrill-' + randomUUID().slice(0, 12);
const root = resolve(__dirname, '../..');
const directory = join(root, 'target');
const scripts = join(root, 'mall-common/src/main/resources/lua');
const admission = fs.readFileSync(join(scripts, 'seckill.lua'), 'utf8');
const publish = fs.readFileSync(join(scripts, 'seckill_publish.lua'), 'utf8');
const artifact = join(__dirname, 'redis-promotion-results.json');
let minimumGiB = Infinity;

function memory() {
  minimumGiB = Math.min(minimumGiB, os.freemem() / 1024 ** 3);
  if (minimumGiB < floorGiB) throw new Error('Host memory fell below the drill floor');
}

function docker(args, input) {
  return execFileSync('docker', args, { input, encoding: 'utf8', windowsHide: true,
    maxBuffer: 1024 ** 2, timeout: 15000 }).trim();
}

function cli(node, ...command) {
  return docker(['exec', node, 'redis-cli', '--raw', ...command]);
}

function load(node, content) {
  return docker(['exec', '-i', node, 'redis-cli', '--raw', '-x', 'SCRIPT', 'LOAD'], content);
}

function pipeline(node, commands) {
  const wire = commands.map(command => command.map(value => JSON.stringify(String(value))).join(' ')).join('\n') + '\n';
  const output = docker(['exec', '-i', node, 'redis-cli', '-2', '--json'], wire);
  return output.split(/\r?\n/).map(line => JSON.parse(line));
}

async function waitFor(check, error) {
  const end = Date.now() + 20000;
  do {
    memory();
    if (check()) return;
    await delay(200);
  } while (Date.now() < end);
  throw new Error(error);
}

function replication(node) {
  return Object.fromEntries(cli(node, 'INFO', 'replication').split(/\r?\n/).filter(s => s.includes(':'))
    .map(s => { const at = s.indexOf(':'); return [s.slice(0, at), s.slice(at + 1)]; }));
}

function witnessedState(attempts, state) {
  return attempts.map(a => ({
    order: a.order, user: a.user, request: a.request, primaryBucket: a.bucket, waitReplicas: a.waitReplicas,
    clientOutcome: a.clientOutcome,
    receiptOrder: state.receipts[a.request], ownerOrder: state.owners[a.user] ?? null,
    userPresent: state.users.includes(a.user), duePresent: state.due.includes(a.order),
    reservation: state.reservations[a.order] ?? null,
  }));
}

function matched(row) {
  return row.receiptOrder === row.order && row.ownerOrder === row.order && row.userPresent && row.duePresent &&
    row.reservation?.[0] === 'PENDING' && row.reservation[1] === row.user && row.reservation[2] === String(row.primaryBucket);
}

async function drill(mode) {
  const base = prefix + '-' + mode;
  const network = base + '-net';
  const primary = base + '-p';
  const replica = base + '-r';
  const journalPath = join(directory, base + '.jsonl');
  const guarded = mode === 'wait-guard';
  const activityId = { synced: '77001', lagged: '77002', 'wait-guard': '77003' }[mode];
  const tag = 'seckill:{' + activityId + '}:';
  const buckets = Array.from({ length: 16 }, (_, i) => tag + 'stock:' + i);
  const stock = 64;
  const known = [];
  let netCreated = false;
  const created = [];
  const fd = fs.openSync(journalPath, 'wx');
  let evidence;
  try {
    memory();
    docker(['network', 'create', '--internal', '--label', 'mall.drill=' + prefix, network]);
    netCreated = true;
    for (const node of [primary, replica]) {
      memory();
      const config = ['run', '--pull=never', '-d', '--name', node, '--network', network, '--memory=48m',
        '--memory-swap=48m', '--cpus=0.25', '--pids-limit=48', '--tmpfs', '/data:rw,nosuid,nodev,size=8m,mode=1777',
        '--label', 'mall.drill=' + prefix, image, 'redis-server', '--save', '', '--appendonly', 'no',
        '--maxmemory', '12mb', '--maxmemory-policy', 'noeviction', '--repl-diskless-sync-delay', '0',
        '--repl-ping-replica-period', '1', '--repl-timeout', '5'];
      if (node === replica) config.push('--replicaof', primary, '6379');
      docker(config);
      created.push(node);
    }
    await waitFor(() => replication(replica).master_link_status === 'up' && replication(primary).connected_slaves === '1',
      'Replica did not synchronize');
    const redisVersion = cli(primary, 'INFO', 'server').match(/redis_version:([^\r\n]+)/)[1];
    const sha = load(primary, admission);
    const pubSha = load(primary, publish);
    const pubKeys = [...buckets, tag + 'status', tag + 'stock', tag + 'users', tag + 'reservation:owners', tag + 'reservations:due'];
    for (const phase of ['prepare', 'activate']) {
      const result = pipeline(primary, [['EVALSHA', pubSha, pubKeys.length, ...pubKeys, phase, 1, stock, 7200]]);
      assert.equal(result[0][0], 1);
    }
    function submit(n) {
      memory();
      const user = String(89000000 + n);
      const order = (9100000000000000000n + BigInt(n)).toString();
      const request = randomUUID();
      const keys = [...buckets, tag + 'users', tag + 'status', tag + 'reservation:owners', tag + 'reservation:' + order,
        tag + 'reservations:due', tag + 'request:' + user + ':' + request];
      const result = pipeline(primary, [
        ['EVALSHA', sha, keys.length, ...keys, user, n, 16, order, 120000, JSON.stringify({ orderId: order, userId: user }), 7200000],
        ['WAIT', 1, guarded ? 500 : 450], ['GET', keys.at(-1)],
      ]);
      assert.deepEqual(result[0], [0, n]);
      assert.equal(result[2], order);
      const row = { user, order, request, bucket: result[0][1], waitReplicas: result[1],
        clientOutcome: guarded && result[1] < 1 ? 'unknown' : 'accepted' };
      fs.writeFileSync(fd, JSON.stringify(row) + '\n');
      fs.fsyncSync(fd);
      known.push(row);
      return row;
    }
    assert.equal(submit(0).waitReplicas, 1);
    if (mode !== 'synced') {
      docker(['network', 'disconnect', network, replica]);
      cli(primary, 'CLIENT', 'KILL', 'TYPE', 'replica');
      await waitFor(() => replication(replica).master_link_status === 'down' && replication(primary).connected_slaves === '0',
        'Replication link did not disconnect');
    }
    for (let n = 1; n <= 3; n++) assert.equal(submit(n).waitReplicas, mode === 'synced' ? 1 : 0);
    const witnessed = fs.readFileSync(journalPath, 'utf8').trim().split('\n').map(JSON.parse);
    assert.deepEqual(witnessed, known);
    const inputs = { activityId, attempts: witnessed.map(a => ({ requestId: a.request, userId: a.user })) };
    const onPrimary = captureRedis(primary, inputs);
    assert.ok(witnessedState(witnessed, onPrimary).every(matched));
    const masterInfo = replication(primary);
    const replicaInfo = replication(replica);
    docker(['kill', primary]);
    const promoteStart = performance.now();
    assert.equal(cli(replica, 'REPLICAOF', 'NO', 'ONE'), 'OK');
    await waitFor(() => replication(replica).role === 'master', 'Promotion was not confirmed');
    const confirmedMs = Math.round(performance.now() - promoteStart);
    const after = captureRedis(replica, inputs);
    const rows = witnessedState(witnessed, after);
    const lost = rows.filter(row => !matched(row)).map(row => row.order);
    assert.deepEqual(lost, mode === 'synced' ? [] : known.slice(1).map(a => a.order));
    assert.deepEqual(after.buckets, Array.from({ length: 16 }, (_, i) => i < 4 && (mode === 'synced' || i === 0) ? 3 : 4));
    const accepted = rows.filter(row => row.clientOutcome === 'accepted');
    const unknown = rows.filter(row => row.clientOutcome === 'unknown');
    const clientResults = { accepted: accepted.length, unknown: unknown.length, acceptedMatchedOnNewPrimary: accepted.filter(matched).length,
      unknownWithExactReceiptOnNewPrimary: unknown.filter(row => row.receiptOrder === row.order).length,
      unknownWithMissingOriginalKeyOnNewPrimary: unknown.filter(row => row.receiptOrder === null).length };
    if (guarded) assert.deepEqual(clientResults, { accepted: 1, unknown: 3, acceptedMatchedOnNewPrimary: 1,
      unknownWithExactReceiptOnNewPrimary: 0, unknownWithMissingOriginalKeyOnNewPrimary: 3 });
    evidence = { mode, activityId, redisVersion, initialStock: stock, witnessed: witnessed.length, clientResults,
      applicationProtocol: guarded ? 'same connection EVALSHA reserve, WAIT 1 500; accepted only for WAIT >= 1; fsync classified outcomes'
        : 'direct Redis admission Lua success + exact GET receipt, host fsync',
      replicationBeforeKill: { primaryOffset: masterInfo.master_repl_offset, replicaOffset: replicaInfo.slave_repl_offset,
        connectedReplicas: masterInfo.connected_slaves, link: replicaInfo.master_link_status },
      preKillPrimary: { matched: witnessed.length, buckets: onPrimary.buckets }, afterManualPromotion: { role: 'master',
        commandToRoleReadMs: confirmedMs, buckets: after.buckets, matched: rows.length - lost.length, lost, rows } };
  } finally {
    fs.closeSync(fd);
    const errors = [];
    for (const node of created.reverse()) {
      try { docker(['rm', '-f', '-v', node]); } catch (e) { errors.push(e.message); }
    }
    if (netCreated) {
      try { docker(['network', 'rm', network]); } catch (e) { errors.push(e.message); }
    }
    fs.unlinkSync(journalPath);
    if (errors.length) throw new Error('Drill cleanup failed: ' + errors.join('\n'));
  }
  return evidence;
}

async function main() {
  const guardOnly = process.argv.length === 3 && process.argv[2] === '--wait-guard';
  if (!guardOnly && process.argv.length !== 2) throw new Error('Usage: node redis-promotion.cjs [--wait-guard]');
  const baseline = guardOnly && fs.existsSync(artifact) ? JSON.parse(fs.readFileSync(artifact, 'utf8')) : null;
  fs.mkdirSync(directory, { recursive: true });
  memory();
  const imageId = docker(['image', 'inspect', image, '--format', '{{.Id}}']);
  const dockerVersion = docker(['version', '--format', '{{.Server.Version}}']);
  const startedAt = new Date().toISOString();
  const runs = [];
  for (const mode of guardOnly ? ['wait-guard'] : ['synced', 'lagged', 'wait-guard']) runs.push(await drill(mode));
  const leftovers = [docker(['ps', '-aq', '--filter', 'label=mall.drill=' + prefix]),
    docker(['network', 'ls', '-q', '--filter', 'label=mall.drill=' + prefix])];
  assert.deepEqual(leftovers, ['', '']);
  const result = { startedAt, finishedAt: new Date().toISOString(), dockerVersion, redisImage: image, imageId,
    admissionScriptSha256: createHash('sha256').update(admission).digest('hex'),
    publishScriptSha256: createHash('sha256').update(publish).digest('hex'), hostReserveGiB: floorGiB,
    minimumSampledFreeGiB: +minimumGiB.toFixed(2), containersAfterCleanup: 0, networksAfterCleanup: 0, runs };
  const record = baseline ? { ...baseline, waitGuardExperiment: result } : result;
  fs.writeFileSync(artifact, JSON.stringify(record, null, 2) + '\n');
  console.log(JSON.stringify({ artifact, minimumSampledFreeGiB: result.minimumSampledFreeGiB,
    runs: runs.map(r => ({ mode: r.mode, clientResults: r.clientResults, missingRedisOperations: r.afterManualPromotion.lost })) }));
}

main().catch(error => { console.error(error); process.exitCode = 1; });
