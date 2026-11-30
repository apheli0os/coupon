const { spawn } = require('node:child_process');
const { randomBytes } = require('node:crypto');
const { createServer } = require('node:net');
const { freemem, homedir } = require('node:os');
const { resolve, join, dirname, basename, delimiter } = require('node:path');
const { createInterface } = require('node:readline');
const fs = require('node:fs');
const { setTimeout: delay } = require('node:timers/promises');
const assert = require('node:assert/strict');
const { performance } = require('node:perf_hooks');
const { businessClient, javaExecutable, javaScratchOptions, isolatedJavaEnvironment, stopChild } = require('./mysql-ha-http.cjs');

const argumentsReceived = process.argv.slice(2);
if (argumentsReceived.some(a => a !== '--business-http') || argumentsReceived.length > 1) {
  throw new Error('Usage: node perf/chain/mysql-ha.cjs [--business-http]');
}
const httpMode = argumentsReceived.includes('--business-http');

const id = 'mall-mysql-ha-' + randomBytes(6).toString('hex');
const label = 'mall.drill=' + id;
const scratch = resolve(__dirname, '../../target', id);
const password = randomBytes(24).toString('hex');
const env = { ...process.env, MYSQL_PWD: password, MYSQL_ROOT_PASSWORD: password, MYSQLSH_USER_CONFIG_HOME: scratch,
  REDIS_PASSWORD: randomBytes(24).toString('hex') };
const mysql = process.env.BENCH_MYSQL_CLI || 'mysql';
const shell = process.env.BENCH_MYSQLSH || 'mysqlsh';
const router = process.env.BENCH_MYSQLROUTER || 'mysqlrouter';
const floor = Math.max(4.5, Number(process.env.BENCH_FREE_GIB || 4.5));
assert.ok(Number.isFinite(floor), 'BENCH_FREE_GIB must be a finite number');
const abort = new AbortController();
const results = { startedUtc: new Date().toISOString(), passed: false, cluster: 'MySQL Group Replication single primary',
  endpoint: 'MySQL Router metadata-cache PRIMARY', limitsMiB: { eachMysql: 736, networkNamespace: 24 },
  reserveGiB: floor, minimumFreeGiB: 1000, acknowledgedBefore: [], attempts: [], checks: {} };
const ownedNodes = [0, 1, 2].map(i => id + '-n' + (i + 1));
let routerProc;
let poolProc;
let mysqlPorts;
let routerPort;
let business;

function phase(name) {
  results.stage = name;
  console.log(name);
}

function guard() {
  const free = freemem() / 2 ** 30;
  results.minimumFreeGiB = Math.min(results.minimumFreeGiB, free);
  if (free < floor + 0.15 && !abort.signal.aborted) abort.abort(new Error('Training memory reserve reached'));
}

function run(program, args, { input = '', timeout = 12000, cleanup = false, combine = false } = {}) {
  return new Promise((done, fail) => {
    const child = spawn(program, args, { windowsHide: true, env, cwd: scratch, signal: cleanup ? undefined : abort.signal });
    let output = '', errors = '';
    const timer = setTimeout(() => child.kill(), timeout);
    child.stdout.setEncoding('utf8').on('data', s => { output = (output + s).slice(-64000); });
    child.stderr.setEncoding('utf8').on('data', s => { errors = (errors + s).slice(-64000); });
    child.once('error', error => { clearTimeout(timer); fail(error); });
    child.once('close', code => {
      clearTimeout(timer);
      if (code === 0) done((combine ? output + '\n' + errors : output).trim());
      else fail(new Error(program + ' exit=' + code + ' ' + (errors + ' ' + output).replaceAll(password, '[redacted]').slice(-3200)));
    });
    child.stdin.on('error', e => { if (e.code !== 'EPIPE') fail(e); });
    child.stdin.end(input);
  });
}

const docker = (args, options) => run('docker', args, options);
function sql(port, query, user = 'root', timeout = 4000) {
  return run(mysql, ['--no-defaults', '--default-character-set=utf8mb4', '--protocol=TCP', '-h127.0.0.1', '-P' + port, '-u' + user, '-N', '-B',
    '--connect-timeout=2', '--skip-reconnect'], { input: query + ';\n', timeout });
}

async function poll(check, seconds, label) {
  const until = performance.now() + seconds * 1000;
  let last;
  while (performance.now() < until) {
    abort.signal.throwIfAborted();
    try { const value = await check(); if (value) return value; } catch (reason) {
      if (reason.nonRetryable) throw reason;
      last = reason;
    }
    await delay(200, undefined, { signal: abort.signal });
  }
  throw new Error(label + ' timed out' + (last ? ': ' + last.message : ''));
}

async function addressList() {
  const leases = [];
  try {
    while (leases.length < (httpMode ? 7 : 3)) {
      const server = createServer();
      await new Promise((res, rej) => server.once('error', rej).listen(0, '127.0.0.1', res));
      leases.push(server);
    }
    for (let base = 35660; base <= 35740; base += 5) {
      const range = [];
      try {
        for (let offset = 0; offset < 4; offset++) {
          const server = createServer();
          await new Promise((res, rej) => server.once('error', rej).listen(base + offset, '127.0.0.1', res));
          range.push(server);
        }
        return { ports: leases.map(s => s.address().port), router: base };
      } catch (error) {
        if (error.code !== 'EADDRINUSE') throw error;
      } finally {
        for (const server of range) await new Promise(res => server.close(res));
      }
    }
    throw new Error('Missing isolated MySQL Router port range');
  } finally { for (const server of leases) await new Promise(res => server.close(res)); }
}

async function adminJs(port, code) {
  const path = join(scratch, 'setup.js');
  fs.writeFileSync(path, code);
  return run(shell, ['--no-defaults', '--no-wizard', '--js', '--uri=mysql://root@127.0.0.1:' + port,
    '--passwords-from-stdin', '--file', path], { input: password + '\n', timeout: 100000 });
}

async function failureDiagnostics() {
  const diagnostics = {};
  for (const name of ownedNodes) {
    try {
      const row = await docker(['ps', '-aq', '--filter', 'label=' + label, '--filter', 'name=^/' + name + '$'], { cleanup: true, timeout: 2500 });
      if (!/^[a-f0-9]{12,64}$/.test(row)) continue;
      diagnostics[name.slice(-2)] = await docker(['inspect', '-f',
        '{{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} error={{.State.Error}}', row], { cleanup: true, timeout: 2500 });
      const logs = await docker(['logs', '--tail', '15', row], { cleanup: true, timeout: 2500, combine: true });
      diagnostics[name.slice(-2)] += '\n' + logs.replaceAll(password, '[redacted]').slice(-1400);
    } catch (error) { diagnostics[name.slice(-2)] = error.message.slice(-200); }
  }
  const routerLogs = [join(scratch, 'router.log'), join(scratch, 'router', 'log', 'mysqlrouter.log')];
  for (const p of routerLogs) {
    if (fs.existsSync(p)) diagnostics[basename(p)] = fs.readFileSync(p, 'utf8').slice(-1200).replaceAll(password, '[redacted]');
  }
  return diagnostics;
}

async function provision() {
  const selected = await addressList();
  mysqlPorts = selected.ports.slice(0, 3);
  routerPort = selected.router;
  results.mysqlImageId = await docker(['image', 'inspect', 'mysql:8.0', '-f', '{{.Id}}']);
  results.routerVersion = await run(router, ['--version']);
  results.shellVersion = await run(shell, ['--version']);
  const anchor = id + '-net';
  await docker(['run', '--pull=never', '-d', '--name', anchor, '--label', label, '--restart=no', '--read-only',
    '--memory=24m', '--memory-swap=24m', '--pids-limit=16', ...mysqlPorts.flatMap(p => ['-p', '127.0.0.1:' + p + ':' + p]),
    '--entrypoint', 'sleep', 'mysql:8.0', httpMode ? '720' : '480']);
  for (const [i, name] of ownedNodes.entries()) {
    const port = mysqlPorts[i];
    await docker(['run', '--pull=never', '-d', '--name', name, '--label', label, '--restart=no',
      '--network', 'container:' + anchor, '--memory=736m', '--memory-swap=736m', '--cpus=1', '--pids-limit=180',
      '--tmpfs', '/var/lib/mysql:rw,nosuid,mode=1777,size=224m', '--log-driver=local', '--log-opt', 'max-size=256k', '--log-opt', 'max-file=1', '--log-opt', 'compress=false',
      '-e', 'MALLOC_ARENA_MAX=2', '-e', 'MYSQL_ROOT_PASSWORD', '-e', 'MYSQL_ROOT_HOST=%', '-e', 'MYSQL_INITDB_SKIP_TZINFO=1', 'mysql:8.0',
      '--port=' + port, '--report-port=' + port, '--report-host=127.0.0.1', '--mysqlx=OFF', '--server-id=' + (11 + i),
      '--gtid-mode=ON', '--enforce-gtid-consistency=ON', '--log-bin=mysql-bin', '--sync-binlog=1', '--log-replica-updates=ON',
      '--innodb-flush-log-at-trx-commit=1', '--innodb-doublewrite=OFF', '--innodb-buffer-pool-size=48M', '--innodb-redo-log-capacity=32M',
      '--performance-schema-digests-size=128', '--max-connections=48', '--table-open-cache=128', '--table-definition-cache=400',
      '--thread-cache-size=4', '--innodb-log-buffer-size=2M', '--binlog-transaction-dependency-tracking=WRITESET',
      '--plugin-load-add=group_replication.so', '--loose-group-replication-start-on-boot=OFF', '--loose-group-replication-message-cache-size=128M']);
    await poll(() => sql(port, 'SELECT 1').then(s => s === '1'), 45, 'MySQL startup');
    const created = await sql(port, "SHOW DATABASES");
    assert.deepEqual(created.split(/\r?\n/).sort(), ['information_schema', 'mysql', 'performance_schema', 'sys']);
    await sql(port, 'RESET MASTER');
  }
  const address = p => "'127.0.0.1:" + p + "'";
  const options = "{communicationStack:'XCOM',gtidSetIsComplete:true,localAddress:'127.0.0.1:35001'," +
    "ipAllowlist:'127.0.0.1',consistency:'BEFORE_ON_PRIMARY_FAILOVER',exitStateAction:'READ_ONLY',expelTimeout:0,autoRejoinTries:0}";
  const add = [1, 2].map(i => 'c.addInstance(' + address(mysqlPorts[i]) +
    ",{recoveryMethod:'incremental',localAddress:'127.0.0.1:" + (35001 + i) + "',ipAllowlist:'127.0.0.1'});").join('\n');
  await adminJs(mysqlPorts[0], "const c=dba.createCluster('couponha'," + options + ');\n' + add);
  await sql(mysqlPorts[0], "CREATE DATABASE orders_drill; CREATE TABLE orders_drill.orders(id VARCHAR(64) PRIMARY KEY, flags INT NOT NULL);" +
    " CREATE USER 'ha_app'@'%' IDENTIFIED BY '" + password + "'; GRANT SELECT,INSERT,UPDATE ON orders_drill.* TO 'ha_app'@'%'");
  const routerDir = join(scratch, 'router');
  await run(router, ['--bootstrap', 'root@127.0.0.1:' + mysqlPorts[0], '--directory', routerDir, '--conf-base-port', String(routerPort),
    '--conf-bind-address=127.0.0.1', '--disable-rest', '--connect-timeout=2'], { input: password + '\n', timeout: 40000 });
  const descriptor = fs.openSync(join(scratch, 'router.log'), 'a');
  try {
    routerProc = spawn(router, ['-c', join(routerDir, 'mysqlrouter.conf')], { windowsHide: true, cwd: routerDir, env,
      stdio: ['ignore', descriptor, descriptor] });
    routerProc.once('error', error => abort.abort(error));
  } finally { fs.closeSync(descriptor); }
  await poll(() => sql(routerPort, 'SELECT COUNT(*) FROM orders_drill.orders', 'ha_app').then(s => s === '0'), 20, 'Stable writer endpoint');
  phase('stable Router endpoint ready');
  if (httpMode) {
    const [, , , redisPort, orderPort, gatewayPort, kafkaPort] = selected.ports;
    const redisImage = 'redis:7.2-alpine';
    results.redisImageId = await docker(['image', 'inspect', redisImage, '-f', '{{.Id}}']);
    await docker(['run', '--pull=never', '-d', '--name', id + '-redis', '--label', label, '--restart=no',
      '-p', '127.0.0.1:' + redisPort + ':6379', '--memory=64m', '--memory-swap=64m', '--cpus=0.5', '--pids-limit=64',
      '--tmpfs', '/data:rw,nosuid,mode=1777,size=12m', '-e', 'REDIS_PASSWORD', redisImage, 'sh', '-c',
      'exec redis-server --save "" --appendonly no --maxmemory 32mb --requirepass "$REDIS_PASSWORD"']);
    business = businessClient({ scratch, redisPort, orderPort, gatewayPort, kafkaPort, routerPort, signal: abort.signal, poll, sql, env });
    results.http = business.state;
  }
}

const member = "SELECT CONCAT(@@server_uuid,'|',MEMBER_ROLE,'|',MEMBER_STATE,'|',@@super_read_only,'|',@@group_replication_consistency)" +
  ' FROM performance_schema.replication_group_members WHERE MEMBER_ID=@@server_uuid';
const view = 'SELECT VIEW_ID FROM performance_schema.replication_group_member_stats WHERE MEMBER_ID=@@server_uuid';
const put = key => "INSERT INTO orders_drill.orders(id,flags) VALUES('" + key + "',1) ON DUPLICATE KEY UPDATE flags=flags; SELECT @@server_uuid";
const idsQuery = 'SELECT id,flags FROM orders_drill.orders ORDER BY id';

async function openPool(oldUuid) {
  const artifacts = ['com/zaxxer/HikariCP/5.0.1/HikariCP-5.0.1.jar',
    'com/mysql/mysql-connector-j/8.3.0/mysql-connector-j-8.3.0.jar', 'org/slf4j/slf4j-api/2.0.13/slf4j-api-2.0.13.jar'];
  const repo = process.env.BENCH_M2_REPOSITORY || join(homedir(), '.m2', 'repository');
  const classpath = artifacts.map(a => fs.realpathSync(join(repo, a))).join(delimiter);
  const settings = { warmConnections: 2, maxPool: 2, acquireMs: 1600, validationMs: 750, socketMs: 1200,
    attemptedKey: 'after-pool', driver: 'Connector/J 8.3.0', pool: 'HikariCP 5.0.1', attempts: [] };
  results.jdbc = settings;
  poolProc = spawn(javaExecutable(env), ['-Xmx48m', '-XX:MaxMetaspaceSize=80m', '-XX:ActiveProcessorCount=1',
    ...javaScratchOptions(scratch),
    '-cp', classpath, '--source', '17', join(__dirname, 'MysqlHaPoolProbe.java'), String(routerPort), oldUuid],
    { windowsHide: true, env: isolatedJavaEnvironment(env, scratch, { keepMysqlPassword: true }), cwd: scratch, signal: abort.signal });
  const lines = createInterface({ input: poolProc.stdout });
  let ready = false, failure = '', stderr = '', confirmed, start = 0;
  poolProc.stderr.setEncoding('utf8').on('data', s => { stderr = (stderr + s).slice(-1500); });
  poolProc.stdin.on('error', e => { if (e.code !== 'EPIPE') failure = e.message; });
  poolProc.once('error', e => { failure = e.message; });
  poolProc.once('close', code => { if (code !== 0) failure = 'Hikari process ' + code + ': ' + stderr; });
  lines.on('line', line => {
    if (line === 'READY') ready = true;
    if (line.startsWith('UNCONFIRMED ')) settings.attempts.push({ ms: Math.round(performance.now() - start), sqlStateAndCode: line.slice(12) });
    if (line.startsWith('COMMITTED ')) {
      confirmed = line.slice(10);
      settings.firstConfirmedMs = Math.round(performance.now() - start);
    }
  });
  function healthy(value) {
    if (failure) throw new Error(failure.replaceAll(password, '[redacted]'));
    return value;
  }
  await poll(() => healthy(ready), 12, 'Two existing JDBC connections to original primary');
  return {
    resume(t) { start = t; poolProc.stdin.end('GO\n'); },
    confirm() { return poll(() => healthy(confirmed), 65, 'First JDBC commit using the prewarmed pool'); }
  };
}

async function holdApplier(port) {
  const session = spawn(mysql, ['--no-defaults', '--protocol=TCP', '-h127.0.0.1', '-P' + port, '-uroot',
    '-N', '-B', '--unbuffered', '--skip-reconnect'], { windowsHide: true, env, cwd: scratch, signal: abort.signal });
  let ready;
  const observed = new Promise((res, rej) => {
    ready = setTimeout(() => rej(new Error('Timed out taking replica read lock')), 6000);
    let output = '';
    session.stdout.setEncoding('utf8').on('data', s => { output += s; if (output.includes('LOCK_HELD')) res(); });
    session.once('error', rej);
    session.once('close', code => rej(new Error('Replica read lock session ended: ' + code)));
  });
  session.stderr.resume();
  session.stdin.on('error', () => {});
  session.stdin.write("LOCK TABLES orders_drill.orders READ; SELECT 'LOCK_HELD';\n");
  try { await observed; } catch (error) { session.kill(); throw error; } finally { clearTimeout(ready); }
  return () => new Promise(done => {
    if (session.exitCode !== null || session.signalCode !== null) { done(); return; }
    session.once('close', done);
    session.stdin.end();
  });
}

async function laggedRecovery(primary, members) {
  const locks = [];
  const lag = { staleCandidates: 0 };
  results.laggedCandidate = lag;
  const replicas = [0, 1, 2].filter(n => n !== primary);
  try {
    for (const n of replicas) locks.push(await holdApplier(mysqlPorts[n]));
    assert.equal(await sql(routerPort, put('before-lag'), 'ha_app'), members[primary].split('|')[0]);
    const fence = await sql(mysqlPorts[primary], "SELECT REPLACE(@@GLOBAL.gtid_executed,CHAR(10),'')");
    assert.match(fence, /^[\da-f:,-]+$/);
    const applied = p => sql(p, "SELECT GTID_SUBSET('" + fence + "',@@GLOBAL.gtid_executed)");
    for (const n of replicas) {
      if (await applied(mysqlPorts[n]) === '0') lag.staleCandidates++;
      assert.equal(await sql(mysqlPorts[n], "SELECT COUNT(*) FROM orders_drill.orders WHERE id='before-lag'", 'ha_app'), '0');
    }
    assert.equal(lag.staleCandidates, 2);
    phase('two lagged candidates verified');
    await docker(['pause', ownedNodes[primary]]);
    const started = performance.now();
    await poll(async () => {
      for (const index of replicas) {
        const state = await sql(mysqlPorts[index], member);
        if (state.includes('|PRIMARY|')) { lag.electedCandidate = index; return true; }
      }
      return false;
    }, 38, 'Election while both replica appliers are behind');
    lag.electionObservedMs = Math.round(performance.now() - started);
    phase('lagged candidate elected');
    const candidate = mysqlPorts[lag.electedCandidate];
    assert.equal(await applied(candidate), '0');
    await assert.rejects(sql(candidate, "SELECT id FROM orders_drill.orders WHERE id='before-lag'", 'ha_app', 1200));
    lag.staleReadWithheld = true;
    await assert.rejects(sql(routerPort, put('after-lag'), 'ha_app', 1200));
    lag.staleWriteUnconfirmed = true;
    lag.applierReleasedMs = Math.round(performance.now() - started);
    for (const release of locks.splice(0)) await release();
    const uuid = await poll(() => sql(routerPort, put('after-lag'), 'ha_app', 1800), 25, 'Stable endpoint after appliers catch up');
    assert.equal(uuid, members[lag.electedCandidate].split('|')[0]);
    assert.equal(await applied(candidate), '1');
    assert.equal(await sql(routerPort, "SELECT COUNT(*) FROM orders_drill.orders WHERE id IN ('before-lag','after-lag')", 'ha_app'), '2');
    lag.firstConfirmedMs = Math.round(performance.now() - started);
    lag.confirmedSubsetAfterCatchup = true;
  } finally { for (const release of locks) await release(); }
  return lag.electedCandidate;
}

async function fault() {
  const topology = await Promise.all(mysqlPorts.map(p => sql(p, member)));
  results.initialTopology = topology;
  const old = topology.findIndex(s => s.includes('|PRIMARY|ONLINE|0|'));
  assert.ok(old >= 0 && topology.filter(s => s.includes('|SECONDARY|ONLINE|1|')).length === 2);
  const oldUuid = topology[old].split('|')[0];
  assert.ok(topology.every(s => s.endsWith('BEFORE_ON_PRIMARY_FAILOVER')));
  results.originalView = await sql(mysqlPorts[old], view);
  for (let i = 0; i < 8; i++) {
    const key = 'before-' + i;
    assert.equal(await sql(routerPort, put(key), 'ha_app'), oldUuid);
    results.acknowledgedBefore.push(key);
  }
  if (business) {
    phase('starting isolated gateway and order service');
    await business.prepare(mysqlPorts[old]);
    phase('business payments confirmed before failover');
  }
  const witness = await sql(mysqlPorts[old], "SELECT REPLACE(@@GLOBAL.gtid_executed,CHAR(10),'')");
  assert.match(witness, /^[\da-f:,-]+$/);
  results.confirmedGtidSet = witness;
  const pool = await openPool(oldUuid);
  const start = performance.now();
  await docker(['pause', ownedNodes[old]]);
  results.pauseConfirmedMs = Math.round(performance.now() - start);
  pool.resume(start);
  const recoveredHttp = business?.recover(start, oldUuid);
  recoveredHttp?.catch(() => {});
  const newUuid = await poll(async () => {
    try {
      const uuid = await sql(routerPort, put('after-0'), 'ha_app', 1700);
      assert.notEqual(uuid, oldUuid);
      return uuid;
    } catch (error) {
      results.attempts.push({ ms: Math.round(performance.now() - start), error: error.message.slice(0, 160) });
      throw error;
    }
  }, 55, 'First confirmed write through original endpoint');
  results.firstNewWriteMs = Math.round(performance.now() - start);
  assert.equal(await pool.confirm(), newUuid);
  phase('CLI and existing Hikari pool recovered');
  const next = topology.findIndex(s => s.startsWith(newUuid + '|'));
  assert.ok(next >= 0 && next !== old);
  if (business) {
    assert.equal(await recoveredHttp, newUuid);
    await business.verify(mysqlPorts[next]);
    await business.stop();
    phase('gateway payments and three-table accounting verified');
  }
  results.newView = await sql(mysqlPorts[next], view);
  assert.notEqual(results.newView, results.originalView);
  results.checks.confirmedGtidSubset = await sql(mysqlPorts[next], "SELECT GTID_SUBSET('" + witness + "',@@GLOBAL.gtid_executed)") === '1';
  assert.ok(results.checks.confirmedGtidSubset);
  const expected = ['after-0', 'after-pool', ...results.acknowledgedBefore].sort().map(key => key + '\t1').join('\n');
  assert.equal((await sql(routerPort, idsQuery, 'ha_app')).replaceAll('\r', ''), expected);
  results.checks.matchedAfterPromotion = results.acknowledgedBefore.length + 2;
  await docker(['unpause', ownedNodes[old]]);
  await poll(() => sql(mysqlPorts[old], 'SELECT @@super_read_only').then(s => s === '1'), 35, 'Former primary fencing');
  await assert.rejects(sql(mysqlPorts[old], put('stale-writer'), 'ha_app'), /1290|offline mode|read.only/i);
  results.checks.formerWriterRejected = true;
  const oldHost = "'127.0.0.1:" + mysqlPorts[old] + "'";
  const restored = await sql(mysqlPorts[old], member);
  if (!restored.includes('|SECONDARY|ONLINE|1|')) {
    await sql(mysqlPorts[old], 'STOP GROUP_REPLICATION; SET GLOBAL super_read_only=ON', 'root', 16000);
    await adminJs(mysqlPorts[next], "dba.getCluster().rejoinInstance(" + oldHost + ");");
  }
  await poll(() => sql(mysqlPorts[old], member).then(s => s.includes('|SECONDARY|ONLINE|1|')), 30, 'Former primary rejoins as secondary');
  await poll(() => sql(mysqlPorts[old], idsQuery, 'ha_app').then(s => s.replaceAll('\r', '') === expected), 10, 'Recovered member caught up');
  results.checks.rejoinedMemberMatched = results.acknowledgedBefore.length + 2;
  phase('former primary fenced and rejoined');
  const electedAfterLag = await laggedRecovery(next, topology);
  const sole = [0, 1, 2].find(i => i !== next && i !== electedAfterLag);
  await docker(['pause', ownedNodes[electedAfterLag]]);
  const minorityStart = performance.now();
  const refusals = [];
  for (let i = 0; i < 3; i++) {
    try { await sql(routerPort, put('quorum-attempt'), 'ha_app', 2100); throw new Error('Minority acknowledged write'); }
    catch (error) { if (error.message === 'Minority acknowledged write') throw error; refusals.push(error.message.slice(0, 140)); }
    await delay(1300, undefined, { signal: abort.signal });
  }
  const minority = await sql(mysqlPorts[sole], 'SELECT @@super_read_only');
  assert.equal(minority, '1');
  await assert.rejects(sql(mysqlPorts[sole], put('direct-minority'), 'ha_app', 2500), /1290|offline mode|read.only/i);
  results.checks.minority = { observedMs: Math.round(performance.now() - minorityStart), survivingNodes: 1, readOnly: true,
    acknowledged: 0, endpointFailures: refusals };
}

async function main() {
  fs.mkdirSync(dirname(scratch), { recursive: true });
  fs.mkdirSync(scratch, { recursive: false });
  const clock = setInterval(guard, 300);
  const timeout = setTimeout(() => abort.abort(new Error('Drill deadline exceeded')), httpMode ? 625000 : 395000);
  try {
    guard();
    assert.ok(results.minimumFreeGiB >= floor + (httpMode ? 3.5 : 2), 'Insufficient host memory');
    phase('provisioning');
    await provision();
    phase('injecting fault');
    await fault();
    phase('completed');
    results.passed = true;
  } catch (error) {
    results.error = (abort.signal.aborted ? abort.signal.reason.message : error.message).replaceAll(password, '[redacted]');
    if (!abort.signal.aborted) abort.abort(error);
    if (business) results.httpDiagnostics = business.diagnostics();
    results.diagnostics = await failureDiagnostics();
  } finally {
    clearTimeout(timeout);
    clearInterval(clock);
    const stopped = await Promise.allSettled([business?.stop(), stopChild(poolProc), stopChild(routerProc)]);
    const cleanupErrors = stopped.filter(result => result.status === 'rejected').map(result => result.reason.message);
    try {
      const cleanupNodes = [...ownedNodes].reverse().concat(id + '-net');
      if (httpMode) cleanupNodes.unshift(id + '-redis');
      for (const name of cleanupNodes) {
        try {
          const row = await docker(['ps', '-aq', '--filter', 'label=' + label, '--filter', 'name=^/' + name + '$'], { cleanup: true });
          if (!row) continue;
          assert.match(row, /^[a-f0-9]{12,64}$/);
          const paused = await docker(['inspect', '-f', '{{.State.Paused}}', row], { cleanup: true });
          if (paused === 'true') await docker(['unpause', row], { cleanup: true });
          await docker(['rm', '-fv', row], { cleanup: true });
        } catch (cleanup) { cleanupErrors.push(name + ' ' + cleanup.message); }
      }
      assert.equal(await docker(['ps', '-aq', '--filter', 'label=' + label], { cleanup: true }), '');
    } catch (cleanup) { cleanupErrors.push(cleanup.message); }
    results.cleanupVerified = cleanupErrors.length === 0;
    if (cleanupErrors.length) {
      results.passed = false;
      results.cleanupError = cleanupErrors.join(' | ');
    }
    results.minimumFreeGiB = +results.minimumFreeGiB.toFixed(3);
    results.completedUtc = new Date().toISOString();
    const actual = fs.realpathSync(scratch);
    assert.equal(dirname(actual), fs.realpathSync(resolve(__dirname, '../../target')));
    assert.equal(basename(actual), id);
    fs.rmSync(actual, { recursive: true, force: true });
    const prefix = httpMode ? 'mysql-ha-http' : 'mysql-ha';
    const report = results.passed ? join(__dirname, prefix + '-results.json') : join(dirname(scratch), prefix + '-last-failure.json');
    fs.writeFileSync(report, JSON.stringify(results, null, 2) + '\n');
    console.log(JSON.stringify({ passed: results.passed, error: results.error, cleanup: results.cleanupVerified,
      freeGiB: results.minimumFreeGiB, firstWriteMs: results.firstNewWriteMs, report }));
  }
  if (!results.passed) process.exitCode = 1;
}

process.once('SIGINT', () => abort.abort(new Error('Interrupted')));
process.once('SIGTERM', () => abort.abort(new Error('Interrupted')));
main().catch(error => { console.error(error.message); process.exitCode = 1; });
