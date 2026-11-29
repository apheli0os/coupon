const { execFile, spawn } = require('node:child_process');
const { promisify } = require('node:util');
const { createInterface } = require('node:readline');
const { performance } = require('node:perf_hooks');
const { randomBytes } = require('node:crypto');
const { freemem, homedir } = require('node:os');
const { join, resolve } = require('node:path');
const fs = require('node:fs');

const execute = promisify(execFile);
const root = resolve(__dirname, '../..');
const prefix = 'mall-kraft-' + randomBytes(6).toString('hex');
const network = prefix + '-net';
const label = 'mall.drill=' + prefix;
const image = 'apache/kafka:3.7.2';
const reserve = 4.5;
const dir = join(root, 'target', prefix);
const client = prefix + '-client';
const brokers = [1, 2, 3].map(i => prefix + '-n' + i);
const clusterId = randomBytes(16).toString('base64url');
const output = join(root, 'target', 'kafka-leader-runs', prefix + '.json');
const archive = process.argv.includes('--archive');
const abort = new AbortController();
const evidence = { started_at: new Date().toISOString(), id: prefix, image, reserve_gib: reserve,
  limits_mib: { broker_each: 448, observer: 192 }, minimum_free_gib: null,
  topic: 'order-failover-probe', partitions: 1, rf: 3, min_isr: 2, producer_acks: 'all',
  idempotent_producer: true, unclean_elections: false, read_isolation: 'read_committed',
  acks: [], reads: [], metadata: [], readiness: [], faults: [], passed: false };
let processProbe;
let injection;
let journal;
let origin;
const t = () => origin == null ? null : Math.round(performance.now() - origin);

function stop(reason) {
  if (abort.signal.aborted) return;
  evidence.faults.push(reason);
  abort.abort(new Error(reason));
  processProbe?.kill();
}

function memory(extra = 0) {
  const free = freemem() / 1024 ** 3;
  evidence.minimum_free_gib = Math.min(evidence.minimum_free_gib ?? free, free);
  if (free < reserve + extra) stop('host-memory-floor');
}

async function docker(args, cleanup = false) {
  const { stdout } = await execute('docker', args, { windowsHide: true, timeout: 18000,
    signal: cleanup ? undefined : abort.signal, maxBuffer: 1024 * 1024 });
  return stdout.trim();
}

async function container(name, memoryMiB, extra) {
  return docker(['run', '--pull=never', '-d', '--name', name, '--network', network, '--label', label,
    '--memory', memoryMiB + 'm', '--memory-swap', memoryMiB + 'm', '--cpus', '1', '--restart=no',
    '--tmpfs', '/etc/kafka/secrets:mode=1777,size=1m', '--tmpfs', '/mnt/shared/config:mode=1777,size=1m',
    '--log-driver=local', '--log-opt', 'max-size=256k', '--log-opt', 'max-file=1', '--log-opt', 'compress=false', ...extra]);
}

async function startBroker(i) {
  const env = {
    CLUSTER_ID: clusterId, KAFKA_NODE_ID: i, KAFKA_PROCESS_ROLES: 'broker,controller',
    KAFKA_CONTROLLER_QUORUM_VOTERS: '1@n1:9093,2@n2:9093,3@n3:9093',
    KAFKA_LISTENERS: 'PLAINTEXT://:9092,CONTROLLER://:9093',
    KAFKA_ADVERTISED_LISTENERS: 'PLAINTEXT://n' + i + ':9092',
    KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER', KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT',
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT',
    KAFKA_LOG_DIRS: '/tmp/kraft-combined-logs', KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false',
    KAFKA_LOG_SEGMENT_BYTES: 4194304, KAFKA_LOG_INDEX_SIZE_MAX_BYTES: 1048576,
    KAFKA_LOG_CLEANER_DEDUPE_BUFFER_SIZE: 4194304,
    KAFKA_NUM_NETWORK_THREADS: 2, KAFKA_NUM_IO_THREADS: 2,
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3, KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3,
    KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2, KAFKA_MIN_INSYNC_REPLICAS: 2,
    KAFKA_HEAP_OPTS: '-Xms96m -Xmx160m',
    KAFKA_JVM_PERFORMANCE_OPTS: '-XX:+UseSerialGC -XX:ActiveProcessorCount=2 -XX:MaxDirectMemorySize=64m',
  };
  await container(brokers[i - 1], 448, ['--network-alias', 'n' + i,
    '--tmpfs', '/tmp/kraft-combined-logs:mode=1777,size=96m', '--tmpfs', '/var/lib/kafka/data:mode=1777,size=8m',
    ...Object.entries(env).flatMap(([k, v]) => ['-e', k + '=' + v]), image]);
}

function receipt(event, key, offset) {
  if (!/^(before|after)-[0-7]$/.test(key) || !/^\d+$/.test(offset)) throw new Error('Invalid probe record');
  const row = { key, offset: Number(offset), ms_from_kill_request: t() };
  if (event === 'ACK') {
    fs.writeSync(journal, JSON.stringify(row) + '\n');
    fs.fsyncSync(journal);
    evidence.acks.push(row);
  } else evidence.reads.push(row);
}

async function killLeader() {
  if (!brokers.includes(evidence.target)) throw new Error('Invalid broker target');
  const identity = await docker(['inspect', '--format', '{{.Id}} {{index .Config.Labels "mall.drill"}}', evidence.target]);
  const [id, owner] = identity.split(' ');
  if (!/^[a-f0-9]{64}$/.test(id) || owner !== prefix) throw new Error('Broker ownership differs');
  origin = performance.now();
  evidence.kill_requested_at = new Date().toISOString();
  await docker(['kill', '--signal=KILL', id]);
  const down = await docker(['inspect', '--format', '{{.State.Running}} {{.State.ExitCode}}', id]);
  if (down !== 'false 137') throw new Error('Leader crash was not verified: ' + down);
  evidence.exit_confirmed_ms = t();
  processProbe.stdin.write('STOPPED\n');
}

function inspectLine(line) {
  if (!line.startsWith('DRILL\t')) return;
  const [, kind, one, two, three] = line.split('\t');
  switch (kind) {
    case 'BOOT':
      evidence.readiness.push({ at: new Date().toISOString(), observed: one });
      break;
    case 'READY':
      if (!['1', '2', '3'].includes(one) || two !== '1,2,3' || evidence.acks.length !== 8) throw new Error('Invalid baseline');
      evidence.initial = { leader: Number(one), isr: two, controller: Number(three) };
      evidence.target = brokers[Number(one) - 1];
      processProbe.stdin.write('WATCH\n');
      break;
    case 'WATCHING':
      injection = killLeader().catch(error => stop(error.message));
      break;
    case 'OBS':
    case 'OBS_ERROR':
      evidence.metadata.push({ observation: kind, leader_or_error: one, isr: two, ms_from_kill_request: t() });
      break;
    case 'SEND':
      if (one === 'after-0') evidence.first_new_send_ms = t();
      break;
    case 'ACK':
    case 'READ':
      receipt(kind, one, two);
      break;
    case 'DONE':
      evidence.survivors = { leader: Number(one), isr: two, controller: Number(three) };
      break;
    default:
      throw new Error('Unknown probe event');
  }
}

async function runProbe() {
  processProbe = spawn('docker', ['exec', '-i', client, 'java', '-Xms16m', '-Xmx64m', '-XX:+UseSerialGC',
    '-XX:ActiveProcessorCount=2', '-XX:MaxDirectMemorySize=32m', '-cp', '/tmp:/opt/kafka/libs/*', 'KafkaLeaderProbe'],
  { windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'] });
  let diagnostics = '';
  processProbe.stderr.on('data', chunk => { diagnostics = (diagnostics + chunk).slice(-3000); });
  processProbe.stdin.on('error', error => { if (error.code !== 'EPIPE') stop(error.message); });
  const lines = createInterface({ input: processProbe.stdout });
  lines.on('line', line => { try { inspectLine(line); } catch (e) { stop(e.message); } });
  const code = await new Promise((res, rej) => { processProbe.once('error', rej); processProbe.once('close', res); });
  await injection;
  if (code !== 0 || !evidence.survivors) throw new Error('Probe did not finish: ' + diagnostics);
  const ack = evidence.acks.find(row => row.key === 'after-0');
  const change = evidence.metadata.find(row => row.observation === 'OBS' && row.ms_from_kill_request != null
    && Number(row.leader_or_error) > 0 && Number(row.leader_or_error) !== evidence.initial.leader);
  if (!ack || !change || evidence.acks.length !== 16 || evidence.reads.length !== 16) throw new Error('Incomplete evidence');
  const saved = fs.readFileSync(join(dir, 'acks.jsonl'), 'utf8').trim().split('\n').map(s => JSON.parse(s));
  const seen = new Map(evidence.reads.map(r => [r.key, r.offset]));
  if (saved.length !== 16 || seen.size !== 16 || saved.some(r => seen.get(r.key) !== r.offset)) throw new Error('External journal differs');
  evidence.new_leader_observed_ms = change.ms_from_kill_request;
  evidence.first_new_ack_ms = ack.ms_from_kill_request;
  evidence.new_write_latency_ms = ack.ms_from_kill_request - evidence.first_new_send_ms;
  evidence.all_acknowledged_records_read = true;
}

async function main() {
  const javac = process.env.BENCH_JAVAC || (process.env.JAVA_HOME ? join(process.env.JAVA_HOME, 'bin', 'javac') : 'javac');
  const api = process.env.BENCH_KAFKA_CLIENTS_JAR ||
    join(homedir(), '.m2/repository/org/apache/kafka/kafka-clients/3.7.2/kafka-clients-3.7.2.jar');
  fs.mkdirSync(dir, { recursive: true });
  journal = fs.openSync(join(dir, 'acks.jsonl'), 'wx');
  const deadline = setTimeout(() => stop('overall-timeout'), 150000);
  const monitor = setInterval(() => memory(0.25), 350);
  let networkAttempted = false;
  try {
    memory(2.5);
    abort.signal.throwIfAborted();
    evidence.image_id = await docker(['image', 'inspect', image, '--format', '{{.Id}}']);
    await execute(javac, ['-J-Xmx96m', '--release', '11', '-proc:none', '-d', dir, '-cp', api,
      join(__dirname, 'KafkaLeaderProbe.java')], { timeout: 15000, signal: abort.signal, windowsHide: true });
    networkAttempted = true;
    await docker(['network', 'create', '--internal', '--label', label, network]);
    for (const n of [1, 2, 3]) await startBroker(n);
    await container(client, 192, ['--tmpfs', '/tmp:mode=1777,size=16m', '--tmpfs', '/var/lib/kafka/data:mode=1777,size=8m',
      '--entrypoint', '/bin/sh', image, '-c', 'exec sleep 190']);
    evidence.broker_dns = (await docker(['exec', client, 'getent', 'hosts', 'n1', 'n2', 'n3'])).split(/\r?\n/);
    const bytecode = fs.readFileSync(join(dir, 'KafkaLeaderProbe.class')).toString('base64');
    await docker(['exec', client, '/bin/sh', '-c', 'printf %s "$1" | base64 -d > /tmp/KafkaLeaderProbe.class && test -s /tmp/KafkaLeaderProbe.class',
      'install-probe', bytecode]);
    await runProbe();
    abort.signal.throwIfAborted();
  } catch (error) {
    if (!abort.signal.aborted) evidence.faults.push(error.message);
  } finally {
    clearTimeout(deadline);
    fs.closeSync(journal);
    if (networkAttempted) {
      try {
        if (evidence.faults.length && !abort.signal.aborted) {
          evidence.broker_diagnostics = [];
          for (const name of brokers) {
            try {
              const owned = await docker(['ps', '-aq', '--filter', 'label=' + label, '--filter', 'name=' + name], true);
              if (!owned || abort.signal.aborted) continue;
              const state = await docker(['inspect', '--format', '{{.State.Status}} OOM={{.State.OOMKilled}} exit={{.State.ExitCode}}', owned], true);
              const { stdout, stderr } = await execute('docker', ['logs', '--tail=180', owned],
                { windowsHide: true, timeout: 2500, maxBuffer: 512 * 1024 });
              const lines = (stdout + '\n' + stderr).split(/\r?\n/).filter(s => /fatal|error|exception|shutting down|denied|unknown host/i.test(s));
              evidence.broker_diagnostics.push({ node: name, state, messages: lines.slice(-12).map(s => s.slice(0, 320)) });
            } catch (error) {
              evidence.broker_diagnostics.push({ node: name, error: error.code || error.name });
            }
          }
        }
        const owned = (await docker(['ps', '-aq', '--filter', 'label=' + label], true)).split(/\s+/).filter(Boolean);
        if (owned.length) await docker(['rm', '-fv', ...owned], true);
        const ownedNetworks = (await docker(['network', 'ls', '-q', '--filter', 'label=' + label], true)).split(/\s+/).filter(Boolean);
        if (ownedNetworks.length) await docker(['network', 'rm', ...ownedNetworks], true);
        const left = await docker(['ps', '-aq', '--filter', 'label=' + label], true);
        const networks = await docker(['network', 'ls', '-q', '--filter', 'label=' + label], true);
        evidence.cleanup_verified = !left && !networks;
        if (!evidence.cleanup_verified) throw new Error('Drill resources remain');
      } catch (error) {
        evidence.faults.push('cleanup: ' + error.message);
      }
    }
    clearInterval(monitor);
    evidence.minimum_free_gib = +evidence.minimum_free_gib.toFixed(3);
    evidence.finished_at = new Date().toISOString();
    evidence.passed = Boolean(evidence.faults.length === 0 && evidence.all_acknowledged_records_read && evidence.cleanup_verified);
    const report = JSON.stringify(evidence, null, 2) + '\n';
    fs.mkdirSync(join(root, 'target', 'kafka-leader-runs'), { recursive: true });
    fs.writeFileSync(output, report, { flag: 'wx' });
    if (archive && evidence.passed) fs.writeFileSync(join(__dirname, 'kafka-leader-results.json'), report);
    for (const name of ['acks.jsonl', 'KafkaLeaderProbe.class']) fs.rmSync(join(dir, name), { force: true });
    fs.rmdirSync(dir);
  }
  console.log(JSON.stringify({ output, passed: evidence.passed, minimum_free_gib: evidence.minimum_free_gib,
    metadata_ms: evidence.new_leader_observed_ms, ack_ms: evidence.first_new_ack_ms, faults: evidence.faults }));
  if (!evidence.passed) process.exitCode = 1;
}

process.once('SIGINT', () => stop('operator-interrupted'));
process.once('SIGTERM', () => stop('operator-interrupted'));
main().catch(error => { console.error(error.message); process.exitCode = 1; });
