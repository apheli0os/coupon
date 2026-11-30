const { execFile, spawn } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { createReadStream, existsSync, mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } = require('node:fs');
const { freemem } = require('node:os');
const { dirname, join, resolve } = require('node:path');
const { setTimeout: wait } = require('node:timers/promises');
const { promisify } = require('node:util');
const { pipeline } = require('node:stream/promises');

const exec = promisify(execFile);
const repo = resolve(__dirname, '../..');
const image = 'apache/kafka:3.7.2';
const jar = join(repo, 'mall-gateway/target/mall-gateway-1.0.0-SNAPSHOT.jar');
const pressure = join(__dirname, 'HeapPressureAgent.java');
const name = 'mall-jvm-oom-' + randomUUID();
const flags = [
  '-Xms64m', '-Xmx144m', '-XX:+ExitOnOutOfMemoryError', '-XX:+UseSerialGC',
  '-XX:ActiveProcessorCount=1', '-XX:MaxDirectMemorySize=48m', '-Dio.netty.eventLoopThreads=2',
];
const app = [
  '-jar', '/probe/gateway.jar', '--spring.profiles.active=local', '--server.port=8080', '--spring.cloud.nacos.discovery.enabled=false',
  '--spring.cloud.nacos.config.enabled=false', '--spring.cloud.service-registry.auto-registration.enabled=false',
  '--mall.gateway.adaptive.kafka.enabled=false', '--management.endpoint.health.probes.enabled=true',
  '--spring.main.banner-mode=off', '--logging.level.root=WARN',
];

async function command(exe, args) {
  return (await exec(exe, args, { windowsHide: true, timeout: 60000, maxBuffer: 1024 * 1024 })).stdout.trim();
}

async function upload(file, destination) {
  const copy = spawn('docker', ['exec', '-i', name, 'sh', '-c', 'cat > "$1"', 'sh', destination],
    { windowsHide: true, timeout: 60000, stdio: ['pipe', 'ignore', 'inherit'] });
  const completed = new Promise((done, fail) => {
    copy.once('error', fail);
    copy.once('close', code => code === 0 ? done() : fail(new Error('tmpfs upload failed: ' + code)));
  });
  await Promise.all([pipeline(createReadStream(file), copy.stdin), completed]);
}

async function run() {
  if (!existsSync(jar)) throw new Error('Package mall-gateway with JDK 17 first');
  const reserve = Number(process.env.BENCH_FREE_GIB || 4.5);
  if (!(reserve > 0)) throw new Error('Invalid BENCH_FREE_GIB');
  let minimumGiB = Infinity;
  function checkMemory(extra = 0) {
    const available = freemem() / 2 ** 30;
    minimumGiB = Math.min(minimumGiB, available);
    if (available < reserve + extra) throw new Error('Host RAM reserve reached');
  }
  checkMemory(0.6);
  await command('docker', ['image', 'inspect', image, '--format', '{{.Id}}']);
  const target = join(repo, 'target');
  mkdirSync(target, { recursive: true });
  const work = mkdtempSync(join(target, 'heap-drill-'));
  const agent = join(work, 'probe.jar');
  const manifest = join(work, 'MANIFEST.MF');
  const tool = base => process.env.JAVA_HOME ? join(process.env.JAVA_HOME, 'bin', base) : base;
  let created = false;
  try {
    writeFileSync(manifest, 'Premain-Class: HeapPressureAgent\r\n\r\n');
    await command(tool('javac'), ['--release', '17', '-d', work, pressure]);
    await command(tool('jar'), ['cfm', agent, manifest, '-C', work, 'HeapPressureAgent.class']);
    const first = ['java', ...flags, '-javaagent:/probe/agent.jar=/probe/trigger', ...app].join(' ');
    const second = ['java', ...flags, ...app].join(' ');
    const supervise = ['while [ ! -f /probe/start ]; do sleep 0.2; done', first,
      'status=$?', 'echo drill_first_exit=$status', 'test -f /probe/trigger && test "$status" -eq 3 || exit "$status"',
      'echo restart_requested', 'exec ' + second].join('; ');
    await command('docker', ['create', '--name', name, '--read-only', '--memory=576m', '--memory-swap=576m',
      '--cpus=1', '--pids-limit=128', '--tmpfs', '/probe:rw,nosuid,size=96m,mode=1777',
      '--tmpfs', '/tmp:rw,nosuid,size=32m,mode=1777', '--log-driver=json-file', '--log-opt=max-size=1m',
      '--log-opt=max-file=1', '-p', '127.0.0.1::8080', '--entrypoint', '/bin/sh', image, '-c', supervise]);
    created = true;
    await command('docker', ['start', name]);
    const port = (await command('docker', ['port', name, '8080/tcp'])).match(/^127\.0\.0\.1:(\d+)$/)?.[1];
    if (!port) throw new Error('Expected a loopback-only application port');
    await upload(jar, '/probe/gateway.jar');
    await upload(agent, '/probe/agent.jar');
    await command('docker', ['exec', name, 'touch', '/probe/start']);
    const origin = Date.now();
    async function healthy() {
      checkMemory();
      try {
        const response = await fetch('http://127.0.0.1:' + port + '/actuator/health/liveness',
          { signal: AbortSignal.timeout(900) });
        return response.ok && (await response.json()).status === 'UP';
      } catch { return false; }
    }
    while (!(await healthy())) {
      if (Date.now() - origin > 120000) throw new Error('First JVM did not reach application liveness');
      await wait(200);
    }
    const injected = Date.now();
    await command('docker', ['exec', name, 'touch', '/probe/trigger']);
    let firstMiss;
    let recovered;
    let failures = 0;
    while (Date.now() - injected < 120000) {
      const ok = await healthy();
      if (!ok) {
        failures++;
        firstMiss ??= Date.now();
      } else if (firstMiss) {
        recovered = Date.now();
        break;
      }
      await wait(150);
    }
    const output = await exec('docker', ['logs', '--timestamps', name], { windowsHide: true, maxBuffer: 2 ** 20 });
    const logs = output.stdout + '\n' + output.stderr;
    const eventTime = pattern => {
      const line = logs.split(/\r?\n/).find(item => pattern.test(item));
      return line ? Date.parse(line.split(' ')[0]) : NaN;
    };
    const oom = eventTime(/OutOfMemoryError: Java heap space/);
    const exit = eventTime(/drill_first_exit=3/);
    const relaunch = eventTime(/restart_requested/);
    const containerOom = await command('docker', ['inspect', '--format', '{{.State.OOMKilled}}', name]);
    if (![oom, exit, relaunch, firstMiss, recovered].every(Number.isFinite) || containerOom !== 'false') {
      throw new Error('Could not confirm heap OOM, first JVM exit, supervisor restart and recovered application liveness');
    }
    const report = { measured_at: new Date().toISOString(), service: 'mall-gateway', image, heap_mib: 144,
      cgroup_memory_mib: 576, cgroup_oom_killed: false, exit_code: 3, failure: 'java.lang.OutOfMemoryError: Java heap space',
      probe: '/actuator/health/liveness', failed_probes: failures, first_start_ms: injected - origin,
      intervention_to_heap_oom_ms: oom - injected, heap_oom_to_exit_ms: exit - oom,
      relaunch_to_liveness_ms: recovered - relaunch, first_failed_probe_to_liveness_ms: recovered - firstMiss,
      injection_to_recovery_ms: recovered - injected, minimum_host_available_gib: +minimumGiB.toFixed(2) };
    writeFileSync(join(__dirname, 'jvm-oom-results.json'), JSON.stringify(report, null, 2) + '\n');
    console.log(JSON.stringify(report));
  } finally {
    try {
      if (created) await command('docker', ['rm', '-f', name]);
    } finally {
      const checked = realpathSync(work);
      if (dirname(checked) === realpathSync(target)) rmSync(checked, { recursive: true, force: true });
    }
  }
}

run().catch(error => { console.error(error.message); process.exitCode = 1; });
