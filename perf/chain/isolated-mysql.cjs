const { randomUUID, randomBytes } = require('node:crypto');
const { execFile, spawn } = require('node:child_process');
const { freemem } = require('node:os');
const { setTimeout: delay } = require('node:timers/promises');
const { promisify } = require('node:util');

const execute = promisify(execFile);
const freeGiB = () => freemem() / 1024 ** 3;
const floor = 4.5;

async function isolatedMysql(work) {
  if (freeGiB() < floor + 1.25) throw new Error('Insufficient memory to start isolated MySQL');
  const name = 'mall-mysql-' + randomUUID();
  const password = randomBytes(32).toString('hex');
  const controller = new AbortController();
  let minimum = freeGiB();
  const timer = setInterval(() => {
    minimum = Math.min(minimum, freeGiB());
    if (minimum < floor + 0.25) controller.abort(new Error('Host memory reserve reached'));
  }, 300);
  const docker = async (args, cleanup = false) => (await execute('docker', args, {
    windowsHide: true, timeout: 30000, signal: cleanup ? undefined : controller.signal,
    env: { ...process.env, MYSQL_ROOT_PASSWORD: password, MYSQL_PWD: password },
  })).stdout.trim();
  let attempted = false;
  try {
    attempted = true;
    await docker(['run', '--pull=never', '-d', '--name', name, '--label', 'mall.drill=' + name,
      '--memory', '560m', '--memory-swap', '560m', '--cpus', '2', '--restart=no', '-p', '127.0.0.1::3306',
      '--tmpfs', '/var/lib/mysql:mode=1777,size=320m', '--tmpfs', '/tmp:mode=1777,size=16m',
      '--log-driver=local', '--log-opt', 'max-size=256k', '--log-opt', 'max-file=1', '--log-opt', 'compress=false',
      '-e', 'MYSQL_ROOT_PASSWORD', '-e', 'MYSQL_ROOT_HOST=%', 'mysql:8.0', '--skip-log-bin',
      '--innodb-doublewrite=OFF', '--innodb-buffer-pool-size=48M', '--innodb-redo-log-capacity=16M',
      '--performance-schema=OFF', '--default-time-zone=+08:00']);
    const port = (await docker(['port', name, '3306/tcp'])).match(/^127\.0\.0\.1:(\d+)$/);
    if (!port) throw new Error('Expected a loopback-only database');
    const env = { ...process.env, MYSQL_HOST: '127.0.0.1', MYSQL_TCP_PORT: port[1], MYSQL_PWD: password, BENCH_MYSQL_USER: 'root' };
    const until = Date.now() + 75000;
    for (;;) {
      controller.signal.throwIfAborted();
      try {
        await docker(['exec', '-e', 'MYSQL_PWD', name, 'mysql', '-uroot', '--host=127.0.0.1', '-Nse', 'SELECT 1']);
        break;
      } catch (error) {
        if (Date.now() >= until) throw error;
        await delay(300);
      }
    }
    const value = await work({
      env, signal: controller.signal,
      run: (program, args, input) => new Promise((resolve, reject) => {
        const child = spawn(program, args, { env, windowsHide: true, signal: controller.signal, stdio: ['pipe', 'pipe', 'pipe'] });
        let output = '', errors = '';
        child.stdout.setEncoding('utf8').on('data', row => { output += row; });
        child.stderr.setEncoding('utf8').on('data', row => { errors = (errors + row).slice(-4000); });
        child.on('error', reject);
        child.stdin.on('error', err => { if (err.code !== 'EPIPE') reject(err); });
        child.on('close', code => code ? reject(new Error(program + ' exited ' + code + ': ' + errors)) : resolve(output));
        child.stdin.end(input);
      }),
    });
    controller.signal.throwIfAborted();
    return { value, minimum_free_gib: Number(minimum.toFixed(3)) };
  } finally {
    try {
      if (attempted) {
        const owned = await docker(['ps', '-aq', '--filter', 'label=mall.drill=' + name], true);
        if (owned) {
          if (!/^[a-f0-9]{12,64}$/.test(owned)) throw new Error('Multiple matching drill containers');
          await docker(['rm', '-fv', owned], true);
        }
        if (await docker(['ps', '-aq', '--filter', 'label=mall.drill=' + name], true)) throw new Error('MySQL cleanup failed');
      }
    } finally {
      clearInterval(timer);
    }
  }
}

module.exports = { isolatedMysql };
