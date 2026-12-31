const http = require('node:http');
const { randomBytes } = require('node:crypto');
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const { availableParallelism } = require('node:os');

const endpoint = '/api/coupon/claim/42/requests?receiptVersion=2';

function flushArms(reverse) {
  return reverse ? ['reuse', 'control'] : ['control', 'reuse'];
}

function clientPolicies(suite) {
  if (suite === 'component-wallet-clock') return ['reuse', 'serial'];
  if (suite === 'component-wallet-clock-reverse') return ['serial', 'reuse'];
  if (suite === 'component-wallet-grace') return ['reuse', 'v8-one'];
  if (suite === 'component-wallet-grace-reverse') return ['v8-one', 'reuse'];
  return flushArms(suite.endsWith('-reverse'));
}

function threadOptions(policy) {
  if (policy === 'serial') return ['--single-threaded'];
  return policy === 'v8-one' ? ['--v8-pool-size=1'] : [];
}

function calibrationPlan() {
  return [[1000, 15, 'off'], [4000, 30, 'observe'], [4000, 60, 'observe']];
}

function reply(method, path, key) {
  const match = /^issue-(80[0-9]{7})$/.exec(key);
  if (method !== 'POST' || path !== endpoint || !match) return null;
  const id = match[1];
  return JSON.stringify({ code: 0, data: { state: 'PENDING', claimId: id, userCouponId: id } });
}

function allowed(env) {
  return env.GITHUB_ACTIONS === 'true' && env.RUNNER_ENVIRONMENT === 'github-hosted' && env.RUNNER_OS === 'Linux'
    && env.GITHUB_EVENT_NAME === 'workflow_dispatch'
    && ['component-wallet-clock', 'component-wallet-clock-reverse',
      'component-wallet-intake', 'component-wallet-intake-reverse',
      'component-wallet-grace', 'component-wallet-grace-reverse'].includes(env.SUITE);
}

async function serve() {
  const server = http.createServer((req, res) => {
    const data = reply(req.method, req.url, req.headers['idempotency-key']);
    req.resume();
    if (!data) return res.writeHead(400).end();
    setTimeout(() => res.writeHead(200, { 'Content-Type': 'application/json' }).end(data), 25);
  });
  server.listen(23181, '127.0.0.1');
  await once(server, 'listening');
  try {
    const env = { PATH: process.env.PATH, JWT_SECRET: randomBytes(64).toString('hex'),
      CLAIM_DIRECT: 'true', CHECKOUT_SCALE: 'true', CLAIM_CAPACITY_RUN: 'true', CHECKOUT_SECOND_STACK: 'false' };
    for (const key of ['GITHUB_ACTIONS', 'RUNNER_ENVIRONMENT', 'RUNNER_OS', 'GITHUB_EVENT_NAME', 'SUITE']) {
      env[key] = process.env[key];
    }
    for (const policy of clientPolicies(process.env.SUITE)) {
      const child = spawn('taskset', ['-c', '3', process.execPath, '--expose-gc', '--max-semi-space-size=32',
        ...threadOptions(policy), __filename, 'client', policy], { env, timeout: 116000, stdio: 'inherit' });
      const [status] = await once(child, 'exit');
      if (status !== 0) throw new Error('calibration_failed');
    }
  } finally {
    server.close();
    server.closeAllConnections();
  }
}

async function calibrate() {
  const { close, credential, idleSockets, port } = require('./cloud-checkout.cjs');
  const { drive, prepareBuyers, cohortStride, clientDiagnostics } = require('./cloud-claims.cjs');
  const { submitOnly, traffic } = require('./cloud-direct-wallet.cjs');
  if (port !== 23181 || availableParallelism() !== 1) throw new Error('invalid_calibration_client');
  try {
    const policy = process.argv[3];
    const options = process.execArgv.filter(s => s.startsWith('--v8-pool-size') || s.startsWith('--single-threaded'));
    if (!clientPolicies(process.env.SUITE).includes(policy) || options.join() !== threadOptions(policy).join()) {
      throw new Error('invalid_policy');
    }
    for (const [index, [rate, seconds, mode]] of calibrationPlan().entries()) {
      const first = 800000000 + index * cohortStride;
      const diagnostics = clientDiagnostics('buffer', 'auto', policy !== 'control');
      const clock = traffic(seconds);
      let run;
      try {
        const token = prepareBuyers(first, rate, seconds, credential, 'buffer', rate);
        diagnostics.prepared();
        const send = (user, path, key, write) => submitOnly(token(user), path, key, write, clock);
        run = await drive(first, rate, seconds, '42', send, clock.clock, undefined, undefined,
          true, 'tick', idleSockets, diagnostics, rate, 1.5, false, mode);
      } finally {
        diagnostics.close();
      }
      const latencies = run.samples.map(([user, start, end, id]) => {
        if (id !== String(user)) throw new Error('wrong_synthetic_reply');
        return end - start;
      }).sort((a, b) => a - b);
      if (run.writes.timing.serial_v8 !== (policy === 'serial')) throw new Error('unexpected_v8_profile');
      const complete = !run.stop && !run.writes.past_end && latencies.length === rate * seconds
        && run.writes.observed === latencies.length && clock.counts.pending === latencies.length;
      console.log('Client calibration', JSON.stringify({ rate, seconds, artificial_delay_ms: 25, complete, spin_ms: 1.5,
        mode, policy, timing: run.writes.timing, startup: run.writes.startup, window: run.writes.client_diagnostics.window,
        worst_delay: run.writes.client_diagnostics.worst_delay,
        stop_at: run.stop_at, boundary: run.writes.boundary, end_margin_us: run.writes.end_margin_us,
        sent: latencies.length, peak: run.peak, late: run.writes.past_end, scheduler_ms: run.delay_ms,
        p99_ms: latencies[Math.ceil(latencies.length * .99) - 1], stop: run.stop, cpu: run.client_cpu_cores }));
      if (!complete) break;
    }
  } finally {
    close();
  }
}

async function main() {
  if (!allowed(process.env)) throw new Error('not_hosted_calibration');
  if (process.argv[2] === 'client') await calibrate();
  else if (process.argv.length === 2 && availableParallelism() === 3) await serve();
  else throw new Error('unexpected_calibration_arguments');
}

if (require.main === module) main().catch(() => {
  console.error('Wallet HTTP calibration failed');
  process.exitCode = 1;
});

module.exports = { allowed, reply, calibrationPlan, flushArms, clientPolicies, threadOptions };
