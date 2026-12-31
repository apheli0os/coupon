const http = require('node:http');
const { randomBytes } = require('node:crypto');
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const { availableParallelism } = require('node:os');

const endpoint = '/api/coupon/claim/42/requests?receiptVersion=2';

function calibrationPlan(reverse) {
  const policies = reverse ? ['paced', 'observe'] : ['observe', 'paced'];
  return [[1000, 15, 'off'], ...[4000, 6000, 8000].flatMap(rate =>
    policies.map(mode => [rate, rate === 4000 ? 15 : 30, mode])), [10000, 15, 'paced']];
}

function compareAtSameRate(run, rate, next) {
  return rate === next && !Object.keys(run.failures).length && run.stop === 'scheduler'
    && ['window_end', 'late_write'].includes(run.stop_at?.reason) && run.delay_ms <= 100;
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
    && ['component-wallet-intake', 'component-wallet-intake-reverse'].includes(env.SUITE);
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
    const child = spawn('taskset', ['-c', '3', process.execPath, '--expose-gc', '--max-semi-space-size=32',
      __filename, 'client'], { env, timeout: 210000, stdio: 'inherit' });
    const [status] = await once(child, 'exit');
    if (status !== 0) throw new Error('calibration_failed');
  } finally {
    server.close();
    server.closeAllConnections();
  }
}

async function calibrate() {
  const { close, credential, idleSockets, port } = require('./cloud-checkout.cjs');
  const { drive, prepareBuyers, cohortStride } = require('./cloud-claims.cjs');
  const { submitOnly, traffic } = require('./cloud-direct-wallet.cjs');
  if (port !== 23181 || availableParallelism() !== 1) throw new Error('invalid_calibration_client');
  try {
    const cohorts = calibrationPlan(process.env.SUITE.endsWith('-reverse'));
    let boundaryMiss = false;
    for (const [index, [rate, seconds, mode]] of cohorts.entries()) {
      const first = 800000000 + index * cohortStride;
      const token = prepareBuyers(first, rate, seconds, credential, 'buffer', rate);
      global.gc();
      const clock = traffic(seconds);
      const send = (user, path, key, write) => submitOnly(token(user), path, key, write, clock);
      const run = await drive(first, rate, seconds, '42', send, clock.clock, undefined, undefined,
        true, 'tick', idleSockets, null, rate, 1.5, false, mode);
      const latencies = run.samples.map(([user, start, end, id]) => {
        if (id !== String(user)) throw new Error('wrong_synthetic_reply');
        return end - start;
      }).sort((a, b) => a - b);
      const complete = !run.stop && !run.writes.past_end && latencies.length === rate * seconds
        && run.writes.observed === latencies.length && clock.counts.pending === latencies.length;
      console.log('Client calibration', JSON.stringify({ rate, seconds, artificial_delay_ms: 25, complete, spin_ms: 1.5,
        mode, startup: run.writes.startup,
        stop_at: run.stop_at, boundary: run.writes.boundary, end_margin_us: run.writes.end_margin_us,
        sent: latencies.length, peak: run.peak, late: run.writes.past_end, scheduler_ms: run.delay_ms,
        p99_ms: latencies[Math.ceil(latencies.length * .99) - 1], stop: run.stop, cpu: run.client_cpu_cores }));
      if (boundaryMiss) break;
      if (!complete) {
        if (!compareAtSameRate(run, rate, cohorts[index + 1]?.[0])) break;
        boundaryMiss = true;
      }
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

module.exports = { allowed, reply, calibrationPlan, compareAtSameRate };
