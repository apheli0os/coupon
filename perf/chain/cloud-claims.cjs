const { setTimeout: wait, setImmediate: yieldLoop } = require('node:timers/promises');
const { request, credential, setup, id, close, port } = require('./cloud-checkout.cjs');

const wideRates = new Set([2000, 2250, 2500, 3000]);
const rates = new Set([10, 25, 50, 100, 200, 400, 600, 800, 1000, 1100, 1200, 1400, 1600]);

function validate(first, rate, seconds, wide = false) {
  if (!Number.isSafeInteger(first) || first < 800000000 || first > 810000000 ||
      !(rates.has(rate) || (wide && wideRates.has(rate))) || ![15, 30, 60].includes(seconds)) throw new Error('invalid_cohort');
}

function receiptId(receipt) {
  if (!id(receipt?.claimId) || receipt.claimId !== receipt.userCouponId ||
      !['PENDING', 'DELIVERED'].includes(receipt.state)) throw new Error('invalid_receipt');
  return receipt.claimId;
}

async function yieldAtBoundary(due) {
  await yieldLoop();
  while (performance.now() < due) {}
}

async function drive(first, rate, seconds, template, send, now = () => performance.now(), pause = wait, yieldOnce = yieldAtBoundary, wide = false) {
  validate(first, rate, seconds, wide);
  const limit = wide ? 1536 : 256;
  if (!id(template)) throw new Error('invalid_template');
  const path = '/api/coupon/claim/' + template + '/requests?receiptVersion=2';
  const pending = new Set();
  const samples = [];
  const failures = {};
  const transport = {};
  let peak = 0;
  let stop = '';
  let firstError = null;
  let delay = 0;
  const initialCpu = process.cpuUsage();
  const epoch = Date.now();
  const start = now();
  const end = start + seconds * 1000;
  let stopAt = null;
  for (let index = 0; index < rate * seconds && !stop; index++) {
    const due = start + index * 1000 / rate;
    let tick = now();
    while (tick < due && !stop) {
      const remaining = due - tick;
      if (end - tick <= 10 && remaining < 3) await yieldOnce(due);
      else await pause(Math.max(1, Math.floor(remaining)));
      tick = now();
    }
    if (stop) break;
    const sent = now() - start;
    delay = Math.max(delay, sent - index * 1000 / rate);
    if (delay > 100 || pending.size >= limit || sent >= seconds * 1000) {
      stop = pending.size >= limit ? 'inflight' : 'scheduler';
      stopAt = { reason: stop === 'inflight' ? stop : delay > 100 ? 'late' : 'window_end',
        due_ms: due - start, observed_ms: sent, remaining: rate * seconds - index };
      break;
    }
    const user = first + index;
    const sample = [user, sent];
    samples.push(sample);
    const job = send(user, path, 'issue-' + user).then(receiptId).catch(error => {
      const reason = /^(http_\d{3}_(\d+|invalid)|invalid_receipt|timeout|network|read_error|not_forwarded)$/.test(error.message)
        ? error.message : 'other';
      failures[reason] = (failures[reason] || 0) + 1;
      if (['timeout', 'network', 'read_error'].includes(reason)) {
        const phase = ['response_started', 'flushed', 'no_socket', 'connecting', 'writing'].includes(error.phase)
          ? error.phase : 'unknown';
        const label = [reason, phase, error.reused ? 'reused' : 'not_reused'].join('.');
        transport[label] = (transport[label] || 0) + 1;
      }
      if (firstError === null) {
        const observed = now() - start;
        const recent = samples.slice(-512);
        firstError = { reason, observed_ms: Math.round(observed), client_pending: pending.size,
          sent_10ms: recent.filter(s => s[1] > observed - 10).length,
          sent_100ms: recent.filter(s => s[1] > observed - 100).length };
      }
      stop = 'request_failed';
      return null;
    }).then(claim => sample.push(now() - start, claim)).finally(() => pending.delete(job));
    pending.add(job);
    peak = Math.max(peak, pending.size);
  }
  await Promise.all(pending);
  const cpu = process.cpuUsage(initialCpu);
  const busy = (cpu.user + cpu.system) / Math.max(1, (now() - start) * 1000);
  return { epoch, samples, client_limit: limit, client_cpu_cores: busy, peak, failures, transport, stop_at: stopAt, first_error: firstError, stop, delay_ms: Math.round(delay * 1000) / 1000 };
}

async function main() {
  const [first, rate, seconds] = process.argv.slice(2, 5).map(Number);
  const wide = process.env.CLAIM_CAPACITY_RUN === 'true';
  if (wide && process.env.CHECKOUT_SCALE !== 'true') throw new Error('socket_budget');
  validate(first, rate, seconds, wide);
  if (process.env.GITHUB_ACTIONS !== 'true' || !['true', 'false'].includes(process.env.CHECKOUT_SECOND_STACK) ||
      process.env.CHECKOUT_GATEWAY_PORT !== (process.env.CHECKOUT_SECOND_STACK === 'true' ? '24180' : '23180') || !process.env.JWT_SECRET) throw new Error('invalid_environment');
  const expectedPort = Number(process.env.CHECKOUT_GATEWAY_PORT) + (process.env.CLAIM_DIRECT === 'true' ? 1 : 0);
  if (port !== expectedPort) throw new Error('unexpected_listener');
  const { template } = await setup(first, rate * seconds, seconds, true);
  let quotaHeaders = 0;
  const observe = headers => {
    if (Object.hasOwn(headers, 'x-ratelimit-remaining')) quotaHeaders++;
  };
  const result = await drive(first, rate, seconds, template,
    (user, path, key) => request(credential(user), path, 'POST', key, null, observe),
    undefined, undefined, undefined, wide);
  process.stdout.write(JSON.stringify({ template, port, quota_headers: quotaHeaders, ...result }));
}

if (require.main === module) main().catch(error => {
  console.error(/^[a-z0-9_]{1,64}$/.test(error.message) ? error.message : 'driver_failed');
  process.exitCode = 1;
}).finally(close);

module.exports = { validate, drive, receiptId };
