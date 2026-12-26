const { setTimeout: wait } = require('node:timers/promises');
const { request, credential, id, port, close } = require('./cloud-checkout.cjs');

async function replay(template, rows, send, repeat, ready, pause = wait, now = () => performance.now()) {
  if (!id(template) || !Array.isArray(rows) || rows.length !== 8 ||
      !rows.every(([user, claim], i) => user === 800000000 + i && id(claim)) ||
      new Set(rows.map(row => row[1])).size !== rows.length) throw new Error('invalid_replay');
  const base = '/api/coupon/claim/' + template;
  const verify = async (row, write) => {
    const [user, expected] = row;
    const response = await send(user, base + (write ? '/requests' : '/receipt') + '?receiptVersion=2',
      write ? 'POST' : 'GET', 'issue-' + user);
    if (response?.claimId !== expected || response.userCouponId !== expected || response.state !== 'DELIVERED')
      throw new Error('foreign_receipt');
  };
  await verify(rows[0], false);
  if (!repeat) {
    await Promise.all(rows.map(row => verify(row, true)));
    return { matched: rows.length };
  }
  ready();
  const start = now();
  let seen = 0;
  let consecutive = 0;
  let last = start;
  let gap = 0;
  let failures = 0;
  while (now() - start < 30000 && seen < 150) {
    try {
      await verify(rows[seen % rows.length], false);
      gap = Math.max(gap, now() - last);
      last = now();
      consecutive++;
    } catch (error) {
      if (!/^(network|timeout|read_error|http_50[234]_(invalid|[0-9]+))$/.test(error.message)) throw error;
      consecutive = 0;
      failures++;
    }
    seen++;
    await pause(200);
  }
  return { seen, failures, consecutive, max_gap_ms: Math.round(Math.max(gap, now() - last)), elapsed_ms: Math.round(now() - start) };
}

async function main() {
  if (process.env.GITHUB_ACTIONS !== 'true' || process.env.RUNNER_ENVIRONMENT !== 'github-hosted' ||
      !process.env.JWT_SECRET || !['true', 'false'].includes(process.env.CHECKOUT_SECOND_STACK) ||
      port !== (process.env.CHECKOUT_SECOND_STACK === 'true' ? 24180 : 23180) ||
      process.env.CHECKOUT_GATEWAY_PORT !== String(port)) throw new Error('invalid_environment');
  const input = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
  const result = await replay(input.template, input.rows,
    (user, path, method, key) => request(credential(user), path, method, key),
    input.observe === true, () => process.stdout.write('ready\n'));
  process.stdout.write(JSON.stringify(result));
}

if (require.main === module) main().catch(() => {
  process.stderr.write('issuer_replay_failed\n');
  process.exitCode = 1;
}).finally(close);

module.exports = { replay };
