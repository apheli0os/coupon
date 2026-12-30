const { credential, setup, request, id, port, close } = require('./cloud-checkout.cjs');
const { drive, prepareBuyers } = require('./cloud-claims.cjs');

function templateIndex(offset, buckets, templates) {
  return Math.floor(offset / buckets) % templates;
}

function templateDemand(count, buckets, templates) {
  const totals = Array(templates).fill(0);
  for (let i = 0; i < count; i++) totals[templateIndex(i, buckets, templates)]++;
  return totals;
}

async function main() {
  const [operation, cohort, width, lanes, target, ...rest] = process.argv.slice(2);
  const [first, buckets, templates, rate] = [cohort, width, lanes, target].map(Number);
  const seconds = first === 800000000 ? 15 : 30;
  if (port !== 23181 || process.env.RUNNER_OS !== 'Linux' || process.env.RUNNER_ENVIRONMENT !== 'github-hosted'
    || process.env.GITHUB_ACTIONS !== 'true' || process.env.CHECKOUT_SECOND_STACK !== 'false'
    || process.env.CHECKOUT_GATEWAY_PORT !== '23180' || process.env.CHECKOUT_ROUTE || !process.env.JWT_SECRET
    || ![1, 4].includes(buckets) || ![1, 4].includes(templates)
    || !((first === 800000000 && rate === 10) || (first === 800100000 && [100, 200, 400, 800, 1200, 1600].includes(rate)))) {
    throw new Error('invalid_profile');
  }
  if (operation === 'setup' && !rest.length) {
    const quotas = templateDemand(rate * seconds, buckets, templates);
    const ids = [];
    for (let index = 0; index < templates; index++) {
      ids.push((await setup(first - index, quotas[index], seconds, true)).template);
    }
    return ids;
  }
  if (operation !== 'send' || rest.length !== templates || new Set(rest).size !== templates || !rest.every(id)) {
    throw new Error('invalid_template_layout');
  }
  const paths = rest.map(template => `/api/coupon/claim/${template}/requests?receiptVersion=2`);
  const buyers = prepareBuyers(first, rate, seconds, credential);
  let windowStart;
  let observed = 0;
  let late = 0;
  const clock = () => {
    const tick = performance.now();
    windowStart ??= tick;
    return tick;
  };
  const written = () => {
    observed++;
    late += Number(performance.now() - windowStart >= seconds * 1000);
  };
  const send = (user, _path, key) => request(buyers(user), paths[templateIndex(user - first, buckets, templates)],
    'POST', key, null, undefined, written);
  const result = await drive(first, rate, seconds, rest[0], send, clock);
  return { ...result, observed_writes: observed, past_window_writes: late };
}

if (require.main === module) main().then(result => process.stdout.write(JSON.stringify(result))).catch(error => {
  console.error(/^[a-z0-9_]{1,64}$/.test(error.message) ? error.message : 'driver_failed');
  process.exitCode = 1;
}).finally(close);

module.exports = { templateDemand };
