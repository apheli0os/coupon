const http = require('node:http');
const { createHmac } = require('node:crypto');
const { setTimeout: sleep } = require('node:timers/promises');
const { createTimeline, evaluateSteadyState } = require('./steady-state.cjs');

const agent = new http.Agent({ keepAlive: true, maxSockets: 1024, maxFreeSockets: 256 });
const id = v => typeof v === 'string' && /^[1-9]\d{0,18}$/.test(v);
const round = n => Number(n.toFixed(3));
const jitter = (seed, attempt) => Math.abs((seed * 2654435761 + attempt * 1013904223) | 0) % 1000 / 1000;
const increment = (map, key) => { map[key] = (map[key] ?? 0) + 1; };

function credential(userId, role = 'USER') {
  const encode = value => Buffer.from(JSON.stringify(value)).toString('base64url');
  const iat = Math.floor(Date.now() / 1000);
  const data = encode({ alg: 'HS512' }) + '.' + encode({ sub: String(userId), userId, role, iat, exp: iat + 900, jti: 'load-' + userId });
  return data + '.' + createHmac('sha512', process.env.JWT_SECRET).update(data).digest('base64url');
}

function request(token, path, method = 'GET', key, body) {
  const headers = { Authorization: 'Bearer ' + token };
  if (key) headers['Idempotency-Key'] = key;
  const payload = body && JSON.stringify(body);
  if (payload) {
    headers['Content-Type'] = 'application/json';
    headers['Content-Length'] = Buffer.byteLength(payload);
  }
  return new Promise((resolve, reject) => {
    const req = http.request({ hostname: '127.0.0.1', port: 33180, path, method, headers, agent,
      signal: AbortSignal.timeout(3000) }, res => {
      let text = '';
      res.setEncoding('utf8');
      res.on('data', chunk => { text += chunk; });
      res.on('error', () => reject(new Error('read_error')));
      res.on('end', () => {
        let json;
        try { json = JSON.parse(text); } catch { json = {}; }
        const code = Number.isInteger(json?.code) ? json.code : 'invalid';
        if (res.statusCode === 503 && json?.admission === 'NOT_FORWARDED') return reject(new Error('not_forwarded'));
        if (code !== 0 || ![200, 202].includes(res.statusCode)) return reject(new Error('http_' + res.statusCode + '_' + code));
        resolve(json.data);
      });
    });
    req.on('error', e => reject(new Error(e.name === 'AbortError' ? 'timeout' : 'network')));
    req.end(payload);
  });
}

async function setup(first, total, seconds) {
  const token = credential(first - 1, 'ADMIN');
  const time = delta => new Date(Date.now() + (28800 + delta) * 1000).toISOString().slice(0, 19).replace('T', ' ');
  const publish = async (path, body) => {
    const value = await request(token, path, 'POST', null, body);
    if (!id(value)) throw new Error('invalid_resource');
    await request(token, path + '/' + value + '/publish', 'POST');
    return value;
  };
  const template = await publish('/api/coupon/templates', { name: 'Checkout ' + first, type: 1, discountValue: 0.1,
    total, target: 0, perUserLimit: 1, startTime: time(-1200), endTime: time(7200) });
  const activity = await publish('/api/seckill/activities', { name: 'Checkout ' + first, productCode: 'BENCH-' + first,
    productName: 'Benchmark item', seckillPrice: 1, originalPrice: 10, totalStock: total, startTime: time(-60), endTime: time(seconds + 90) });
  return { template, activity };
}

async function claim(send, template, user, key) {
  const path = '/api/coupon/claim/' + template;
  let receipt = await send('claim', path + '/requests?receiptVersion=2', 'POST', key);
  const coupon = receipt?.claimId;
  const delays = [800, 1600, 3200, 6000, 9000];
  for (let i = 0; i <= delays.length; i++) {
    if (!id(coupon) || receipt?.claimId !== coupon || receipt.userCouponId !== coupon) throw new Error('claim_identity');
    if (receipt.state === 'DELIVERED') return coupon;
    if (receipt.state !== 'PENDING' || i === delays.length) throw new Error('delivery_incomplete');
    await sleep(delays[i] + Math.floor(jitter(user * 31 + 7, i) * Math.min(250, delays[i] / 10)));
    receipt = await send('receipt', path + '/receipt?receiptVersion=2', 'GET', key);
  }
}

async function buy(send, activity, user, key) {
  const path = '/api/seckill/' + activity;
  let receipt = await send('buy', path + '/buy?receiptVersion=2', 'POST', key);
  const order = receipt?.orderId;
  const seed = user * 31 + 19;
  for (let i = 0; i < 5 && receipt?.state === 'PENDING_CONFIRMATION'; i++) {
    await sleep(200 * (i + 1));
    receipt = await send('admission', path + '/receipt?receiptVersion=2', 'GET', key);
  }
  if (!id(order) || receipt?.orderId !== order || receipt.protocolVersion !== 'redis-kafka-durable-v1'
      || receipt.state !== 'KAFKA_DURABLE_ACCEPTED' || !Number.isInteger(receipt.partition) || receipt.partition < 0
      || receipt.partition >= 8 || !/^\d+$/.test(String(receipt.offset)) || !/^[1-9]\d*:[1-9]\d*:[1-9]\d*$/.test(receipt.allocationToken)) {
    throw new Error('order_receipt');
  }
  await sleep(200 + Math.floor(150 * jitter(seed, 0)));
  for (let i = 0; i < 14; i++) {
    const value = await send('result', '/api/seckill/result?activityId=' + activity + '&orderId=' + order);
    if (value?.releaseReason || (value?.receiptOrderId != null && value.receiptOrderId !== order)
        || (value?.orderId != null && value.orderId !== order)) throw new Error('order_identity');
    if (value?.orderId === order) return receipt;
    if (i < 13) await sleep(Math.min(5000, 1000 * 2 ** i) + Math.floor(500 * jitter(seed, i + 1)));
  }
  throw new Error('order_incomplete');
}

async function bind(send, order, coupon) {
  const path = '/api/orders/' + order;
  const quote = await send('quote', '/api/coupon/quote', 'POST', null, { orderId: order });
  const choice = quote?.availableCoupons?.find(c => c.userCouponId === coupon);
  if (Number(choice?.payAmount) !== 0.9 || Number(choice?.discountAmount) !== 0.1) throw new Error('price');
  const applied = await send('apply', path + '/apply-coupon', 'POST', null, { userCouponId: coupon });
  if (applied?.couponId !== coupon || Number(applied?.payAmount) !== 0.9) throw new Error('binding');
}

async function pay(send, order, coupon, captured) {
  await bind(send, order, coupon);
  return payBound(send, order, coupon, captured);
}

async function payBound(send, order, coupon, captured) {
  const path = '/api/orders/' + order;
  const result = await send('pay', path + '/pay-confirmed?receiptVersion=2', 'POST', null,
    { expectedPayAmount: '0.90', expectedCouponId: coupon });
  if (result?.orderId !== order || result.paymentStatus !== 'CAPTURED'
      || !['PAID', 'PENDING'].includes(result.merchantStatus)) throw new Error('capture_identity');
  captured();
  if (result.merchantStatus === 'PAID') return;
  const deadline = performance.now() + 15000;
  for (const delay of [50, 100, 200, 400, 800, 1000, 1500, 2000, 2000, 2000, 2000, 2000]) {
    if (performance.now() + delay >= deadline) break;
    await sleep(delay);
    const ledger = await send('payment_lookup', path + '/payment');
    if (ledger == null) continue;
    if (ledger.orderId !== order || ledger.state !== 'PAID' || ledger.reason !== 'SETTLED' || !ledger.paidAt
        || ledger.refundedAt != null || Number(ledger.capturedAmount) !== 0.9 || ledger.refundedAmount == null
        || Number(ledger.refundedAmount) !== 0) throw new Error('ledger');
    if (performance.now() < deadline) return;
  }
  throw new Error('posting_timeout');
}

function distribution(values) {
  values.sort((a, b) => a - b);
  const at = p => round(values[Math.ceil(values.length * p) - 1]);
  return { count: values.length, p50: at(0.5), p95: at(0.95), p99: at(0.99) };
}

async function enroll(send, ids, user, key) {
  const pair = await Promise.allSettled([claim(send, ids.template, user, key), buy(send, ids.activity, user, key)]);
  for (const item of pair) if (item.status === 'rejected') throw item.reason;
  const { orderId, partition, offset, allocationToken } = pair[1].value;
  return [user, orderId, pair[0].value, partition, String(offset), allocationToken];
}

function validateCohort(rows, first, count) {
  if (!Array.isArray(rows) || rows.length !== count) throw new Error('missing_orders');
  const orders = new Set();
  const coupons = new Set();
  for (const [i, row] of rows.entries()) {
    if (!Array.isArray(row) || row.length !== 6 || row[0] !== first + i || !id(row[1]) || !id(row[2])
        || orders.has(row[1]) || coupons.has(row[2])) throw new Error('invalid_orders');
    orders.add(row[1]);
    coupons.add(row[2]);
  }
}

async function prepare(first, count, seconds) {
  const prepRate = 5;
  const budget = Math.ceil(count / prepRate);
  if (budget + seconds > 540) throw new Error('preparation_deadline');
  const ids = await setup(first, count, seconds + budget + 60);
  const rows = new Array(count);
  const requests = {};
  const started = performance.now();
  let error;
  const active = new Set();
  for (let i = 0; i < count && !error; i++) {
    const due = started + i * 1000 / prepRate;
    while (performance.now() < due) await sleep(Math.max(1, due - performance.now()));
    if (error) break;
    if (active.size >= 128 || performance.now() - due > 1000) {
      error = new Error('preparation_overload');
      break;
    }
    const user = first + i;
    const token = credential(user);
    const send = (key, ...args) => {
      increment(requests, key);
      return request(token, ...args);
    };
    const job = enroll(send, ids, user, 'checkout-' + ids.template + '-' + user)
      .then(async row => {
        await bind(send, row[1], row[2]);
        rows[i] = row;
      }).catch(e => { error = e; }).finally(() => active.delete(job));
    active.add(job);
  }
  await Promise.all(active);
  if (error) throw error;
  validateCohort(rows, first, count);
  return { ...ids, rows, requests, elapsed: round((performance.now() - started) / 1000) };
}

function stageShares(rows) {
  if (rows.length === 0) return null;
  const keys = ['ready', 'quote', 'apply', 'pay', 'postingWait', 'postingRead', 'other', 'checkout'];
  const summarise = list => Object.fromEntries(keys.map(k => [k, round(list.reduce((total, r) => total + r[k], 0) / list.length)]));
  const ordered = rows.slice().sort((a, b) => b.checkout - a.checkout);
  const slow = ordered.slice(0, Math.max(1, Math.ceil(ordered.length / 100)));
  return { samples: rows.length, mean: summarise(ordered), slowest_one_percent_mean: summarise(slow), slow_count: slow.length };
}

async function drive(first, rate, seconds, ids, prepared = null) {
  if (prepared) validateCohort(prepared, first, rate * seconds);
  const result = { ...ids, first, rate, seconds, planned: rate * seconds, launched: 0, late: 0, dropped: 0, peak: 0,
    captured: 0, paid: 0, requests: {}, failures: {}, stages: {} };
  const orders = new Set();
  const coupons = new Set();
  const active = new Set();
  const samples = {};
  const receipts = [];
  const successful = [];
  const launchLag = [];
  const captureBins = Array(seconds).fill(0);
  result.scope = prepared ? 'bound-payment' : 'journey';
  const timeline = createTimeline(seconds);
  const epochStart = Date.now();
  async function journey(user) {
    const started = performance.now();
    const token = credential(user);
    const key = 'checkout-' + ids.template + '-' + user;
    const t = { ready: 0, quote: 0, apply: 0, pay: 0, postingRead: 0 };
    const send = async (label, ...args) => {
      increment(result.requests, label);
      timeline.recordHttp();
      const before = performance.now();
      try { return await request(token, ...args); }
      catch (e) { throw new Error(label + '_' + e.message); }
      finally {
        const elapsed = performance.now() - before;
        (samples[label] ??= []).push(elapsed);
        if (label === 'payment_lookup') t.postingRead += elapsed;
        else if (['quote', 'apply', 'pay'].includes(label)) t[label] += elapsed;
      }
    };
    let paid = false;
    try {
      const row = prepared ? prepared[user - first] : await enroll(send, ids, user, key);
      const [, orderId, coupon] = row;
      if (coupons.has(coupon)) throw new Error('duplicate_coupon');
      if (orders.has(orderId)) throw new Error('duplicate_order');
      coupons.add(coupon);
      orders.add(orderId);
      if (!prepared) {
        t.ready = performance.now() - started;
        (samples.ready ??= []).push(t.ready);
        await bind(send, orderId, coupon);
      }
      let captureTime;
      await payBound(send, orderId, coupon, () => {
        captureTime = performance.now();
        result.captured++;
        const second = Math.floor((captureTime - timeline.start) / 1000);
        if (second >= 0 && second < seconds) captureBins[second]++;
      });
      const finished = performance.now();
      const posting = finished - captureTime;
      (samples.posting ??= []).push(posting);
      t.postingWait = Math.max(0, posting - t.postingRead);
      t.checkout = finished - started;
      t.other = t.checkout - t.ready - t.quote - t.apply - t.pay - posting;
      successful.push(t);
      receipts.push(row);
      result.paid++;
      (samples.checkout ??= []).push(t.checkout);
      paid = true;
    } catch (e) {
      increment(result.failures, /^[a-z0-9_]{1,68}$/.test(e.message) ? e.message : 'unexpected');
    } finally {
      timeline.recordOutcome(paid ? 'paid' : 'failure');
    }
  }
  const end = timeline.start + seconds * 1000;
  for (let index = 0; index < result.planned; index++) {
    const due = timeline.start + index * 1000 / rate;
    while (performance.now() < due) await sleep(Math.max(1, due - performance.now()));
    launchLag.push(performance.now() - due);
    if (performance.now() - due > 100 || performance.now() >= end) {
      result.late++;
      timeline.recordSkipped();
      continue;
    }
    if (active.size >= 512) {
      result.dropped++;
      timeline.recordSkipped();
      continue;
    }
    timeline.recordArrival();
    const job = journey(first + index).finally(() => active.delete(job));
    active.add(job);
    result.peak = Math.max(active.size, result.peak);
    result.launched++;
  }
  while (performance.now() < end) await sleep(Math.max(1, end - performance.now()));
  timeline.markCutoff();
  result.captured_window = result.captured;
  await Promise.all(active);
  result.per_second = timeline.finish();
  result.clock_ms = [epochStart, epochStart + Math.ceil(result.per_second.window_seconds * 1000)];
  result.latency_ms = Object.fromEntries(Object.entries(samples).map(([k, v]) => [k, distribution(v)]));
  result.journey_ms = stageShares(successful);
  result.capture_bins = captureBins;
  result.launch_delay_ms = distribution(launchLag);
  result.receipts = receipts;
  return result;
}

async function main() {
  const [first, rate, seconds] = process.argv.slice(2).map(Number);
  if (process.env.GITHUB_ACTIONS !== 'true' || !process.env.JWT_SECRET
      || !Number.isInteger(first) || first < 500000000 || first > 599900000
      || !Number.isInteger(rate) || rate < 1 || rate > 640 || ![1, 4, 20, 30].includes(seconds)) throw new Error('limits');
  const step = process.argv[5] || 'journey';
  if (step === 'prepare') {
    process.stdout.write(JSON.stringify(await prepare(first, rate * seconds, seconds)));
    return;
  }
  if (!['journey', 'bound-payment'].includes(step)) throw new Error('workload');
  const cohort = step === 'bound-payment' ? JSON.parse(require('node:fs').readFileSync(0, 'utf8')) : null;
  if (step === 'bound-payment' && !Array.isArray(cohort?.rows)) throw new Error('missing_orders');
  const ids = cohort ? { template: cohort.template, activity: cohort.activity } : await setup(first, rate * seconds, seconds);
  if (!id(ids.template) || !id(ids.activity)) throw new Error('cohort');
  const result = await drive(first, rate, seconds, ids, cohort?.rows ?? null);
  result.template_closed = false;
  try {
    await request(credential(first - 1, 'ADMIN'), '/api/coupon/templates/' + ids.template + '/terminate', 'POST');
    result.template_closed = true;
  } catch { result.failures.template_close = 1; }
  process.stdout.write(JSON.stringify(result));
}

if (require.main === module) main().catch(e => {
  console.error(/^[a-z0-9_]{1,68}$/.test(e.message) ? e.message : 'driver_failed');
  process.exitCode = 1;
}).finally(() => agent.destroy());

module.exports = { pay, buy, claim, distribution, evaluateSteadyState, payBound, validateCohort, stageShares };
