const http = require('node:http');
const { createHmac } = require('node:crypto');
const { setTimeout: sleep } = require('node:timers/promises');
const { createTimeline, evaluateSteadyState } = require('./steady-state.cjs');

const gatewayPort = process.env.CHECKOUT_SECOND_STACK === 'true' ? 24180 : 23180;
const directClaim = process.env.CLAIM_DIRECT === 'true' && process.env.GITHUB_ACTIONS === 'true' &&
  process.env.RUNNER_ENVIRONMENT === 'github-hosted' && process.env.CLAIM_CAPACITY_RUN === 'true';
const port = directClaim ? gatewayPort + 1 : gatewayPort;
const target = process.env.CHECKOUT_SCALE === 'true';
const COST_SUITE = 'component-wallet-cost';
const CAPACITY_SUITE = 'component-wallet-capacity';
const COST_CASES = ['plain', 'held', 'live'];

const destinations = new Map([['coupon', 23181], ['seckill', 23182], ['orders', 23183]]);

function pathPort(path, env, fallback) {
  if (env.CHECKOUT_ROUTE !== 'direct') {
    if (env.CHECKOUT_ROUTE && env.CHECKOUT_ROUTE !== 'gateway') throw new Error('checkout_route');
    return fallback;
  }
  const pairedOrder = env.MODE === 'component-pay' && env.CHECKOUT_SECOND_STACK === 'true'
    && env.CHECKOUT_GATEWAY_PORT === '24180' && /^\/api\/orders\/\d+\/pay-confirmed\?receiptVersion=2$/.test(path);
  if (env.GITHUB_ACTIONS !== 'true' || env.RUNNER_ENVIRONMENT !== 'github-hosted' || env.RUNNER_OS !== 'Linux'
      || env.CHECKOUT_SCALE !== 'true' || env.CLAIM_DIRECT === 'true'
      || (!pairedOrder && (env.CHECKOUT_SECOND_STACK !== 'false' || env.CHECKOUT_GATEWAY_PORT !== '23180'))) {
    throw new Error('direct_scope');
  }
  const route = path.split('?', 1)[0];
  if (!/^\/api\/[a-z0-9/-]+$/.test(route) || route.includes('//')) throw new Error('direct_path');
  const destination = destinations.get(route.split('/')[2]);
  if (!destination) throw new Error('direct_path');
  return pairedOrder ? 24183 : destination;
}
const inflightLimit = target ? 8192 : 512;
const agent = new http.Agent({ keepAlive: true, maxSockets: inflightLimit * 2, maxFreeSockets: target ? 1024 : 256 });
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

function transportError(req, reason, responseStarted) {
  const error = new Error(reason);
  error.phase = responseStarted ? 'response_started' : req.writableFinished ? 'flushed' :
    !req.socket ? 'no_socket' : req.socket.connecting ? 'connecting' : 'writing';
  error.reused = req.reusedSocket === true;
  return error;
}

function failedResponse(status, code, headers) {
  const failure = new Error('http_' + status + '_' + code);
  failure.paymentPressure = status === 429 && code === 429 && headers['x-mall-admission-reason'] === 'payment_pressure';
  return failure;
}

function recordIntakeDecision(counts, claim, buy) {
  const outcome = claim ? (buy ? 'both' : 'claim_only') : (buy ? 'buy_only' : 'neither');
  counts[outcome]++;
}

function request(token, path, method = 'GET', key, body, observeHeaders, observeWrite, trial = null) {
  const headers = { Authorization: 'Bearer ' + token };
  if (key) headers['Idempotency-Key'] = key;
  if (trial && trial.index !== null) headers['X-Bench-Index'] = String(trial.index);
  const payload = body && JSON.stringify(body);
  if (payload) {
    headers['Content-Type'] = 'application/json';
    headers['Content-Length'] = Buffer.byteLength(payload);
  }
  return new Promise((resolve, reject) => {
    let responseStarted = false;
    const req = http.request({ hostname: '127.0.0.1', port: pathPort(path, process.env, port), path, method, headers, agent: trial?.agent ?? agent,
      signal: trial?.clearDeadline ? undefined : AbortSignal.timeout(3000) }, res => {
      responseStarted = true;
      let text = '';
      res.setEncoding('utf8');
      res.on('data', chunk => { text += chunk; });
      res.on('error', () => reject(transportError(req, 'read_error', true)));
      res.on('end', () => {
        let json;
        try { json = JSON.parse(text); } catch { json = {}; }
        const code = Number.isInteger(json?.code) ? json.code : 'invalid';
        if (res.statusCode === 503 && json?.admission === 'NOT_FORWARDED') return reject(new Error('not_forwarded'));
        if (code !== 0 || ![200, 202].includes(res.statusCode)) return reject(failedResponse(res.statusCode, code, res.headers));
        if (observeHeaders) observeHeaders(res.headers);
        resolve(json.data);
      });
    });
    req.on('error', e => reject(transportError(req, e.name === 'AbortError' ? 'timeout' : 'network', responseStarted)));
    if (trial?.clearDeadline) {
      const timer = setTimeout(() => {
        const error = new Error('timeout');
        error.name = 'AbortError';
        req.destroy(error);
      }, 3000);
      req.once('close', () => clearTimeout(timer));
    }
    if (observeWrite) req.once('finish', () => observeWrite(req.reusedSocket === true, req.socket));
    req.end(payload);
  });
}

async function setup(first, total, seconds, templateOnly = false, activityOnly = false, redisIssuance = false) {
  const token = credential(first - 1, 'ADMIN');
  const time = delta => new Date(Date.now() + (28800 + delta) * 1000).toISOString().slice(0, 19).replace('T', ' ');
  const publish = async (path, body) => {
    const resource = path === '/api/coupon/templates' ? 'template' : 'activity';
    const value = await request(token, path, 'POST', null, body)
      .catch(e => { throw new Error('create_' + resource + '_' + e.message); });
    if (!id(value)) throw new Error('invalid_resource');
    await request(token, path + '/' + value + '/publish', 'POST')
      .catch(e => { throw new Error('publish_' + resource + '_' + e.message); });
    return value;
  };
  const template = activityOnly ? null : await publish('/api/coupon/templates', { name: 'Checkout ' + first, type: 1, discountValue: 0.1,
    total, target: 0, perUserLimit: 1, startTime: time(-1200), endTime: time(7200),
    ...(redisIssuance ? { redisIssuance } : {}) });
  if (templateOnly) return { template };
  const activity = await publish('/api/seckill/activities', { name: 'Checkout ' + first, productCode: 'BENCH-' + first,
    productName: 'Benchmark item', seckillPrice: 1, originalPrice: 10, totalStock: total, startTime: time(-60), endTime: time(seconds + 90) });
  return { template, activity };
}

const receiptWaits = [800, 1600, 3200, 6000, 9000];

function emptyOrderResponse(value) {
  if (value == null) return true;
  if (typeof value !== 'object' || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) return false;
  for (const [field, item] of Object.entries(value)) {
    if (['orderId', 'receiptOrderId', 'releaseReason', 'orderStatus', 'stockRestored', 'statusDesc', 'totalAmount'].includes(field)) {
      if (item != null) return false;
    } else if (field === 'seckillPrice') {
      if (item != null && typeof item !== 'string' && !Number.isFinite(item)) return false;
    } else if (!['message', 'productName'].includes(field) || (item != null && typeof item !== 'string')) {
      return false;
    }
  }
  return true;
}

function retryTrace(quick) {
  return { quick, coupon: [], order: [], couponHttp: 0, orderHttp: 0, receiptReads: 0, resultReads: 0,
    couponEarlier: false, orderEarlier: false };
}

function trackPause(trace, name, ms, pause) {
  if (!trace) return pause(ms);
  const start = performance.now();
  return pause(ms).then(() => trace[name].push([start, performance.now(), ms]));
}

function retryTimes(t) {
  const trace = t.trace;
  const duration = list => list.reduce((n, [a, b]) => n + b - a, 0);
  const coupon = duration(trace.coupon);
  const order = duration(trace.order);
  let both = 0;
  for (const [a, b] of trace.coupon) {
    for (const [c, d] of trace.order) both += Math.max(0, Math.min(b, d) - Math.max(a, c));
  }
  const couponLast = t.couponVisible > t.orderVisible;
  const timer = couponLast ? coupon : order;
  const http = couponLast ? trace.couponHttp : trace.orderHttp;
  const other = t.ready - http - timer;
  if (!Number.isFinite(other) || other < -0.001 || both > Math.min(coupon, order) + 0.001) throw new Error('retry_overlap');
  return { timer, http, other: Math.max(0, other), both, coupon, order,
    requested: [...trace.coupon, ...trace.order].reduce((total, part) => total + part[2], 0),
    ready: t.ready, checkout: t.checkout };
}

function retrySummary(rows, quick) {
  const sorted = rows.slice().sort((a, b) => b.checkout - a.checkout);
  const measured = sorted.map(retryTimes);
  const mean = group => group.length ? Object.fromEntries(Object.keys(group[0])
    .map(k => [k, round(group.reduce((n, r) => n + r[k], 0) / group.length)])) : null;
  const slow = measured.slice(0, Math.ceil(measured.length / 100));
  const sum = key => rows.reduce((n, row) => n + Number(row.trace[key]), 0);
  return { quick, count: rows.length, slow_count: slow.length, mean: mean(measured), slow: mean(slow),
    receipt_reads: sum('receiptReads'), result_reads: sum('resultReads'),
    repeated_receipts: rows.filter(t => t.trace.receiptReads >= 2).length,
    repeated_results: rows.filter(t => t.trace.resultReads >= 2).length,
    earlier_receipts: sum('couponEarlier'), earlier_results: sum('orderEarlier') };
}

function claimDelay(index, user, early, quick = false) {
  const base = receiptWaits[index];
  const shift = early && index < 2 ? (index === 0 ? -400 : 400) : 0;
  const move = quick && early ? (index === 1 ? -1200 : index === 2 ? 1200 : 0) : 0;
  return base + shift + move + Math.floor(jitter(user * 31 + 7, index) * Math.min(250, base / 10));
}

function greenSelection(user, first, percent) {
  if (![0, 1, 10, 30, 100].includes(percent)) throw new Error('green_percent');
  return ((user - first) * 37 + 17) % 100 < percent;
}

async function greenStep(send, path, order, key, untilOrder, delay, pause) {
  const controller = new AbortController();
  let ready;
  try {
    ready = await Promise.race([untilOrder, pause(delay, undefined, { signal: controller.signal }).then(() => null)]);
  } finally {
    controller.abort();
  }
  if (!ready) return null;
  order.used = true;
  try {
    return await send('expedite', path + '/expedite?orderId=' + ready + '&preferReceipt=true', 'POST', key);
  } catch (error) {
    if (error.message !== 'expedite_http_200_429' && !/^expedite_http_429_/.test(error.message)) throw error;
    order.throttled = true;
    return null;
  }
}

async function claim(send, template, user, key, trace = null, pause = sleep, green = null) {
  const path = '/api/coupon/claim/' + template;
  const wait = process.env.CHECKOUT_AWAIT_DELIVERY === 'true' && green?.wait !== false ? '&awaitDelivery=true' : '';
  let receipt = await send('claim', path + '/requests?receiptVersion=2' + wait, 'POST', key);
  const coupon = receipt?.claimId;
  const early = process.env.CHECKOUT_EARLY_RECEIPT === 'true';
  for (let i = 0; i <= receiptWaits.length; i++) {
    if (!id(coupon) || receipt?.claimId !== coupon || receipt.userCouponId !== coupon) throw new Error('claim_identity');
    if (receipt.state === 'DELIVERED') return coupon;
    if (receipt.state !== 'PENDING' || i === receiptWaits.length) throw new Error('delivery_incomplete');
    if (i === 1 && trace?.quick && early && wait) trace.couponEarlier = true;
    const delay = claimDelay(i, user, early, trace?.couponEarlier);
    if (green && !green.used) {
      const started = performance.now();
      const expedited = await greenStep(send, path, green, key, green.ready, delay, pause);
      if (expedited) {
        if (expedited.claimId !== coupon || expedited.userCouponId !== coupon ||
            !['PENDING', 'DELIVERED'].includes(expedited.state)) throw new Error('expedite_identity');
        if (expedited.state === 'DELIVERED') return coupon;
      }
      const remaining = delay - (performance.now() - started);
      if (remaining > 0) await pause(remaining);
    } else {
      await trackPause(trace, 'coupon', delay, pause);
    }
    if (trace) trace.receiptReads++;
    receipt = await send('receipt', path + '/receipt?receiptVersion=2', 'GET', key);
  }
}

function orderRetryDelay(index, seed, fastRecheck, orderEarlier) {
  if (index === 0 && fastRecheck) return 100 + Math.floor(150 * jitter(seed, 1));
  const move = orderEarlier ? (index === 0 ? -600 : index === 1 ? 600 : 0) : 0;
  return Math.min(5000, 1000 * 2 ** index) + move + Math.floor(500 * jitter(seed, index + 1));
}

async function buy(send, activity, user, key, waitForCreation = false, pause = sleep, trace = null) {
  const path = '/api/seckill/' + activity;
  let receipt = await send('buy', path + '/buy?receiptVersion=2', 'POST', key);
  const order = receipt?.orderId;
  const accepted = receipt?.state === 'KAFKA_DURABLE_ACCEPTED';
  const wait = waitForCreation && accepted;
  const fastAwaitEnabled = wait && process.env.CHECKOUT_FAST_ORDER_RECHECK === 'true';
  let fastAwaitRecheck = false;
  const seed = user * 31 + 19;
  for (let i = 0; i < 5 && receipt?.state === 'PENDING_CONFIRMATION'; i++) {
    await trackPause(trace, 'order', 200 * (i + 1), pause);
    receipt = await send('admission', path + '/receipt?receiptVersion=2', 'GET', key);
  }
  if (!id(order) || receipt?.orderId !== order || receipt.protocolVersion !== 'redis-kafka-durable-v1'
      || receipt.state !== 'KAFKA_DURABLE_ACCEPTED' || !Number.isInteger(receipt.partition) || receipt.partition < 0
      || receipt.partition >= 8 || !/^\d+$/.test(String(receipt.offset)) || !/^[1-9]\d*:[1-9]\d*:[1-9]\d*$/.test(receipt.allocationToken)) {
    throw new Error('order_receipt');
  }
  if (!wait) await trackPause(trace, 'order', 200 + Math.floor(150 * jitter(seed, 0)), pause);
  for (let i = 0; i < 14; i++) {
    if (trace) trace.resultReads++;
    const awaitResult = (wait && i === 0) || (fastAwaitRecheck && i === 1);
    const localRead = (process.env.SUITE === COST_SUITE || process.env.SUITE === CAPACITY_SUITE)
      && process.env.CHECKOUT_RESULT_READ === 'committed';
    const query = awaitResult ? '&awaitCreation=true' + (localRead ? '&resultVersion=2' : '') : '';
    const value = await send('result', '/api/seckill/result?activityId=' + activity + '&orderId=' + order + query);
    if (value?.releaseReason || (value?.receiptOrderId != null && value.receiptOrderId !== order)
        || (value?.orderId != null && value.orderId !== order)) throw new Error('order_identity');
    if (value?.orderId === order) return receipt;
    const emptyPending = i === 0 && accepted && emptyOrderResponse(value);
    if (fastAwaitEnabled && emptyPending) {
      fastAwaitRecheck = true;
      if (trace) trace.orderEarlier = true;
    } else if (!fastAwaitEnabled && trace?.quick && emptyPending) {
      trace.orderEarlier = true;
    }
    if (i < 13) await trackPause(trace, 'order', orderRetryDelay(i, seed, fastAwaitRecheck, !fastAwaitRecheck && trace?.orderEarlier), pause);
  }
  throw new Error('order_incomplete');
}

function quoteRequest(order, coupon, focused, observed) {
  const payload = focused ? { orderId: order, userCouponId: coupon } : { orderId: order };
  if (focused && observed?.orderId === order && typeof observed.quoteContext === 'string'
      && observed.quoteContext.length > 0 && observed.quoteContext.length <= 2048) {
    payload.quoteContext = observed.quoteContext;
  }
  return payload;
}

async function bind(send, order, coupon, observed) {
  const path = '/api/orders/' + order;
  const focused = process.env.CHECKOUT_FOCUSED_QUOTE === 'true';
  const payload = quoteRequest(order, coupon, focused, observed);
  const quote = await send('quote', '/api/coupon/quote', 'POST', null, payload);
  if (focused && (quote?.availableCoupons?.length !== 1 || quote?.unavailableCoupons?.length !== 0)) {
    throw new Error('focused_quote');
  }
  const choice = quote?.availableCoupons?.find(c => c.userCouponId === coupon);
  if (Number(choice?.payAmount) !== 0.9 || Number(choice?.discountAmount) !== 0.1) throw new Error('price');
  const applied = await send('apply', path + '/apply-coupon', 'POST', null, { userCouponId: coupon });
  if (applied?.couponId !== coupon || Number(applied?.payAmount) !== 0.9) throw new Error('binding');
}

async function pay(send, order, coupon, captured) {
  await bind(send, order, coupon);
  return payBound(send, order, coupon, captured);
}

function checkPageOrder(value, order, buyer, statuses, coupon) {
  if (!value || value.orderId !== order || value.userId !== String(buyer) || !statuses.includes(value.status)) {
    throw new Error('wrong_page_order');
  }
  if (coupon === null) {
    if (value.couponId != null || value.payAmount == null || Number(value.payAmount) !== 1
        || (value.discountAmount != null && Number(value.discountAmount) !== 0)) throw new Error('wrong_page_price');
  } else if (coupon !== undefined) {
    if (!id(coupon) || value.couponId !== coupon || value.payAmount == null || Number(value.payAmount) !== 0.9) {
      throw new Error('wrong_page_price');
    }
  }
}

async function pageList(send, label, order, buyer, statuses) {
  const page = await send(label, '/api/orders');
  if (page?.records?.length !== 1 || page.nextCursor != null) throw new Error('buyer_list');
  checkPageOrder(page.records[0], order, buyer, statuses);
}

async function readTogether(first, second) {
  const results = await Promise.allSettled([first, second]);
  const failed = results.find(row => row.status !== 'fulfilled');
  if (failed) throw failed.reason;
  return results[1].value;
}

async function openPage(send, order, buyer) {
  const detail = await readTogether(pageList(send, 'open_list', order, buyer, [0]),
    send('open_detail', '/api/orders/' + order));
  checkPageOrder(detail, order, buyer, [0]);
  if (detail.couponId != null || Number(detail.totalAmount) !== 1) throw new Error('page_binding');
}

async function readPagePayment(send, order, coupon, config, pending) {
  await readTogether(pageList(send, 'charge_list', order, config.buyer, [0, 1, 3]),
    readPageDetail(send, order, coupon, config, pending));
}

async function readPageDetail(send, order, coupon, config, pending) {
  const path = '/api/orders/' + order;
  const started = performance.now();
  const awaitQuery = pending ? '?awaitPosting=true' + (config.combined ? '&includePayment=true' : '') : '';
  const detail = await send('charge_detail', path + awaitQuery);
  checkPageOrder(detail, order, config.buyer, [0, 1, 3], coupon);
  let current = detail;
  if (current.status !== 1) {
    const early = pending && performance.now() - started < 250;
    const first = 100 + Math.floor(100 * jitter(config.buyer, 0));
    const delays = early ? [first, 1500 - first, 1500, 3000] : [1500, 1500, 1500, 1500];
    for (const delay of delays) {
      const before = performance.now();
      await config.pause(delay);
      config.sleepMs += performance.now() - before;
      current = await send('charge_retry', path);
      checkPageOrder(current, order, config.buyer, [0, 1, 3], coupon);
      if (current.status === 1) break;
    }
    if (current.status !== 1) throw new Error('pending_page');
  }
  const read = async () => {
    const expectedAmount = coupon === null ? 1 : 0.9;
    if (config.combined && current === detail && pending && current.payment != null) {
      assertPaidLedger(current.payment, order, expectedAmount);
      config.embedded = true;
      return;
    }
    const ledger = await send('payment_lookup', path + '/payment');
    assertPaidLedger(ledger, order, expectedAmount);
  };
  if (current === detail) await read();
  else await readTogether(pageList(send, 'settled_list', order, config.buyer, [1]), read());
}

async function payBound(send, order, coupon, captured, wait = process.env.CHECKOUT_AWAIT_POSTING === 'true', page = null) {
  const path = '/api/orders/' + order;
  const plain = coupon === null;
  if (!plain && !id(coupon)) throw new Error('payment_coupon_identity');
  const expectedAmount = plain ? 1 : 0.9;
  const body = plain ? { expectedPayAmount: '1.00', expectedCouponId: 'NONE' }
    : { expectedPayAmount: '0.90', expectedCouponId: coupon };
  const result = await send('pay', path + '/pay-confirmed?receiptVersion=2', 'POST', null, body);
  if (result?.orderId !== order || result.paymentStatus !== 'CAPTURED'
      || !['PAID', 'PENDING'].includes(result.merchantStatus)) throw new Error('capture_identity');
  captured();
  if (page) return readPagePayment(send, order, coupon, page, result.merchantStatus === 'PENDING');
  if (result.merchantStatus === 'PAID') return;
  const deadline = performance.now() + 15000;
  const schedule = [50, 100, 200, 400, 800, 1000, 1500, 2000, 2000, 2000, 2000, 2000];
  for (const [index, delay] of schedule.entries()) {
    const observe = wait && index === 0;
    if (performance.now() + delay >= deadline) break;
    if (!observe) await sleep(delay);
    const ledger = await send('payment_lookup', path + '/payment' + (observe ? '?awaitPosting=true' : ''));
    if (ledger == null) continue;
    assertPaidLedger(ledger, order, expectedAmount);
    if (performance.now() < deadline) return;
  }
  throw new Error('posting_timeout');
}

function assertPaidLedger(ledger, order, expectedAmount = 0.9) {
  if (!ledger || ledger.orderId !== order || ledger.state !== 'PAID' || ledger.reason !== 'SETTLED' || !ledger.paidAt
      || ledger.refundedAt != null || ledger.capturedAmount == null || Number(ledger.capturedAmount) !== expectedAmount
      || ledger.refundedAmount == null || Number(ledger.refundedAmount) !== 0) throw new Error('ledger');
}

async function recoverPayments(first, rows, read, costCase = null) {
  if (costCase !== null && !COST_CASES.includes(costCase)) throw new Error('invalid_cost_case');
  const plain = costCase === 'plain';
  const users = new Set();
  const orders = new Set();
  const coupons = new Set();
  if (!Array.isArray(rows) || rows.length < 1 || rows.length > inflightLimit) throw new Error('recovery_size');
  for (const row of rows) {
    if (!Array.isArray(row) || row.length !== 3) throw new Error('recovery_identity');
    const [user, order, coupon] = row;
    if (!Number.isInteger(user) || user < first || user >= first + (target ? 1000000 : 100000)
        || !id(order) || users.has(user) || orders.has(order)) throw new Error('recovery_identity');
    if (plain) {
      if (coupon !== '0') throw new Error('recovery_identity');
    } else {
      if (!id(coupon) || coupons.has(coupon)) throw new Error('recovery_identity');
      coupons.add(coupon);
    }
    users.add(user);
    orders.add(order);
  }
  let next = 0;
  let confirmed = 0;
  async function check() {
    while (next < rows.length) {
      const [user, order, coupon] = rows[next++];
      const path = '/api/orders/' + order;
      const detail = await read(user, path);
      checkPageOrder(detail, order, user, [1], plain ? null : coupon);
      assertPaidLedger(await read(user, path + '/payment'), order, plain ? 1 : 0.9);
      confirmed++;
    }
  }
  await Promise.all(Array.from({ length: Math.min(rows.length, 4) }, check));
  return { confirmed, reads: confirmed * 2 };
}

async function readDuringWithdrawal(order, read, now, delay, ready, expectedAmount = 0.9) {
  assertPaidLedger(await read(), order, expectedAmount);
  const start = now();
  ready();
  let last = start;
  let seen = 0;
  let consecutive = 0;
  let maxGap = 0;
  const failures = {};
  while (now() - start < 30000) {
    await delay(250);
    try {
      assertPaidLedger(await read(), order, expectedAmount);
      const elapsed = now();
      maxGap = Math.max(maxGap, elapsed - last);
      last = elapsed;
      seen++;
      consecutive++;
    } catch (error) {
      if (!/^(timeout|network|read_error|not_forwarded|http_50[0234]_[a-z0-9_]+)$/.test(error.message)) throw error;
      increment(failures, error.message);
      consecutive = 0;
    }
  }
  const end = now();
  return { seen, failures, consecutive, max_success_gap_ms: round(Math.max(maxGap, end - last)),
    elapsed_ms: round(end - start) };
}

function distribution(values) {
  values.sort((a, b) => a - b);
  const at = p => round(values[Math.ceil(values.length * p) - 1]);
  return { count: values.length, p50: at(0.5), p95: at(0.95), p99: at(0.99) };
}

async function enroll(send, ids, user, key, waitForCreation = false, trace = null, green = null) {
  let ready;
  if (green) green.ready = new Promise(resolve => { ready = resolve; });
  const coupon = claim(send, ids.template, user, key, trace, sleep, green);
  const order = buy(send, ids.activity, user, key, waitForCreation, sleep, trace);
  if (green) order.then(value => ready(value.orderId), () => ready(null));
  const pair = await Promise.allSettled([coupon, order]);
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

function preparationPace(count, seconds, env) {
  if (env.CHECKOUT_BOUND_CAPTURE !== 'true') return env.CHECKOUT_POSTING_PAIR === 'true' ? 8 : 5;
  if (seconds !== 20 || ![200, 800, 3200, 4000].includes(count) || env.CHECKOUT_ROUTE !== 'gateway'
      || env.CHECKOUT_SCALE !== 'false' || env.CHECKOUT_POSTING_PAIR !== 'false'
      || env.CHECKOUT_AWAIT_POSTING !== 'true' || env.CHECKOUT_CAPTURE_PERCENT !== '100') {
    throw new Error('invalid_bound_capture');
  }
  return 8;
}

async function prepare(first, count, seconds) {
  const prepRate = preparationPace(count, seconds, process.env);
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
    const send = async (key, ...args) => {
      increment(requests, key);
      try { return await request(token, ...args); }
      catch (e) { throw new Error('prepare_' + key + '_' + e.message); }
    };
    const job = enroll(send, ids, user, 'checkout-' + ids.template + '-' + user)
      .then(async row => {
        await bind(send, row[1], row[2]);
        rows[i] = row;
      }).catch(e => { error ??= e; }).finally(() => active.delete(job));
    active.add(job);
  }
  await Promise.all(active);
  if (error) throw error;
  validateCohort(rows, first, count);
  return { ...ids, rows, requests, elapsed: round((performance.now() - started) / 1000) };
}

function readinessSplit(rows) {
  if (!rows.length) return null;
  const totals = { overlap: 0, coupon_tail: 0, order_tail: 0, dispatch: 0 };
  let couponLast = 0, orderLast = 0;
  for (const { ready, orderVisible: order, couponVisible: coupon } of rows) {
    if (![ready, order, coupon].every(Number.isFinite) || Math.min(order, coupon) < 0 || ready < Math.max(order, coupon)) {
      throw new Error('invalid_parallel_readiness');
    }
    totals.overlap += Math.min(coupon, order);
    totals.coupon_tail += Math.max(0, coupon - order);
    totals.order_tail += Math.max(0, order - coupon);
    totals.dispatch += ready - Math.max(order, coupon);
    if (coupon > order) couponLast++;
    if (order > coupon) orderLast++;
  }
  return { count: rows.length, coupon_last: couponLast, order_last: orderLast, tied: rows.length - couponLast - orderLast,
    mean_ms: Object.fromEntries(Object.entries(totals).map(([key, value]) => [key, round(value / rows.length)])),
    coupon_ms: distribution(rows.map(r => r.couponVisible)), order_ms: distribution(rows.map(r => r.orderVisible)) };
}

function stageShares(rows) {
  if (rows.length === 0) return null;
  const keys = ['ready', 'quote', 'apply', 'pay', 'postingWait', 'postingRead', 'other', 'checkout'];
  const summarise = list => Object.fromEntries(keys.map(k => [k, round(list.reduce((total, r) => total + r[k], 0) / list.length)]));
  const ordered = rows.slice().sort((a, b) => b.checkout - a.checkout);
  const slow = ordered.slice(0, Math.max(1, Math.ceil(ordered.length / 100)));
  return { samples: rows.length, mean: summarise(ordered), slowest_one_percent_mean: summarise(slow), slow_count: slow.length };
}

function captureStrategy(user, percent) {
  if (!Number.isSafeInteger(user) || user <= 0 || !Number.isInteger(percent) || percent < 0 || percent > 100) {
    throw new Error('capture_group');
  }
  return ((user % 100) * 37) % 100 < percent ? 'guarded' : 'locked';
}

function captureGroups(groups) {
  return Object.fromEntries(Object.entries(groups).map(([key, values]) => {
    const { launched, posted, captured, requests } = values;
    return [key, { launched, posted, captured, attempts: requests.length,
      pay_ms: requests.length ? distribution(requests) : null }];
  }));
}

function readPolicy(index) {
  if (!Number.isSafeInteger(index) || index < 0) throw new Error('invalid_buyer_index');
  return (Math.floor(index / 8) + index) % 2 === 0 ? 'signal' : 'poll';
}

function waitPolicy(user) {
  if (!Number.isSafeInteger(user) || user < 1) throw new Error('invalid_order_buyer');
  return user % 1000 * 137 % 1000 < 500 ? 'long' : 'short';
}

function readinessTrials(orders = ['poll', 'signal']) {
  return Object.fromEntries(['standard', 'extended'].flatMap(coupon =>
    orders.map(order => [coupon + '_' + order,
      { launched: 0, reads: 0, waited: 0, lookups: 0, timings: [] }])));
}

function readinessSummary(cells) {
  const summary = creationSummary(cells);
  for (const [key, cell] of Object.entries(cells)) {
    const timings = cell.timings;
    summary[key].lookups = cell.lookups;
    summary[key].coupon_ms = timings.length ? distribution(timings.map(t => t.couponVisible)) : null;
    summary[key].ready_ms = timings.length ? distribution(timings.map(t => t.ready)) : null;
  }
  return summary;
}

function creationTrials() {
  const arm = () => ({ launched: 0, reads: 0, waited: 0, timings: [] });
  return { poll: arm(), signal: arm() };
}

function creationSummary(trials) {
  return Object.fromEntries(Object.entries(trials).map(([name, row]) => [name, {
    launched: row.launched, paid: row.timings.length, reads: row.reads, waited: row.waited,
    stages_ms: stageShares(row.timings),
    order_ms: row.timings.length ? distribution(row.timings.map(t => t.orderVisible)) : null,
    checkout_ms: row.timings.length ? distribution(row.timings.map(t => t.checkout)) : null,
  }]));
}

function deliveryPlan(env, large, percent) {
  const combined = env.CHECKOUT_DELIVERY_PAIR === 'true';
  if (env.CHECKOUT_COUPON_TRIAL !== 'true') return combined ? 'combined' : 'off';
  if (combined || !large || percent !== 100 || env.CHECKOUT_AWAIT_DELIVERY !== 'true'
      || !['direct', 'gateway'].includes(env.CHECKOUT_ROUTE)) throw new Error('invalid_coupon_trial');
  return 'coupon';
}

function gracePolicy(buyer, coverage = 50) {
  if (!Number.isSafeInteger(buyer) || buyer < 1) throw new Error('invalid_buyer');
  if (coverage !== 50 && coverage !== 100) throw new Error('invalid_grace_coverage');
  return buyer % 100 * 37 % 100 < coverage ? 'extended' : 'standard';
}

function graceTrials() {
  const arm = () => ({ launched: 0, lookups: 0, retried: 0, timings: [] });
  return { standard: arm(), extended: arm() };
}

function graceSummary(trials) {
  return Object.fromEntries(Object.entries(trials).map(([name, row]) => [name, {
    launched: row.launched, paid: row.timings.length, lookups: row.lookups, retried: row.retried,
    stages_ms: stageShares(row.timings),
    coupon_ms: row.timings.length ? distribution(row.timings.map(t => t.couponVisible)) : null,
    checkout_ms: row.timings.length ? distribution(row.timings.map(t => t.checkout)) : null,
  }]));
}

function postingTrials() {
  const arm = () => ({ launched: 0, captured: 0, reads: 0, timings: [] });
  return { poll: arm(), signal: arm() };
}

function postingSummary(trials) {
  return Object.fromEntries(Object.entries(trials).map(([name, row]) => [name, {
    launched: row.launched, captured: row.captured, posted: row.timings.length, reads: row.reads,
    stages_ms: stageShares(row.timings),
    confirmation_ms: row.timings.length ? distribution(row.timings.map(t => t.checkout)) : null,
  }]));
}

function countResultFailure(result, label, code) {
  if (label === 'result' && (code === 'not_forwarded' || /^http_503_/.test(code))) {
    result.client_result_503++;
  }
}

async function closeTemplate(first, template, sendRequest = request, makeCredential = credential) {
  await sendRequest(makeCredential(first - 1, 'ADMIN'), '/api/coupon/templates/' + template + '/terminate', 'POST');
}

function validateCostCohort(cohort, first, count, costCase) {
  if (!COST_CASES.includes(costCase)) throw new Error('invalid_cost_case');
  if (!cohort || typeof cohort !== 'object' || Array.isArray(cohort)
      || !id(cohort.template) || !id(cohort.activity)
      || !cohort.coupons || typeof cohort.coupons !== 'object' || Array.isArray(cohort.coupons)) {
    throw new Error('invalid_cost_cohort');
  }
  const entries = Object.entries(cohort.coupons);
  if (costCase !== 'held') {
    if (entries.length !== 0) throw new Error('invalid_cost_cohort');
    return { template: cohort.template, activity: cohort.activity, coupons: {} };
  }
  if (entries.length !== count) throw new Error('invalid_cost_cohort');
  const seen = new Set();
  const coupons = Object.create(null);
  for (let i = 0; i < count; i++) {
    const key = String(first + i);
    if (!Object.prototype.hasOwnProperty.call(cohort.coupons, key)) throw new Error('invalid_cost_cohort');
    const coupon = cohort.coupons[key];
    if (!id(coupon) || seen.has(coupon)) throw new Error('invalid_cost_cohort');
    seen.add(coupon);
    coupons[key] = coupon;
  }
  return { template: cohort.template, activity: cohort.activity, coupons };
}

async function setupCostCohort(first, total, seconds, costCase, deps = {}) {
  if (!COST_CASES.includes(costCase)) throw new Error('invalid_cost_case');
  if (!Number.isInteger(first) || !Number.isInteger(total) || total < 1 || total > 400
      || !Number.isInteger(seconds) || seconds < 1) {
    throw new Error('invalid_cost_scope');
  }
  const createSetup = deps.setup ?? setup;
  const sendRequest = deps.request ?? request;
  const makeCredential = deps.credential ?? credential;
  const claimCoupon = deps.claim ?? claim;
  const pause = deps.pause ?? sleep;
  const close = deps.closeTemplate ?? ((buyerFirst, tpl) => closeTemplate(buyerFirst, tpl, sendRequest, makeCredential));
  const { template } = await createSetup(first, total, seconds, true, false, true);
  if (!id(template)) throw new Error('invalid_resource');
  try {
    const coupons = {};
    if (costCase === 'held') {
      const seenCoupons = new Set();
      const concurrency = Math.min(total, 8);
      let next = 0;
      let failed = null;
      async function worker() {
        while (!failed && next < total) {
          const user = first + next++;
          const key = 'checkout-' + template + '-' + user;
          const token = makeCredential(user);
          const send = async (label, ...args) => {
            try { return await sendRequest(token, ...args); }
            catch (e) { throw new Error('cost_setup_' + label + '_' + e.message); }
          };
          try {
            const coupon = await claimCoupon(send, template, user, key, null, pause);
            if (!id(coupon) || seenCoupons.has(coupon)) throw new Error('cost_setup_coupon_identity');
            seenCoupons.add(coupon);
            coupons[String(user)] = coupon;
          } catch (err) {
            failed ??= err;
            return;
          }
        }
      }
      await Promise.all(Array.from({ length: concurrency }, worker));
      if (failed) throw failed;
      if (Object.keys(coupons).length !== total) throw new Error('cost_setup_coupons_incomplete');
    }
    const { activity } = await createSetup(first, total, seconds, false, true, false);
    if (!id(activity)) throw new Error('invalid_resource');
    return { template, activity, coupons };
  } catch (error) {
    try { await close(first, template); } catch {}
    throw error;
  }
}

async function drive(first, rate, seconds, ids, prepared = null, cost = null) {
  const percent = Number(process.env.CHECKOUT_CAPTURE_PERCENT ?? '0');
  const groups = Object.fromEntries(['guarded', 'locked'].map(strategy =>
    [strategy, { launched: 0, posted: 0, captured: 0, requests: [] }]));
  if (prepared) validateCohort(prepared, first, rate * seconds);
  const costCase = cost ? cost.case : null;
  if (cost) {
    if (!COST_CASES.includes(costCase) || prepared) throw new Error('invalid_cost_scope');
    validateCostCohort({ template: ids.template, activity: ids.activity, coupons: cost.coupons }, first, rate * seconds, costCase);
  }
  const result = { ...ids, first, rate, seconds, planned: rate * seconds, launched: 0, late: 0, dropped: 0, peak: 0,
    captured: 0, paid: 0, client_result_503: 0, requests: {}, failures: {}, stages: {} };
  if (costCase) result.cost_case = costCase;
  const orders = new Set();
  const coupons = new Set();
  const active = new Set();
  const samples = {};
  const receipts = [];
  const unconfirmed = [];
  const creation = process.env.CHECKOUT_CREATION_PAIR === 'true' ? creationTrials() : null;
  if (creation && prepared) throw new Error('invalid_creation_setup');
  const delivery = deliveryPlan(process.env, target, percent);
  const couponTrial = delivery === 'coupon';
  const walletTrade = (process.env.SUITE === 'component-wallet-trade' || process.env.SUITE === CAPACITY_SUITE)
    && process.env.CHECKOUT_REDIS_ISSUANCE === 'true';
  const traceReady = process.env.CHECKOUT_TRACK_READY === 'true';
  const pacing = process.env.CHECKOUT_RETRY_PACING;
  const firstSignal = process.env.CHECKOUT_FIRST_SIGNAL === 'true';
  if (process.env.CHECKOUT_PRIORITY_TRIAL === 'true') {
    if (pacing !== 'control' || firstSignal || !traceReady) throw new Error('invalid_priority_trial');
  }
  if (process.env.CHECKOUT_PRIORITY_TRIAL === 'true' || (walletTrade && process.env.SUITE === CAPACITY_SUITE)) {
    result.intake_decisions = { both: 0, claim_only: 0, buy_only: 0, neither: 0 };
  }
  if (firstSignal && (!pacing || creation || !traceReady)) throw new Error('invalid_initial_signal');
  if (pacing && (!traceReady || !['control', 'earlier'].includes(pacing) || process.env.CHECKOUT_EARLY_RECEIPT !== 'true')) {
    throw new Error('invalid_retry_pacing');
  }
  if (traceReady && (!couponTrial || creation || prepared || process.env.CHECKOUT_PAGE_MODE)) {
    throw new Error('invalid_readiness_scope');
  }
  const coverage = Number(process.env.CHECKOUT_GRACE_PERCENT ?? 50);
  if (coverage !== 50 && (coverage !== 100 || !couponTrial || creation || process.env.CHECKOUT_ROUTE !== 'gateway')) {
    throw new Error('invalid_grace_coverage');
  }
  const grace = delivery === 'off' ? null : graceTrials();
  if (couponTrial) result.creation_wait_reads = 0;
  const cells = couponTrial && creation && process.env.CHECKOUT_ROUTE === 'gateway' ? readinessTrials() : null;
  if (grace && (prepared || (creation && !cells))) throw new Error('invalid_delivery_setup');
  const waits = process.env.CHECKOUT_ORDER_WAIT_TRIAL === 'true' ? readinessTrials(['short', 'long']) : null;
  if (waits && !cells) throw new Error('invalid_wait_setup');
  const pageMode = process.env.CHECKOUT_PAGE_MODE;
  const pageRuns = pageMode === 'page-pair' || pageMode === 'page-inline';
  const pageSamples = { separate: [], combined: [] };
  const pageAttempts = { separate: 0, combined: 0 };
  if (pageRuns && prepared) throw new Error('invalid_page_setup');
  const trials = prepared && process.env.CHECKOUT_POSTING_PAIR === 'true' ? postingTrials() : null;
  const successful = [];
  const launchLag = [];
  const captureBins = Array(seconds).fill(0);
  result.scope = prepared ? 'bound-payment' : 'journey';
  result.inflight_limit = inflightLimit;
  const green = process.env.CHECKOUT_GREEN_PERCENT === undefined ? null : {
    percent: Number(process.env.CHECKOUT_GREEN_PERCENT), selected: 0, used: 0, throttled: 0,
  };
  if (green && (process.env.CHECKOUT_ROUTE !== 'direct' || prepared ||
      pathPort('/api/coupon/claim/1/expedite', process.env, port) !== 23181)) throw new Error('green_scope');
  const greenNotify = green && process.env.CHECKOUT_GREEN_NOTIFY === 'true';
  if (cost && (creation || delivery !== 'off' || pageRuns || green || traceReady || pacing || firstSignal
      || process.env.CHECKOUT_PRIORITY_TRIAL === 'true')) {
    throw new Error('invalid_cost_scope');
  }
  const timeline = createTimeline(seconds);
  const epochStart = Date.now();
  async function journey(user) {
    const started = performance.now();
    const couponMode = grace ? gracePolicy(user, coverage) : null;
    const selected = green && greenSelection(user, first, green.percent) ? {} : null;
    const greenArm = selected ? 'immediate' : 'ordinary';
    if (selected) green.selected++;
    const enrollment = grace?.[couponMode];
    if (enrollment) enrollment.launched++;
    let lookups = 0;
    const creationMode = creation ? readPolicy(user - first) : null;
    const arm = creation?.[creationMode];
    if (arm) arm.launched++;
    const cell = cells?.[couponMode + '_' + creationMode];
    const windowArm = waits && creationMode === 'signal' ? waits[couponMode + '_' + waitPolicy(user)] : null;
    const observed = windowArm ? [cell, windowArm] : cell ? [cell] : [];
    for (const cohort of observed) cohort.launched++;
    const policy = trials ? readPolicy(user - first) : null;
    const trial = trials?.[policy];
    if (trial) trial.launched++;
    const group = groups[captureStrategy(user, percent)];
    group.launched++;
    const token = credential(user);
    const key = 'checkout-' + ids.template + '-' + user;
    const combined = pageMode === 'page-inline' || (pageMode === 'page-pair' && readPolicy(user - first) === 'signal');
    if (pageRuns) pageAttempts[combined ? 'combined' : 'separate']++;
    const page = pageRuns ? { buyer: user, combined, embedded: false, pause: sleep, sleepMs: 0 } : null;
    const t = { ready: 0, quote: 0, apply: 0, pay: 0, postingRead: 0 };
    if (pacing) t.trace = retryTrace(pacing === 'earlier');
    let paymentAttempt, observedOrder;
    let claimShed = false, buyShed = false;
    const send = async (label, ...args) => {
      increment(result.requests, label);
      timeline.recordHttp();
      const before = performance.now();
      if (enrollment && label === 'receipt') {
        enrollment.lookups++;
        for (const cohort of observed) cohort.lookups++;
        if (++lookups === 1) enrollment.retried++;
      }
      if (couponTrial && label === 'result' && args[0].includes('awaitCreation=true')) result.creation_wait_reads++;
      if (arm && label === 'result') {
        arm.reads++;
        for (const cohort of observed) cohort.reads++;
        if (args[0].endsWith('&awaitCreation=true')) {
          arm.waited++;
          for (const cohort of observed) cohort.waited++;
        }
      }
      try {
        const value = await request(token, ...args);
        if (label === 'result' && process.env.CHECKOUT_QUOTE_CONTEXT === 'true' && value?.orderId) {
          observedOrder = { orderId: value.orderId, quoteContext: value.quoteContext };
        }
        return value;
      } catch (e) {
        if (e.paymentPressure && label === 'claim') claimShed = true;
        if (e.paymentPressure && label === 'buy') buyShed = true;
        countResultFailure(result, label, e.message);
        throw new Error(label + '_' + e.message);
      }
      finally {
        const elapsed = performance.now() - before;
        (samples[label] ??= []).push(elapsed);
        if (t.trace && (label === 'buy' || label === 'admission' || label === 'result')) t.trace.orderHttp += elapsed;
        if (t.trace && (label === 'claim' || label === 'receipt')) t.trace.couponHttp += elapsed;
        if ((arm || traceReady || walletTrade || costCase !== null) && label === 'result') t.orderVisible = performance.now() - started;
        if ((enrollment || walletTrade || costCase === 'live') && (label === 'claim' || label === 'receipt')) t.couponVisible = performance.now() - started;
        if (label === 'pay') group.requests.push(elapsed);
        if (label === 'payment_lookup') {
          t.postingRead += elapsed;
          if (trial) trial.reads++;
        }
        else if (label === 'bind_list') t.apply += elapsed;
        else if (['quote', 'apply', 'pay'].includes(label)) t[label] += elapsed;
      }
    };
    let paid = false;
    try {
      const waitOrder = walletTrade || costCase !== null || greenNotify || firstSignal || delivery === 'combined' || creationMode === 'signal';
      let row;
      if (prepared) {
        row = prepared[user - first];
      } else if (costCase === 'plain') {
        const orderReceipt = await buy(send, ids.activity, user, key, waitOrder, sleep, t.trace);
        row = [user, orderReceipt.orderId, '0', orderReceipt.partition, String(orderReceipt.offset), orderReceipt.allocationToken];
      } else if (costCase === 'held') {
        const preclaimed = cost.coupons[String(user)];
        if (!id(preclaimed)) throw new Error('held_coupon_missing');
        const orderReceipt = await buy(send, ids.activity, user, key, waitOrder, sleep, t.trace);
        row = [user, orderReceipt.orderId, preclaimed, orderReceipt.partition, String(orderReceipt.offset), orderReceipt.allocationToken];
      } else {
        row = await enroll(send, ids, user, key, waitOrder, t.trace, selected);
      }
      const [, orderId, coupon] = row;
      const plain = costCase === 'plain';
      if (plain ? coupon !== '0' : coupons.has(coupon)) throw new Error('duplicate_coupon');
      if (orders.has(orderId)) throw new Error('duplicate_order');
      if (!plain) coupons.add(coupon);
      orders.add(orderId);
      if (!prepared) {
        if (page) await openPage(send, orderId, user);
        t.ready = performance.now() - started;
        (samples.ready ??= []).push(t.ready);
        if (green) (samples[greenArm + '_ready'] ??= []).push(t.ready);
        if (!plain) {
          await bind(send, orderId, coupon, observedOrder);
        }
        observedOrder = undefined;
        if (page) await pageList(send, 'bind_list', orderId, user, [0]);
      }
      let captureTime;
      paymentAttempt = [user, orderId, coupon];
      await payBound(send, orderId, plain ? null : coupon, () => {
        paymentAttempt.push('CAPTURED');
        captureTime = performance.now();
        if (green) {
          (samples.buyer_capture ??= []).push(captureTime - started);
          (samples[greenArm + '_capture'] ??= []).push(captureTime - started);
        }
        result.captured++;
        group.captured++;
        if (trial) trial.captured++;
        const second = Math.floor((captureTime - timeline.start) / 1000);
        if (second >= 0 && second < seconds) captureBins[second]++;
      }, trial ? policy === 'signal' : undefined, page);
      const finished = performance.now();
      const posting = finished - captureTime;
      (samples.posting ??= []).push(posting);
      if (page) t.postingRead = Math.max(0, posting - page.sleepMs);
      t.postingWait = Math.max(0, posting - t.postingRead);
      t.checkout = finished - started;
      t.other = t.checkout - t.ready - t.quote - t.apply - t.pay - posting;
      successful.push(t);
      if (trial) trial.timings.push(t);
      if (arm) arm.timings.push(t);
      for (const cohort of observed) cohort.timings.push(t);
      if (enrollment) enrollment.timings.push(t);
      if (page) pageSamples[combined ? 'combined' : 'separate'].push({ embedded: page.embedded, posting });
      receipts.push(row);
      result.paid++;
      group.posted++;
      (samples.checkout ??= []).push(t.checkout);
      paid = true;
    } catch (e) {
      increment(result.failures, /^[a-z0-9_]{1,68}$/.test(e.message) ? e.message : 'unexpected');
    } finally {
      if (selected?.used) green.used++;
      if (selected?.throttled) green.throttled++;
      if (result.intake_decisions) recordIntakeDecision(result.intake_decisions, claimShed, buyShed);
      if (paymentAttempt && !paid) unconfirmed.push(paymentAttempt);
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
    if (active.size >= inflightLimit) {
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
  if (traceReady || walletTrade || costCase === 'live') result.parallel_ready = readinessSplit(successful);
  if (pacing) result.retry_times = retrySummary(successful, pacing === 'earlier');
  result.capture_groups = captureGroups(groups);
  if (trials) result.posting_groups = postingSummary(trials);
  if (creation) result.creation_groups = creationSummary(creation);
  if (cells) result.readiness_groups = readinessSummary(cells);
  if (waits) result.order_wait_groups = readinessSummary(waits);
  if (grace) result.delivery_groups = graceSummary(grace);
  if (pageRuns) result.page_groups = Object.fromEntries(Object.entries(pageSamples).map(([key, rows]) => [
    key, { launched: pageAttempts[key], paid: rows.length, embedded: rows.filter(x => x.embedded).length,
      posting_ms: rows.length ? distribution(rows.map(x => x.posting)) : null },
  ]));
  if (green) result.green = green;
  result.capture_bins = captureBins;
  result.launch_delay_ms = distribution(launchLag);
  result.receipts = receipts;
  result.unconfirmed = unconfirmed;
  return result;
}

function validPlan(first, rate, seconds, large, step) {
  const cap = large ? 8192 : 640;
  const stride = large ? 1000000 : 100000;
  return Number.isInteger(first) && first >= 500000000 && first <= 600000000 - stride
    && Number.isInteger(rate) && rate >= 1 && rate <= cap
    && [1, 4, 20, 30, 60].includes(seconds) && rate * seconds < stride
    && ((step === 'recover' && rate === 1 && seconds === 1)
      || (large ? step === 'journey' : ['journey', 'prepare', 'bound-payment', 'cost-setup'].includes(step)
        || (step === 'observe' && rate === 1 && seconds === 1)));
}

function costCaseForRun(env, step, rate, seconds) {
  const costSuite = env.SUITE === COST_SUITE;
  const value = env.CHECKOUT_COST_CASE;
  if (!costSuite) {
    if ((value !== undefined && value !== '') || step === 'cost-setup') throw new Error('invalid_cost_scope');
    return null;
  }
  if (!COST_CASES.includes(value)) throw new Error('invalid_cost_case');
  if (env.CHECKOUT_REDIS_ISSUANCE !== 'true' || env.GITHUB_ACTIONS !== 'true' || env.RUNNER_OS !== 'Linux'
      || env.RUNNER_ENVIRONMENT !== 'github-hosted' || env.GITHUB_EVENT_NAME !== 'workflow_dispatch'
      || env.CHECKOUT_GATEWAY_PORT !== '23180' || env.CHECKOUT_SECOND_STACK !== 'false'
      || env.CHECKOUT_SCALE !== 'false' || env.CHECKOUT_ROUTE !== undefined || env.CLAIM_DIRECT === 'true') {
    throw new Error('invalid_cost_scope');
  }
  const single = rate === 1 && seconds === 1;
  if (single && (step === 'recover' || step === 'observe')) return value;
  const allowed = single || (rate === 5 && seconds === 4) || (seconds === 20 && [10, 20].includes(rate));
  if (!['cost-setup', 'journey'].includes(step) || !allowed) throw new Error('invalid_cost_scope');
  return value;
}

function redisIssuanceForSmoke(env, step, rate, seconds) {
  if (env.CHECKOUT_REDIS_ISSUANCE !== 'true') return false;
  if (env.GITHUB_ACTIONS !== 'true' || env.RUNNER_OS !== 'Linux' || env.RUNNER_ENVIRONMENT !== 'github-hosted'
      || env.GITHUB_EVENT_NAME !== 'workflow_dispatch'
      || !['component-wallet-checkout', 'component-wallet-trade', COST_SUITE, CAPACITY_SUITE].includes(env.SUITE)
      || env.CHECKOUT_GATEWAY_PORT !== '23180' || env.CHECKOUT_SECOND_STACK !== 'false'
      || env.CHECKOUT_SCALE !== 'false' || env.CHECKOUT_ROUTE !== undefined || env.CLAIM_DIRECT === 'true') {
    throw new Error('invalid_redis_issuance_scope');
  }
  const single = rate === 1 && seconds === 1;
  if (single && (step === 'recover' || step === 'observe')) return false;
  if (env.SUITE === COST_SUITE) {
    const allowed = (rate === 5 && seconds === 4) || (seconds === 20 && [10, 20].includes(rate));
    if (!['cost-setup', 'journey'].includes(step) || !(single || allowed)) {
      throw new Error('invalid_redis_issuance_scope');
    }
    return true;
  }
  if (env.SUITE === CAPACITY_SUITE && env.CHECKOUT_RESULT_READ !== 'committed') {
    throw new Error('invalid_redis_issuance_scope');
  }
  const trade = env.SUITE === 'component-wallet-trade' || env.SUITE === CAPACITY_SUITE;
  const allowed = trade ? (seconds === 20 && rate === 5) || (seconds === 30 && [10, 20, 40, 80, 160, 320].includes(rate))
    : seconds === 20 && [5, 10].includes(rate);
  if (step !== 'journey' || !(single || allowed)) {
    throw new Error('invalid_redis_issuance_scope');
  }
  return true;
}

async function main() {
  const [first, rate, seconds] = process.argv.slice(2).map(Number);
  const step = process.argv[5] || 'journey';
  if (process.env.GITHUB_ACTIONS !== 'true' || !process.env.JWT_SECRET || Number(process.env.CHECKOUT_GATEWAY_PORT) !== gatewayPort
      || !validPlan(first, rate, seconds, target, step)) throw new Error('limits');
  const costCase = costCaseForRun(process.env, step, rate, seconds);
  const redisIssuance = redisIssuanceForSmoke(process.env, step, rate, seconds);
  if (step === 'cost-setup') {
    const cohort = await setupCostCohort(first, rate * seconds, seconds, costCase);
    process.stdout.write(JSON.stringify(cohort));
    return;
  }
  if (step === 'recover') {
    const rows = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
    const result = await recoverPayments(first, rows, (user, path) => request(credential(user), path), costCase);
    process.stdout.write(JSON.stringify(result));
    return;
  }
  if (step === 'observe') {
    const row = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
    if (row[0] !== first || !id(row[1])) throw new Error('probe_identity');
    const token = credential(first);
    const result = await readDuringWithdrawal(row[1], () => request(token, '/api/orders/' + row[1] + '/payment'),
      () => performance.now(), sleep, () => process.stdout.write('ready\n'), costCase === 'plain' ? 1 : 0.9);
    process.stdout.write(JSON.stringify(result));
    return;
  }
  if (step === 'prepare') {
    process.stdout.write(JSON.stringify(await prepare(first, rate * seconds, seconds)));
    return;
  }
  if (!['journey', 'bound-payment'].includes(step)) throw new Error('workload');
  const cohort = step === 'bound-payment' ? JSON.parse(require('node:fs').readFileSync(0, 'utf8')) : null;
  if (step === 'bound-payment' && !Array.isArray(cohort?.rows)) throw new Error('missing_orders');
  const costCohort = costCase ? validateCostCohort(JSON.parse(require('node:fs').readFileSync(0, 'utf8')), first, rate * seconds, costCase) : null;
  const ids = cohort ? { template: cohort.template, activity: cohort.activity }
    : costCohort ? { template: costCohort.template, activity: costCohort.activity }
    : await setup(first, rate * seconds, seconds, false, false, redisIssuance);
  if (!id(ids.template) || !id(ids.activity)) throw new Error('cohort');
  const result = await drive(first, rate, seconds, ids, cohort?.rows ?? null, costCohort ? { case: costCase, coupons: costCohort.coupons } : null);
  result.template_closed = false;
  try {
    await closeTemplate(first, ids.template);
    result.template_closed = true;
  } catch { result.failures.template_close = 1; }
  process.stdout.write(JSON.stringify(result));
}

if (require.main === module) main().catch(e => {
  console.error(/^[a-z0-9_]{1,68}$/.test(e.message) ? e.message : 'driver_failed');
  process.exitCode = 1;
}).finally(() => agent.destroy());

function idleSockets(required = Infinity) {
  let idle = 0;
  for (const sockets of Object.values(agent.freeSockets)) {
    for (const socket of sockets) {
      if (!socket.destroyed && ++idle >= required) return idle;
    }
  }
  return idle;
}

module.exports = { enroll, drive, closeTemplate, costCaseForRun, validateCostCohort, setupCostCohort, assertPaidLedger, checkPageOrder, greenSelection, recordIntakeDecision, failedResponse, emptyOrderResponse, orderRetryDelay, retrySummary, retryTrace, quoteRequest, readinessSplit, preparationPace, port, pathPort, transportError, credential, request, setup, id, idleSockets, close: () => agent.destroy(), countResultFailure, deliveryPlan, gracePolicy, graceTrials, graceSummary, waitPolicy, readinessTrials, readinessSummary, creationTrials, creationSummary, recoverPayments, openPage, readPagePayment, readPolicy, postingTrials, postingSummary, pay, buy, claim, claimDelay, distribution, evaluateSteadyState, payBound, validateCohort, stageShares, captureStrategy, captureGroups, validPlan, redisIssuanceForSmoke, readDuringWithdrawal };
