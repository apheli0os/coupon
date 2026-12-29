const driver = require('./cloud-checkout.cjs');
const { timed, classify } = require('./cloud-component.cjs');

const observedEndpoints = new Set(['claim', 'receipt', 'expedite', 'buy', 'result', 'quote', 'apply', 'pay']);

function observeThrottle(totals, label, error) {
  if (observedEndpoints.has(label) && /^(?:http_200_429|http_429_(?:-?\d+|invalid))$/.test(error?.message)) {
    totals[label] = (totals[label] || 0) + 1;
  }
}

function validate(first, rate, seconds, mode, env = {}) {
  const regular = ['existing', 'stages'].includes(mode) && [1, 5, 10, 20, 40, 80, 160].includes(rate)
    && [1, 20].includes(seconds);
  const instant = mode === 'instant' && ((rate === 1 && seconds === 1 || [1, 3, 5].includes(rate) && seconds === 20)
    || [10, 20, 40, 80, 120, 160, 200, 320, 500, 1000].includes(rate) && [30, 60].includes(seconds));
  if ((!regular && !instant) || !Number.isInteger(first) || first < 570000000 || first >= 580000000 ||
      rate * seconds > 60000) throw new Error('invalid_wallet');
  if (env.CHECKOUT_WALLET_PAIR === 'true' && (!instant || rate > 200 || env.CHECKOUT_RECEIPT_PAIR !== 'false' ||
      env.CHECKOUT_AWAIT_DELIVERY !== 'false' || env.CHECKOUT_CAPTURE_PERCENT !== '100' ||
      env.CHECKOUT_QUOTE_CONTEXT !== 'true')) throw new Error('invalid_wallet_pair');
}

function choose(quote, coupon) {
  if (quote?.availableCoupons?.length !== 1 || quote.unavailableCoupons?.length !== 0) throw new Error('selection');
  const item = quote.availableCoupons[0];
  if (item?.userCouponId !== coupon || Number(item.discountAmount) !== 0.1 || Number(item.payAmount) !== 0.9) {
    throw new Error('price');
  }
}

function quoteArm(index) {
  return index % 4 === 0 || index % 4 === 3 ? 'snapshot' : 'lookup';
}

function layoutQuoteArm(index) {
  const tag = quoteArm(index);
  if (Math.floor(index / 8) % 2 === 0) return tag;
  return tag === 'snapshot' ? 'lookup' : 'snapshot';
}

function receiptArm(index) {
  return [0, 1, 6, 7].includes(index % 8) ? 'immediate' : 'wait';
}

async function checkout(buyer, send, ids, key, arm, bind, capture, delivery, receipts) {
  let observed;
  const green = { wait: delivery?.wait };
  const start = performance.now();
  const observe = async (label, ...args) => {
    let result;
    try {
      result = await send(label, ...args);
    } catch (error) {
      if (label === 'expedite' && (error.message === 'http_200_429' || /^http_429_/.test(error.message))) {
        throw new Error('expedite_' + error.message);
      }
      throw error;
    }
    if (label === 'result' && result?.orderId) observed = result;
    if (receipts && (label === 'claim' || label === 'expedite') &&
        (result?.state === 'DELIVERED' || result?.state === 'PENDING')) receipts[label][result.state]++;
    return result;
  };
  let row;
  try {
    row = await driver.enroll(observe, ids, buyer.user, key, true, null, green);
  } finally {
    if (green.used) arm.expedited++;
    if (green.throttled) arm.throttled++;
    if (delivery) {
      delivery.launched++;
      if (arm.snapshot) delivery.snapshots++;
      if (green.used) delivery.expedited++;
      if (green.throttled) delivery.throttled++;
    }
  }
  const [, orderId, coupon, partition, offset, allocationToken] = row;
  buyer.order = { orderId, partition, offset, allocationToken };
  buyer.coupon = coupon;
  const readyTime = performance.now() - start;
  arm.ready.push(readyTime);
  if (delivery) delivery.ready.push(readyTime);
  const payload = driver.quoteRequest(orderId, coupon, true, arm.snapshot ? observed : undefined);
  if (payload.quoteContext) arm.forwarded++;
  const quoteStart = performance.now();
  const quote = await send('quote', '/api/coupon/quote', 'POST', null, payload);
  choose(quote, coupon);
  arm.quote.push(performance.now() - quoteStart);
  const beforeBind = performance.now();
  await bind(buyer, send);
  arm.bind.push(performance.now() - beforeBind);
  const beforePay = performance.now();
  const result = await capture(buyer, send);
  arm.pay.push(performance.now() - beforePay);
  const buyerTime = performance.now() - start;
  arm.buyer.push(buyerTime);
  if (delivery) delivery.buyer.push(buyerTime);
  return result;
}

function summarizeArm(arm) {
  const times = Object.fromEntries(['ready', 'quote', 'bind', 'pay', 'buyer']
    .map(k => [k, arm[k].length ? driver.distribution(arm[k]) : null]));
  return { times, expedited: arm.expedited, throttled: arm.throttled, forwarded: arm.forwarded };
}

async function run(first, rate, seconds, mode) {
  validate(first, rate, seconds, mode, process.env);
  const count = rate * seconds;
  const ids = await driver.setup(first, count, mode === 'instant' ? seconds : seconds * 4 + Math.ceil(count / 20) * 2);
  const arms = Object.fromEntries(['snapshot', 'lookup'].map(name => [name, { snapshot: name === 'snapshot',
    ready: [], quote: [], bind: [], pay: [], buyer: [], forwarded: 0, expedited: 0, throttled: 0 }]));
  const calls = {};
  const throttling = {};
  const clientReceipts = process.env.CHECKOUT_WALLET_PAIR === 'true'
    ? { claim: { PENDING: 0, DELIVERED: 0 }, expedite: { PENDING: 0, DELIVERED: 0 } } : undefined;
  const pair = process.env.CHECKOUT_RECEIPT_PAIR === 'true';
  if (pair && (mode !== 'instant' || process.env.CHECKOUT_AWAIT_DELIVERY !== 'true')) throw new Error('unexpected_pair');
  const delivery = pair ? Object.fromEntries(['immediate', 'wait'].map(k => [k, {
    wait: k === 'wait', launched: 0, snapshots: 0, expedited: 0, throttled: 0, reads: 0, ready: [], buyer: [],
  }])) : null;
  const layout = process.env.CHECKOUT_LAYOUT_PAIR === 'true';
  if (layout && !clientReceipts) throw new Error('invalid_layout');
  const quoteSelection = layout ? layoutQuoteArm : quoteArm;
  const cohort = new Map();
  const reports = {};
  const incomplete = new Error('incomplete');
  const key = user => 'checkout-' + ids.template + '-' + user;
  async function step(name, hz, work) {
    const sample = await timed(first, hz, count / hz, async (user, sent) => {
      const buyer = cohort.get(user) || { user, token: driver.credential(user) };
      cohort.set(user, buyer);
      const send = (label, ...args) => {
        sent();
        calls[label] = (calls[label] || 0) + 1;
        if (delivery && label === 'receipt') delivery[receiptArm(user - first)].reads++;
        return driver.request(buyer.token, ...args).catch(error => {
          observeThrottle(throttling, label, error);
          throw error;
        });
      };
      return work(buyer, send);
    });
    reports[name] = sample;
    if (sample.completed !== count || cohort.size !== count) throw incomplete;
  }
  const create = async (buyer, send) => {
    buyer.order = await driver.buy(send, ids.activity, buyer.user, key(buyer.user), true);
  };
  const quote = async ({ order, coupon }, send) => {
    const value = await send('quote', '/api/coupon/quote', 'POST', null,
      { orderId: order.orderId, userCouponId: coupon });
    choose(value, coupon);
  };
  const bind = async ({ order, coupon }, send) => {
    const result = await send('apply', '/api/orders/' + order.orderId + '/apply-coupon', 'POST', null,
      { userCouponId: coupon });
    if (result?.couponId !== coupon || Number(result.payAmount) !== 0.9) throw new Error('binding');
  };
  const capture = async (buyer, send) => {
    const { order, coupon } = buyer;
    buyer.attempted = true;
    const value = await send('pay', '/api/orders/' + order.orderId + '/pay-confirmed?receiptVersion=2', 'POST', null,
      { expectedCouponId: coupon, expectedPayAmount: '0.90' });
    const result = classify(value, order.orderId);
    buyer.captured = true;
    return result;
  };
  let interrupted = false;
  try {
    if (mode !== 'instant') {
      await step('prepare_coupon', Math.min(40, rate), async (buyer, send) => {
        buyer.coupon = await driver.claim(send, ids.template, buyer.user, key(buyer.user));
      });
    }
    if (mode === 'instant') {
      await step('checkout', rate, (buyer, send) => checkout(buyer, send, ids, key(buyer.user),
        arms[quoteSelection(buyer.user - first)], bind, capture, delivery?.[receiptArm(buyer.user - first)], clientReceipts));
    } else if (mode === 'stages') {
      await step('prepare_order', Math.min(rate, 20), create);
      await step('quote', rate, quote);
      await step('bind', rate, bind);
      await step('capture', rate, capture);
    } else {
      await step('checkout', rate, async (buyer, send) => {
        await create(buyer, send);
        await quote(buyer, send);
        await bind(buyer, send);
        return capture(buyer, send);
      });
    }
  } catch (error) {
    if (error !== incomplete) throw error;
    interrupted = true;
  }
  const { receipts, unconfirmed } = evidence(cohort);
  await driver.request(driver.credential(first - 1, 'ADMIN'), '/api/coupon/templates/' + ids.template + '/terminate', 'POST');
  const split = mode === 'instant' ? { lookup: summarizeArm(arms.lookup), snapshot: summarizeArm(arms.snapshot) } : null;
  if (delivery) {
    for (const group of Object.values(delivery)) {
      for (const k of ['ready', 'buyer']) group[k] = group[k].length ? driver.distribution(group[k]) : null;
    }
  }
  return { ...ids, first, rate, seconds, mode, calls, throttling, split, delivery, layout_balanced: layout, client_receipts: clientReceipts,
    planned: count, receipts, unconfirmed,
    interrupted, reports, template_closed: true };
}

if (require.main === module) {
  if (process.env.MODE !== 'component-wallet' || process.env.CHECKOUT_ROUTE !== 'direct' ||
      driver.pathPort('/api/coupon/quote', process.env, 0) !== 23181) throw new Error('direct_only');
  const [mode, first, rate, seconds] = process.argv.slice(2);
  run(Number(first), Number(rate), Number(seconds), mode).then(row => process.stdout.write(JSON.stringify(row)))
    .catch(e => {
      console.error(/^incomplete_[a-z_]+$/.test(e.message) ? e.message : 'wallet_driver');
      process.exitCode = 1;
    }).finally(() => driver.close());
}

function evidence(cohort) {
  const receipts = [];
  const unconfirmed = [];
  for (const { user, order, coupon, attempted, captured } of cohort.values()) {
    if (captured) receipts.push([user, order.orderId, coupon, order.partition, String(order.offset), order.allocationToken]);
    else if (attempted) unconfirmed.push([user, order.orderId, coupon]);
  }
  return { receipts, unconfirmed };
}

module.exports = { observeThrottle, validate, choose, evidence, quoteArm, layoutQuoteArm, receiptArm, checkout, summarizeArm };
