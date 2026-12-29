const driver = require('./cloud-checkout.cjs');
const { timed, classify } = require('./cloud-component.cjs');

function validate(first, rate, seconds, mode) {
  if (!['existing', 'stages'].includes(mode) || !Number.isInteger(first) || first < 570000000 || first >= 580000000 ||
      ![1, 5, 10, 20, 40, 80, 160].includes(rate) || ![1, 20].includes(seconds)) throw new Error('invalid_wallet');
}

function choose(quote, coupon) {
  if (quote?.availableCoupons?.length !== 1 || quote.unavailableCoupons?.length !== 0) throw new Error('selection');
  const item = quote.availableCoupons[0];
  if (item?.userCouponId !== coupon || Number(item.discountAmount) !== 0.1 || Number(item.payAmount) !== 0.9) {
    throw new Error('price');
  }
}

async function run(first, rate, seconds, mode) {
  validate(first, rate, seconds, mode);
  const count = rate * seconds;
  const ids = await driver.setup(first, count, seconds * 4 + Math.ceil(count / 20) * 2);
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
        return driver.request(buyer.token, ...args);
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
    await step('prepare_coupon', Math.min(40, rate), async (buyer, send) => {
      buyer.coupon = await driver.claim(send, ids.template, buyer.user, key(buyer.user));
    });
    if (mode === 'stages') {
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
  return { ...ids, first, rate, seconds, mode, planned: count, receipts, unconfirmed, interrupted, reports, template_closed: true };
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

module.exports = { validate, choose, evidence };
