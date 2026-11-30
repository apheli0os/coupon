const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const { writeFileSync } = require('node:fs');
const { freemem } = require('node:os');
const { join } = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');
const { closeClients, credential, query, state } = require('./capacity.cjs');

const suffix = randomBytes(5).toString('hex');
const base = 7000000000 + Number.parseInt(suffix.slice(-7), 16) * 10;
const buyer = base + 1;
const adminToken = credential(base, 'ADMIN');
const floor = Number(process.env.BENCH_FREE_GIB || 5.25);
const report = { started_at: new Date().toISOString(), local_simulated_channel: true,
  order_and_coupon_transport: 'gateway-http, service-feign and Kafka', buyer, steps: [], passed: false };
const shops = [
  { merchant: base + 2, account: base + 3, sku: 'CUP-A-' + suffix, price: 2340, discount: 235 },
  { merchant: base + 4, account: base + 5, sku: 'CUP-B-' + suffix, price: 1875, discount: 320 }
];

function headroom() {
  const free = freemem() / 1024 ** 3;
  report.minimum_free_gib = Math.min(report.minimum_free_gib ?? free, free);
  if (!Number.isFinite(floor) || floor < 4.5 || free < floor) throw new Error('Host RAM reserve reached');
}

function cents(value) {
  const decimal = /^(\d+)(?:\.(\d{1,2}))?$/.exec(String(value));
  assert.ok(decimal, 'Expected a nonnegative currency amount with at most two decimal places');
  return Number(decimal[1]) * 100 + Number((decimal[2] || '').padEnd(2, '0'));
}

function id(value) {
  assert.match(String(value), /^[1-9]\d{0,18}$/);
  return String(value);
}

async function api(path, token, method = 'GET', body, key) {
  headroom();
  const headers = {};
  if (token) headers.Authorization = 'Bearer ' + token;
  if (key) headers['Idempotency-Key'] = key;
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  const res = await fetch('http://127.0.0.1:33180' + path, { method, headers,
    body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(8000) });
  const reply = await res.json();
  if (reply.code === 0) assert.ok(res.ok, 'Successful business response with HTTP ' + res.status);
  return reply;
}

function ok(result) {
  assert.equal(result.code, 0, result.message || 'Unsuccessful application response');
  return result.data;
}

async function until(label, read, match, timeoutMs = 45000) {
  const stop = Date.now() + timeoutMs;
  do {
    headroom();
    const result = await read();
    if (match(result)) return result;
    await delay(600);
  } while (Date.now() < stop);
  throw new Error('Timed out awaiting ' + label);
}

function localDate(deltaMinutes) {
  return new Date(Date.now() + (480 + deltaMinutes) * 60000).toISOString().slice(0, 19).replace('T', ' ');
}

async function setup(shop) {
  const templates = '/api/coupon/templates';
  const secret = ok(await api(templates + '/merchant-accounts/' + shop.account + '/' + shop.merchant + '/credentials',
    adminToken, 'POST'));
  shop.token = ok(await api('/api/auth/merchant-token', null, 'POST', { userId: shop.account, secret }));
  const terms = { name: 'Same-offer-' + suffix, type: 1, target: 0, discountValue: shop.discount / 100,
    total: 2, perUserLimit: 1, startTime: localDate(-10), endTime: localDate(120) };
  shop.template = id(ok(await api(templates, shop.token, 'POST', terms)));
  ok(await api('/api/seckill/skus', adminToken, 'POST', { productCode: shop.sku, productName: 'Cup',
    merchantId: shop.merchant, price: shop.price / 100, totalStock: 2 }));
}

async function claimAndBuy(shop, token) {
  ok(await api('/api/coupon/templates/' + shop.template + '/publish', shop.token, 'POST'));
  ok(await api('/api/coupon/claim/' + shop.template, token, 'POST'));
  const coupons = await until('issued coupon', () => api('/api/coupon/my', token),
    reply => reply.code === 0 && reply.data.some(item => item.templateId === shop.template));
  const owned = coupons.data.filter(item => item.templateId === shop.template);
  assert.equal(owned.length, 1);
  assert.equal(Number(owned[0].merchantId), shop.merchant);
  shop.coupon = id(owned[0].id);
  const key = 'buy-' + shop.sku;
  const buy = () => api('/api/seckill/skus/' + shop.sku + '/purchases', token, 'POST', { quantity: 1 }, key);
  shop.order = id(ok(await until('ordinary purchase', buy, reply => ![429, 2006].includes(reply.code))));
  assert.equal(id(ok(await until('purchase replay', buy, reply => ![429, 2006].includes(reply.code)))), shop.order);
  const found = await until('visible order ' + shop.order, () => api('/api/orders/' + shop.order, token),
    reply => reply.code === 0 && reply.data?.orderId === shop.order);
  assert.equal(found.data.productCode, shop.sku);
  assert.equal(Number(found.data.merchantId), shop.merchant);
  assert.equal(cents(found.data.totalAmount), shop.price);
}

async function checkQuote(shop, other, token) {
  const quoted = ok(await api('/api/coupon/quote', token, 'POST', { orderId: shop.order, orderAmount: 9999,
    productCode: other.sku }));
  const valid = quoted.availableCoupons.filter(item => item.userCouponId === shop.coupon);
  const refused = quoted.unavailableCoupons.filter(item => item.userCouponId === other.coupon);
  assert.equal(valid.length, 1);
  assert.equal(refused.length, 1);
  assert.equal(quoted.availableCoupons.some(item => item.userCouponId === other.coupon), false);
  assert.equal(Number(valid[0].merchantId), shop.merchant);
  assert.equal(Number(refused[0].merchantId), other.merchant);
  assert.equal(cents(valid[0].payAmount), shop.price - shop.discount);
  assert.equal(cents(valid[0].discountAmount), shop.discount);
  assert.equal(refused[0].available, false);
  assert.equal(refused[0].unavailableReason, '该券限发券商家的订单使用');
  const cross = await api('/api/orders/' + shop.order + '/apply-coupon', token, 'POST', { userCouponId: other.coupon });
  assert.equal(cross.code, 1013);
  report.steps.push({ action: 'quote_and_cross_apply', merchant: shop.merchant, order: shop.order,
    available: valid[0].userCouponId, unavailable: refused[0].userCouponId, reason: refused[0].unavailableReason,
    trusted_pay_cents: cents(valid[0].payAmount), cross_apply_code: cross.code });
}

async function settlement(shop, status) {
  const rows = await until('coupon settlement ' + shop.order + ' at ' + status, async () => {
    const rows = await query('SELECT s.user_coupon_id,s.template_id,s.issuer_merchant_id,s.order_merchant_id,'
      + 's.status,s.order_amount,s.discount_amount,s.pay_amount,COALESCE(s.refund_id,\'\'),u.status '
      + 'FROM mall_coupon.coupon_settlement s JOIN mall_coupon.user_coupon u ON u.id=s.user_coupon_id '
      + 'AND u.user_id=s.user_id WHERE s.user_id=' + buyer + " AND s.order_id='" + shop.order + "'");
    return rows ? rows.split(/\r?\n/).map(line => line.split('\t')) : [];
  }, rows => {
    if (rows.length === 0) return false;
    assert.equal(rows.length, 1);
    const [coupon, template, issuer, orderMerchant, phase, gross, discount, net, refund, wallet] = rows[0];
    assert.deepEqual([coupon, template, Number(issuer), Number(orderMerchant)],
      [shop.coupon, shop.template, shop.merchant, shop.merchant]);
    assert.deepEqual([cents(gross), cents(discount), cents(net)], [shop.price, shop.discount, shop.price - shop.discount]);
    if (Number(phase) !== status) return false;
    assert.equal(Number(wallet), status === 1 ? 1 : 0);
    assert.equal(refund, status === 1 ? '' : shop.order);
    return true;
  });
  const [coupon, template, issuer, orderMerchant, phase, gross, discount, net, refundId, wallet] = rows[0];
  return { order: shop.order, coupon, template, issuer_merchant: issuer, order_merchant: orderMerchant,
    settlement_status: Number(phase), wallet_status: Number(wallet), gross, discount, net, refund_id: refundId || null };
}

async function pay(shop, token) {
  const path = '/api/orders/' + shop.order;
  for (let attempt = 0; attempt < 2; attempt++) {
    const attached = ok(await api(path + '/apply-coupon', token, 'POST', { userCouponId: shop.coupon }));
    assert.equal(attached.couponId, shop.coupon);
    assert.equal(cents(attached.payAmount), shop.price - shop.discount);
  }
  ok(await api(path + '/pay', token, 'POST'));
  const original = ok(await api(path + '/payment', token));
  ok(await api(path + '/pay', token, 'POST'));
  const duplicate = ok(await api(path + '/payment', token));
  assert.deepEqual(original, duplicate);
  assert.equal(original.state, 'PAID');
  assert.ok(original.paidAt);
  assert.equal(cents(original.capturedAmount), shop.price - shop.discount);
  const ledger = await settlement(shop, 1);
  report.steps.push({ action: 'paid_and_settled', merchant: shop.merchant, sku: shop.sku, order: shop.order,
    coupon: shop.coupon, template: shop.template, captured_cents: cents(original.capturedAmount),
    paid_at: original.paidAt, coupon_settlement: ledger });
}

async function refund(shop, token) {
  const path = '/api/orders/' + shop.order + '/refund';
  const original = ok(await api(path, token, 'POST'));
  const duplicate = ok(await api(path, token, 'POST'));
  assert.deepEqual(original, duplicate);
  assert.equal(original.state, 'REFUNDED');
  assert.ok(original.refundedAt);
  assert.equal(cents(original.refundedAmount), shop.price - shop.discount);
  const ledger = await settlement(shop, 3);
  report.steps.push({ action: 'refunded_and_coupon_restored', merchant: shop.merchant, order: shop.order,
    original_coupon: shop.coupon, refunded_cents: cents(original.refundedAmount), refunded_at: original.refundedAt,
    coupon_settlement: ledger });
}

async function drill() {
  const ready = await until('coupon service through gateway', () => api('/api/auth/token?userId=' + buyer, null),
    reply => reply.code === 0 && typeof reply.data === 'string', 90000);
  const token = ok(ready);
  for (const shop of shops) await setup(shop);
  for (const [i, shop] of shops.entries()) {
    const other = shops[1 - i];
    const visible = ok(await api('/api/coupon/templates', shop.token)).map(item => item.id);
    assert.ok(visible.includes(shop.template));
    assert.ok(!visible.includes(other.template));
    const denied = await api('/api/coupon/templates/' + other.template + '/publish', shop.token, 'POST');
    assert.equal(denied.code, 1001);
    await claimAndBuy(shop, token);
    report.steps.push({ action: 'managed_issued_and_bought', merchant: shop.merchant, template: shop.template,
      sku: shop.sku, held_coupon: shop.coupon, order: shop.order, cross_publish_code: denied.code });
  }
  assert.notEqual(shops[0].coupon, shops[1].coupon);
  assert.notEqual(shops[0].order, shops[1].order);
  for (const [i, shop] of shops.entries()) await checkQuote(shop, shops[1 - i], token);
  for (const shop of shops) await pay(shop, token);
  await refund(shops[0], token);
  report.steps.push({ action: 'peer_unchanged_after_first_refund', coupon_settlement: await settlement(shops[1], 1) });
  await refund(shops[1], token);
  await settlement(shops[0], 3);
  const statement = ok(await api('/api/orders/admin/local-channel/' + buyer + '/statement', adminToken));
  assert.equal(statement.records.length, 2);
  for (const shop of shops) {
    const rows = statement.records.filter(row => row.orderId === shop.order);
    assert.equal(rows.length, 1);
    const line = rows[0];
    assert.equal(line.result, 'MATCH');
    assert.equal(cents(line.channel.capturedAmount), shop.price - shop.discount);
    assert.equal(cents(line.merchant.refundedAmount), shop.price - shop.discount);
    assert.deepEqual(line.channel.refundedAt, line.merchant.refundedAt);
  }
  report.statement = statement.records;
  report.passed = true;
}

drill().catch(error => { report.failure = error.message; process.exitCode = 1; }).finally(() => {
  closeClients();
  report.finished_at = new Date().toISOString();
  writeFileSync(join(state, 'merchant-result.json'), JSON.stringify(report, null, 2), { flag: 'wx' });
});
