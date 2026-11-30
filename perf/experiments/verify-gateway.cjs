const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { execFile } = require('node:child_process');
const { readFileSync, writeFileSync } = require('node:fs');
const { freemem } = require('node:os');
const { join } = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');
const { promisify } = require('node:util');
const { closeClients, credential, query, state } = require('../chain/capacity.cjs');

const exec = promisify(execFile);
const experiment = randomUUID();
const floor = Number(process.env.BENCH_FREE_GIB);
const evidence = { experiment, started_at: new Date().toISOString(), simulated_users: true,
  exposure_transport: 'gateway HTTP', payment_channel: 'local simulated channel', passed: false };

function headroom() {
  const available = freemem() / 2 ** 30;
  evidence.minimum_free_gib = Math.min(evidence.minimum_free_gib ?? available, available);
  assert.ok(Number.isFinite(floor) && floor >= 5 && available >= floor, 'Host RAM reserve reached');
}

async function api(path, token, method = 'GET', body, key) {
  headroom();
  const headers = {};
  if (token) headers.Authorization = 'Bearer ' + token;
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  if (key) headers['Idempotency-Key'] = key;
  const response = await fetch('http://127.0.0.1:33180' + path, { method, headers,
    body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(6500) });
  const reply = await response.json();
  return { ...reply, status: response.status };
}

function ok(reply) {
  assert.equal(reply.status, 200, 'Unexpected HTTP status');
  assert.equal(reply.code, 0, reply.message);
  return reply.data;
}

async function until(label, read, ready) {
  const end = Date.now() + 45000;
  do {
    const value = await read();
    if (ready(value)) return value;
    await delay(500);
  } while (Date.now() < end);
  throw new Error('Timed out waiting for ' + label);
}

async function members() {
  const raw = await query("SELECT user_id,treatment,assigned_at,COALESCE(CAST(exposed_at AS CHAR),'-') "
    + "FROM mall_order.coupon_experiment_member WHERE experiment_id='" + experiment + "' ORDER BY user_id");
  return raw.split(/\r?\n/).filter(Boolean).map(line => {
    const [user, assigned, assignedAt, exposedAt] = line.split('\t');
    assert.match(assignedAt, /^\d{4}-\d{2}-\d{2} /);
    return { user: Number(user), treatment: Number(assigned) === 1, assigned_at: assignedAt, exposed_at: exposedAt };
  });
}

async function enrollment(admin, template, base) {
  const path = '/api/orders/admin/experiments/' + experiment;
  const policy = { templateId: template, enrollmentHours: 1, purchaseDays: 1, refundDays: 1, costPerPurchase: 1.25, costPerOffer: 0.50 };
  const first = ok(await api(path, admin, 'PUT', policy));
  assert.equal(first.experimentId, experiment);
  assert.deepEqual(ok(await api(path, admin, 'PUT', policy)), first);
  evidence.campaign = first;
  const enrolled = [];
  for (let i = 0; i < 32; i++) {
    const user = base + i;
    const token = ok(await api('/api/auth/token?userId=' + user));
    const assignment = ok(await api('/api/orders/experiments/assignment', token, 'POST'));
    assert.equal(assignment.experimentId, experiment);
    assert.equal(typeof assignment.treatment, 'boolean');
    assert.equal(assignment.templateId ?? null, assignment.treatment ? template : null);
    enrolled.push({ user, token, assignment });
    if (enrolled.length >= 4 && new Set(enrolled.map(p => p.assignment.treatment)).size === 2) break;
  }
  assert.equal(new Set(enrolled.map(p => p.assignment.treatment)).size, 2, 'Both randomly assigned arms are required');
  const initial = await members();
  assert.deepEqual(initial.map(row => [row.user, row.treatment, row.exposed_at]),
    enrolled.map(row => [row.user, row.assignment.treatment, '-']));
  for (const person of enrolled) {
    assert.deepEqual(ok(await api('/api/orders/experiments/assignment', person.token, 'POST')), person.assignment);
  }
  assert.deepEqual(await members(), initial);
  const exposed = [false, true].map(arm => enrolled.find(row => row.assignment.treatment === arm));
  const recordExposure = person => api('/api/orders/experiments/' + experiment + '/exposure', person.token, 'PUT');
  for (const person of exposed) ok(await recordExposure(person));
  const firstExposure = await members();
  assert.deepEqual(firstExposure.map(row => row.assigned_at), initial.map(row => row.assigned_at));
  assert.deepEqual(firstExposure.filter(row => row.exposed_at !== '-').map(row => row.user).sort((a, b) => a - b),
    exposed.map(row => row.user).sort((a, b) => a - b));
  for (const person of exposed) ok(await recordExposure(person));
  assert.deepEqual(await members(), firstExposure);
  evidence.members = firstExposure;
  evidence.repeated_assignment_and_exposure_preserved_timestamps = true;
  return exposed;
}

function cents(value) {
  const match = /^(-?)(\d+)(?:\.(\d{1,2})0*)?$/.exec(String(value));
  assert.ok(match, 'Expected an exact amount in whole cents');
  const magnitude = Number(match[2]) * 100 + Number((match[3] || '').padEnd(2, '0'));
  assert.ok(Number.isSafeInteger(magnitude));
  return match[1] ? -magnitude : magnitude;
}

async function purchase(person, admin, sku, template) {
  const { user, token, assignment } = person;
  const buy = () => api('/api/seckill/skus/' + sku + '/purchases', token, 'POST', { quantity: 1 }, 'experiment-' + experiment + '-' + user);
  const order = ok(await until('purchase', buy, r => ![429, 2006].includes(r.code) && r.status !== 429));
  assert.match(order, /^[1-9]\d{0,18}$/);
  const path = '/api/orders/' + order;
  const detail = ok(await until('visible order', () => api(path, token), r => r.code === 0 && r.data?.orderId === order));
  assert.equal(detail.productCode, sku);
  assert.equal(cents(detail.payAmount), 2000);
  let paidCents = 2000;
  if (assignment.treatment) {
    ok(await api('/api/coupon/claim/' + template, token, 'POST'));
    const wallet = ok(await until('issued experiment coupon', () => api('/api/coupon/my', token),
      r => r.code === 0 && r.data.some(c => c.templateId === template)));
    const coupons = wallet.filter(c => c.templateId === template);
    assert.equal(coupons.length, 1);
    const attached = ok(await api(path + '/apply-coupon', token, 'POST', { userCouponId: coupons[0].id }));
    assert.equal(attached.couponId, coupons[0].id);
    paidCents = cents(attached.payAmount);
    assert.ok(paidCents > 0 && paidCents < 2000);
  }
  ok(await api(path + '/pay', token, 'POST'));
  const charge = ok(await api(path + '/payment', token));
  assert.equal(charge.state, 'PAID');
  assert.equal(cents(charge.capturedAmount), paidCents);
  if (assignment.treatment) ok(await api(path + '/refund', token, 'POST'));
  const refundCents = assignment.treatment ? paidCents : 0;
  const statement = ok(await until('ledger matched with channel', () => api('/api/orders/admin/local-channel/' + user + '/statement', admin),
    r => r.code === 0 && r.data.records.some(x => x.orderId === order && x.result === 'MATCH'
      && x.merchant.state === (assignment.treatment ? 'REFUNDED' : 'PAID'))));
  assert.equal(statement.records.length, 1);
  const row = statement.records[0];
  assert.equal(cents(row.channel.capturedAmount), paidCents);
  assert.equal(cents(row.merchant.capturedAmount), paidCents);
  assert.equal(cents(row.merchant.refundedAmount), refundCents);
  assert.equal(Boolean(row.channel.refundedAt), assignment.treatment);
  return { user, treatment: assignment.treatment, order, captured_cents: paidCents, refunded_cents: refundCents, ledger: row };
}

async function run() {
  assert.match(process.env.BENCH_RUN_KEY || '', /^[a-f0-9]{32}$/);
  assert.equal(process.env.BENCH_COUPON_APP, '1');
  const prior = JSON.parse(readFileSync(join(state, 'merchant-result.json'), 'utf8'));
  assert.equal(prior.passed, true);
  const offer = prior.steps.find(s => s.action === 'paid_and_settled');
  assert.match(offer.template, /^[1-9]\d{0,18}$/);
  assert.ok(Number.isSafeInteger(prior.buyer) && Number.isSafeInteger(offer.merchant));
  const admin = credential(prior.buyer + 100, 'ADMIN');
  evidence.phase = 'assign_and_expose';
  const buyers = await enrollment(admin, offer.template, prior.buyer + 200);
  const sku = 'EXP-' + experiment.slice(0, 12);
  evidence.phase = 'create_shared_sku';
  evidence.sku = sku;
  ok(await api('/api/seckill/skus', admin, 'POST', { productCode: sku, productName: 'Experiment cup', merchantId: offer.merchant, price: 20, totalStock: 2 }));
  evidence.purchases = [];
  for (const buyer of buyers) {
    evidence.phase = buyer.assignment.treatment ? 'pay_and_refund_treatment' : 'pay_control';
    evidence.purchases.push(await purchase(buyer, admin, sku, offer.template));
  }
  evidence.phase = 'reconcile_provisional_report';
  const secretLine = readFileSync(join(state, 'local.env'), 'ascii').split(/\r?\n/).find(s => s.startsWith('BENCH_DB_PASSWORD='));
  assert.ok(secretLine, 'Isolated report database credential missing');
  const env = { ...process.env, MYSQL_HOST: '127.0.0.1', MYSQL_TCP_PORT: '33406', BENCH_MYSQL_USER: 'root',
    MYSQL_PWD: secretLine.slice('BENCH_DB_PASSWORD='.length) };
  const args = ['-B', join(__dirname, 'coupon_report.py'), experiment, '--source', 'mall_order'];
  const official = more => exec(process.env.BENCH_PYTHON || 'python', [...args, ...more], { env, timeout: 30000, windowsHide: true });
  await assert.rejects(official([]), e => e.code === 1 && e.stderr.includes('use --provisional'));
  evidence.report = JSON.parse((await official(['--provisional'])).stdout);
  assert.equal(evidence.report.experiment_id, experiment);
  assert.equal(evidence.report.mature, false);
  assert.deepEqual(evidence.report.databases, ['mall_order']);
  for (const row of evidence.purchases) {
    const label = row.treatment ? 'treatment' : 'control';
    const count = evidence.members.filter(person => person.treatment === row.treatment).length;
    const arm = evidence.report.groups[label];
    assert.deepEqual([arm.assigned, arm.exposed, arm.buyers, arm.orders], [count, 1, 1, 1]);
    assert.deepEqual([cents(arm.captured), cents(arm.refunded)], [row.captured_cents, row.refunded_cents]);
    assert.equal(cents(arm.net_contribution), row.captured_cents - row.refunded_cents - 125 - (row.treatment ? 50 : 0));
    assert.ok(Math.abs(Number(arm.paid_conversion) - 1 / count) < 1e-12);
  }
  assert.equal(evidence.report.treatment_minus_control.paid_conversion.approximate_ci95, null);
  assert.equal(evidence.report.treatment_minus_control.net_per_assigned.approximate_ci95, null);
  evidence.phase = 'completed';
  evidence.passed = true;
}

run().catch(error => { evidence.failure = error.message; process.exitCode = 1; }).finally(() => {
  closeClients();
  evidence.finished_at = new Date().toISOString();
  writeFileSync(join(state, 'experiment-result.json'), JSON.stringify(evidence, null, 2), { flag: 'wx' });
});
