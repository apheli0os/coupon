const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const { join } = require('node:path');
const { test } = require('node:test');
const { audit, openJournal, readJournal } = require('./receipt-audit.cjs');

const a = '9100000000000000001';
const b = '9100000000000000002';
const c = '9100000000000000003';
const d = '9100000000000000004';

test('SQL receipts survive a stale promotion and resolve an unanswered original request', () => {
  const { journal } = fixture();
  journal.attempts = journal.attempts.slice(0, 2);
  journal.attempts[1].outcome = 'unknown';
  const snapshot = { activityId: journal.activityId, stock: 32, inventory: { remaining: 30, revision: '2', frozen: false },
    projection: 'D:2:30', buckets: [...Array(14).fill(2),1,1], orders: [[a,'91',0,1,0,-1]],
    ledger: [{ orderId: a, userId: '91', requestKey: 'k0', active: true, pending: false },
      { orderId: b, userId: '92', requestKey: 'k1', active: true, pending: true }] };
  const matched = audit(journal, snapshot);
  assert.deepEqual(matched.findings, []);
  assert.deepEqual(matched.groups.inFlight, [b]);
  assert.deepEqual(matched.groups.recoveredUnknown, [b]);
  snapshot.projection = 'D:0:32';
  assert.deepEqual(audit(journal, snapshot).findings.map(f => f.reason), ['projection_version_drift']);
  snapshot.ledger[0].requestKey = 'different';
  const report = audit(journal, snapshot);
  assert.ok(report.findings.some(f => f.reason === 'accepted_without_original_durable_receipt'));
  assert.deepEqual(report.groups.missing, [a]);
});

function fixture() {
  const journal = { activityId: '9', stock: 32, sealed: true,
    attempts: [[a, '91'], [b, '92'], [c, '93'], [d, '93']].map(([orderId, userId], n) =>
      ({ outcome: 'accepted', requestId: 'k' + n, orderId, userId })) };
  const snapshot = { activityId: '9', stock: 32, orders: [[a, '91', 1, 1, 0, 0], [c, '93', 2, 1, 1, 4]],
    releases: [[d, '93', 'RESERVATION_EXPIRED']], users: ['91','92'], owners: { 91: a, 92: b },
    buckets: [1,1,...Array(14).fill(2)], due: [b], reservations: { [b]: ['PENDING', '92', '1'] },
    receipts: { k0: a, k1: b, k2: c, k3: d } };
  return { journal, snapshot };
}

test('compares accepted active, in-flight, cancelled and released identities separately', () => {
  const { journal, snapshot } = fixture();
  const result = audit(journal, snapshot);
  assert.deepEqual(result.groups, { activeOrders: [a], cancelledOrders: [c], inFlight: [b], released: [d], missing: [] });
  assert.deepEqual(result.findings, []);
  assert.equal(result.productionRpo, 'unknown');
  assert.equal(result.salesAction, 'none');
});

test('an old snapshot with all 16 stock buckets present loses an acknowledged reservation', () => {
  const { journal, snapshot } = fixture();
  snapshot.users.pop();
  delete snapshot.owners['92'];
  delete snapshot.receipts.k1;
  snapshot.due = [];
  snapshot.buckets[1]++;
  const result = audit(journal, snapshot);
  assert.deepEqual(result.groups.missing, [b]);
  assert.deepEqual(result.findings.map(f => f.reason).sort(),
    ['accepted_without_order_release_or_due', 'retry_key_drift']);
  assert.equal(result.salesAction, 'none');
});

test('preserved stock totals cannot hide swapped buckets, users or idempotency keys', () => {
  const { journal, snapshot } = fixture();
  snapshot.buckets[0]++;
  snapshot.buckets[2]--;
  snapshot.owners['91'] = b;
  snapshot.owners['92'] = a;
  snapshot.receipts.k2 = d;
  snapshot.orders[0][1] = '92';
  const result = audit(journal, snapshot);
  assert.deepEqual(new Set(result.findings.map(f => f.reason)), new Set(['bucket_stock_drift', 'multiple_held_orders',
    'owner_or_membership_drift', 'durable_user_mismatch', 'retry_key_drift']));
});

test('detects missing due hashes, durable conflicts and pending release archive', () => {
  const { journal, snapshot } = fixture();
  snapshot.reservations[b] = ['DISPATCH_UNCONFIRMED', '92', null];
  snapshot.releases.push([a, '91', 'RESERVATION_EXPIRED']);
  let reasons = audit(journal, snapshot).findings.map(f => f.reason);
  assert.ok(reasons.includes('release_not_archived'));
  assert.ok(reasons.includes('order_and_release_conflict'));
  snapshot.reservations[b] = [null,null,null];
  reasons = audit(journal, snapshot).findings.map(f => f.reason);
  assert.ok(reasons.includes('invalid_due_reservation'));
});

test('captures intent before network and distinguishes confirmed pre-admission rejection from ambiguous failures', () => {
  const dir = fs.mkdtempSync(join(os.tmpdir(), 'mall-receipt-drill-'));
  const j = openJournal(dir, '9', 32);
  try {
    const first = j.begin('91');
    j.finish(first, { http: 200, json: { code: 0, data: a } });
    const gate = j.begin('92');
    j.finish(gate, { http: 503, retryAfter: '1', json: { code: 503, message: '订单处理暂时繁忙' } });
    const timeout = j.begin('93');
    j.finish(timeout, { http: 503, json: { code: 503 } });
    j.begin('94');
    const journal = readJournal(j.file);
    assert.equal(journal.sealed, false);
    assert.deepEqual(journal.attempts.map(attempt => attempt.outcome), ['accepted', 'gate-rejected', 'unknown', 'unanswered']);
    assert.equal(journal.attempts[0].orderId, a);
    const { snapshot } = fixture();
    snapshot.receipts[first] = a;
    const reasons = audit(journal, snapshot).findings.map(f => f.reason);
    assert.ok(reasons.includes('unsealed_client_journal'));
    assert.ok(reasons.includes('unresolved_client_request'));
    assert.ok(reasons.includes('durable_result_outside_witnessed_cohort'));
    j.seal();
    assert.equal(readJournal(j.file).sealed, true);
    fs.appendFileSync(j.file, '{"event":"');
    assert.throws(() => readJournal(j.file));
  } finally {
    j.close();
    fs.unlinkSync(j.file);
    fs.rmdirSync(dir);
  }
});

const { auditStage, receiptId } = require('./capacity-audit.cjs');
test('capacity audit matches acknowledged and unknown orders by activity, owner and request key across pages', async () => {
  const ids = new BigUint64Array(1002);
  const unknown = new Uint8Array(ids.length);
  ids[0] = 9007199254740993n;
  ids[1000] = 9007199254740994n;
  unknown[1001] = 1;
  const row = (index, id) => [500 + index, 'cap-21-' + index, id, 1, 0, id, 0, 1].join('\t');
  const replies = [row(0, ids[0]), row(1000, ids[1000]) + '\n' + row(1001, '9007199254740995')];
  const ranges = [];
  const q = sql => { ranges.push(sql.match(/r.user_id>=(\d+) AND r.user_id<(\d+)/).slice(1)); return replies.shift(); };
  const report = await auditStage(q, '21', 500, ids, unknown, { receipts: 3, rows: 3 });
  assert.equal(report.passed, true);
  assert.deepEqual(ranges, [['500','1500'],['1500','1502']]);
  assert.equal(report.matched, 2);
  assert.equal(report.committed_unknown, 1);
  assert.equal(receiptId(9007199254740992), false);
  assert.equal(receiptId('9223372036854775808'), false);
});

test('capacity audit rejects swapped IDs, wrong keys, incomplete orders and out-of-cohort writes even with equal totals', async () => {
  const ids = BigUint64Array.from([81n,82n]);
  const unknown = new Uint8Array(2);
  const rows = [['10','cap-21-0','81','1','0','81','0','1'],['11','cap-21-1','82','1','0','82','0','1']];
  for (const alter of [
    r => { r[0][2] = r[0][5] = '82'; r[1][2] = r[1][5] = '81'; },
    r => { r[0][1] = 'wrong'; }, r => { r[0][5] = 'NULL'; }, r => { r[1][0] = '10'; },
    r => { r[0][4] = '1'; }, r => { r.pop(); }
  ]) {
    const modified = structuredClone(rows);
    alter(modified);
    const report = await auditStage(async () => modified.map(r => r.join('\t')).join('\n'), '21', 10, ids, unknown, { receipts: 2, rows: 2 });
    assert.equal(report.passed, false);
  }
});
