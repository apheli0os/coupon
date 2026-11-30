const pageSize = 1000;

function receiptId(value) {
  return typeof value === 'string' && /^[1-9]\d{0,18}$/.test(value) && BigInt(value) <= 9223372036854775807n;
}

async function auditStage(query, activityId, firstUser, acknowledged, unknown, totals) {
  if (!receiptId(activityId) || !Number.isSafeInteger(firstUser) || unknown.length !== acknowledged.length) {
    throw new Error('Invalid capacity audit cohort');
  }
  const result = { acknowledged: 0, matched: 0, missing: 0, committed_unknown: 0, persisted: 0, discrepancies: 0, examples: [] };
  const issue = (reason, user) => {
    result.discrepancies++;
    if (result.examples.length < 10) result.examples.push({ reason, user });
  };
  for (let start = 0; start < acknowledged.length; start += pageSize) {
    const end = Math.min(acknowledged.length, start + pageSize);
    const seen = new Set();
    const records = await query('SELECT r.user_id,r.request_key,r.order_id,r.active,r.delivery_pending,o.order_id,o.status,o.quantity '
      + 'FROM mall_seckill.seckill_admission_receipt r LEFT JOIN mall_order.seckill_order o '
      + 'ON o.order_id=r.order_id AND o.activity_id=r.activity_id AND o.user_id=r.user_id '
      + 'WHERE r.activity_id=' + activityId + ' AND r.user_id>=' + (firstUser + start) + ' AND r.user_id<' + (firstUser + end)
      + ' ORDER BY r.user_id,r.request_key LIMIT ' + (end - start + 1));
    for (const row of records.split(/\r?\n/).filter(Boolean)) {
      result.persisted++;
      const [user, key, id, active, pending, order, status, quantity] = row.split('\t');
      const index = Number(user) - firstUser;
      if (!Number.isSafeInteger(index) || index < start || index >= end || seen.has(index)) {
        issue('unexpected_or_duplicate_owner', user);
        continue;
      }
      seen.add(index);
      if (key !== 'cap-' + activityId + '-' + index || !receiptId(id) || id !== order || status !== '0'
          || active !== '1' || pending !== '0' || quantity !== '1') {
        issue('invalid_receipt_or_order', user);
      } else if (acknowledged[index] && acknowledged[index].toString() === id) {
        result.matched++;
      } else if (!acknowledged[index] && unknown[index]) {
        result.committed_unknown++;
      } else {
        issue('unexplained_order_id', user);
      }
    }
    for (let index = start; index < end; index++) {
      if (!acknowledged[index]) continue;
      result.acknowledged++;
      if (!seen.has(index)) {
        result.missing++;
        issue('acknowledged_receipt_missing', String(firstUser + index));
      }
    }
  }
  result.passed = result.discrepancies === 0 && result.matched === result.acknowledged
    && result.persisted === totals.receipts && result.persisted === totals.rows;
  return result;
}

module.exports = { auditStage, receiptId };
