const pageSize = 1000;

function receiptId(value) {
  return typeof value === 'string' && /^[1-9]\d{0,18}$/.test(value) && BigInt(value) <= 9223372036854775807n;
}

function classifyPurchase({ http, json, retryAfter, rateLimitRemaining }) {
  const code = json?.code;
  if (http === 200) {
    if (code === 0) return receiptId(json.data) ? 'accepted' : 'unknown_invalid_receipt';
    if (code === 429) return 'service_rate_rejected';
    if (code === 2006) return 'service_busy_rejected';
    if ([2001, 2002, 2003, 2004, 2005].includes(code)) return 'business_rejected';
    return 'unknown_business_response';
  }
  if (http === 503) {
    if (code === 503 && json.service === 'seckill') return 'unknown_gateway_fallback';
    if (code === 503 && retryAfter === '1' && json.service == null && json.message === '订单处理暂时繁忙') {
      return 'gateway_backlog_rejected';
    }
    return 'unknown_http_503';
  }
  if (http === 429) {
    if (code === 429 && retryAfter === '1' && json.message === '当前请求过多，请稍后再试') return 'gateway_concurrency_rejected';
    if (code == null && rateLimitRemaining === '0') return 'gateway_token_rejected';
    return code === 429 ? 'http_429_rejected' : 'unknown_http_429';
  }
  return 'unknown_http_response';
}

function classifyTransport(error) {
  if (error.purchasePhase === 'before_connect') {
    if (error.code === 'EADDRINUSE' && ['connect', 'bind'].includes(error.syscall)) return 'client_unsent_port_exhausted';
    return 'client_unsent_before_connect';
  }
  return 'unknown_transport_' + (error.purchasePhase ?? 'unobserved');
}

function isAdmissionRejection(kind) {
  return kind.endsWith('_rejected') && kind !== 'business_rejected';
}

function addCount(counts, label) {
  counts[label] = (counts[label] ?? 0) + 1;
}

async function auditStage(query, activityId, firstUser, acknowledged, unknown, totals, result = {}, origins = []) {
  if (!receiptId(activityId) || !Number.isSafeInteger(firstUser) || unknown.length !== acknowledged.length) {
    throw new Error('Invalid capacity audit cohort');
  }
  Object.assign(result, { complete: false, pages_verified: 0, acknowledged: 0, matched: 0, missing: 0,
    committed_unknown: 0, persisted: 0, discrepancies: 0, discrepancy_reasons: {}, committed_unknown_by_client_outcome: {},
    committed_unknown_examples: {},
    discrepancies_by_client_outcome: {}, examples: [], passed: false });
  const issue = (reason, user, facts = {}) => {
    result.discrepancies++;
    const origin = origins[Number(user) - firstUser] ?? 'unrecorded';
    addCount(result.discrepancy_reasons, reason);
    addCount(result.discrepancies_by_client_outcome, origin);
    if (result.examples.length < 10) result.examples.push({ reason, user, client_outcome: origin, ...facts });
  };
  for (let start = 0; start < acknowledged.length; start += pageSize) {
    const end = Math.min(acknowledged.length, start + pageSize);
    result.page_start_index = start;
    const seen = new Set();
    const records = await query('SELECT r.user_id,r.request_key,r.order_id,r.active,r.delivery_pending,o.order_id,o.status,o.quantity '
      + 'FROM mall_seckill.seckill_admission_receipt r LEFT JOIN mall_order.seckill_order o '
      + 'ON o.order_id=r.order_id AND o.activity_id=r.activity_id AND o.user_id=r.user_id '
      + 'WHERE r.activity_id=' + activityId + ' AND r.user_id>=' + (firstUser + start) + ' AND r.user_id<' + (firstUser + end)
      + ' ORDER BY r.user_id,r.request_key LIMIT ' + (end - start + 1));
    for (const row of records.split(/\r?\n/).filter(Boolean)) {
      result.persisted++;
      const [user, requestId, id, active, pending, order, status, quantity] = row.split('\t');
      const index = Number(user) - firstUser;
      if (!Number.isSafeInteger(index) || index < start || index >= end || seen.has(index)) {
        issue('unexpected_or_duplicate_owner', user);
        continue;
      }
      seen.add(index);
      if (requestId !== 'cap-' + activityId + '-' + index || !receiptId(id) || active !== '1') {
        issue('invalid_receipt', user, { request_id: requestId, id, active });
      } else if (pending !== '0' || order === 'NULL') {
        issue(pending !== '0' ? 'delivery_pending' : 'order_not_visible', user, { id, pending, order });
      } else if (id !== order || status !== '0' || quantity !== '1') {
        issue('invalid_order', user, { id, order, status, quantity });
      } else if (acknowledged[index] && acknowledged[index].toString() === id) {
        result.matched++;
      } else if (!acknowledged[index] && unknown[index]) {
        result.committed_unknown++;
        const origin = origins[index] ?? 'unrecorded';
        addCount(result.committed_unknown_by_client_outcome, origin);
        const examples = result.committed_unknown_examples[origin] ??= [];
        if (examples.length < 3) examples.push({ user, request_id: requestId, order });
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
    result.pages_verified++;
  }
  delete result.page_start_index;
  result.complete = true;
  result.passed = totals != null && result.discrepancies === 0 && result.matched === result.acknowledged
    && result.persisted === totals.receipts && result.persisted === totals.rows;
  return result;
}

module.exports = { addCount, auditStage, classifyPurchase, classifyTransport, isAdmissionRejection, receiptId };
