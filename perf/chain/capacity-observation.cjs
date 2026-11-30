const { performance } = require('node:perf_hooks');
const { setTimeout: delay } = require('node:timers/promises');

async function readProbe(label, read, { attempts = 2, pause = delay } = {}) {
  const errors = [];
  for (let i = 0; i < attempts; i++) {
    try {
      return await read();
    } catch (error) {
      errors.push(error.message);
      if (i + 1 < attempts) await pause(120);
    }
  }
  throw new Error(label + ' (' + attempts + ' attempts): ' + errors.join(' | '));
}

async function readFields(reads) {
  const entries = Object.entries(reads);
  const results = await Promise.allSettled(entries.map(([, read]) => Promise.resolve().then(read)));
  const values = {}, errors = {};
  for (const [index, [key]] of entries.entries()) {
    const result = results[index];
    if (result.status === 'fulfilled' && result.value != null) values[key] = result.value;
    else errors[key] = result.status === 'rejected' ? result.reason.message : 'No sample returned';
  }
  return { values, errors };
}

async function commitWindow(readCount, start, targetMs, now = () => performance.now()) {
  const sent = now() - start;
  const result = { method: 'activity_count_monotonic_v1', target_ms: targetMs, sent_after_start_ms: sent };
  try {
    const count = await readCount();
    if (typeof count !== 'string' || !/^\d+$/.test(count) || !Number.isSafeInteger(Number(count))) {
      throw new Error('Invalid activity order count');
    }
    result.rows = Number(count);
  } catch (error) {
    result.error = error.message;
  }
  const returned = now() - start;
  result.returned_after_start_ms = returned;
  result.allowed_lateness_ms = Math.max(250, targetMs * 0.01);
  result.within_cutoff_tolerance = !result.error && sent >= targetMs && returned <= targetMs + result.allowed_lateness_ms;
  if (!result.error && sent > 0 && returned >= sent) {
    result.rate_lower_rps = Math.floor(result.rows * 100000 / returned) / 100;
    result.rate_upper_rps = Math.ceil(result.rows * 100000 / sent) / 100;
  }
  return result;
}

async function readCutoff(start, target, signal, countOrders, kafkaReads, now = () => performance.now(), sleep = delay) {
  try {
    while (now() - start < target) await sleep(Math.ceil(target - (now() - start)), undefined, { signal });
    signal.throwIfAborted();
    return await readFields({
      commit: () => commitWindow(countOrders, start, target, now),
      kafka: async () => {
        const sent = now() - start;
        const { values, errors } = await readFields(kafkaReads);
        return { ...values, errors, sent_after_start_ms: sent, returned_after_start_ms: now() - start };
      },
    });
  } catch (error) {
    return { values: {}, errors: { deadline: error.message } };
  }
}

const ledgerFields = ['rows', 'receipts', 'sold', 'users', 'ids', 'remaining', 'frozen', 'unsettled_receipts'];

async function auditQuietLedger({ totals, audit, accepted, quietMs, budgetMs = 60000, now = () => performance.now(), sleep = delay }) {
  const started = now();
  let before = await totals(), lastChange = now(), polls = 1, attempts = 0;
  const equal = (a, b) => ledgerFields.every(field => a[field] === b[field]);
  while (true) {
    const ready = before.rows >= accepted && before.rows === before.sold && before.rows === before.receipts
      && before.unsettled_receipts === 0;
    const quiet = ready && now() - lastChange >= quietMs;
    if (quiet || now() - started >= budgetMs) {
      attempts++;
      await audit(before);
      const after = await totals();
      polls++;
      const unchanged = equal(before, after);
      if (unchanged || now() - started >= budgetMs) return { settled: after, before_audit: before,
        quiet_ms_required: quietMs, elapsed_ms: Math.round(now() - started), polls, attempts, quiet_before_audit: quiet,
        unchanged_across_audit: unchanged, verified: quiet && unchanged };
      before = after;
      lastChange = now();
    } else {
      await sleep(Math.min(1000, budgetMs - (now() - started)));
      const next = await totals();
      polls++;
      if (!equal(before, next)) lastChange = now();
      before = next;
    }
  }
}

function recoveryReceipts(firstUser, activityId, acknowledged, unknown, skipped, origins = []) {
  const confirmed = [], indeterminate = [];
  const indicesByClass = {};
  for (let index = 0; index < acknowledged.length; index++) {
    if (acknowledged[index]) confirmed.push([index, acknowledged[index].toString()]);
    if (unknown[index]) indeterminate.push(index);
    if (origins[index] && origins[index] !== 'accepted') (indicesByClass[origins[index]] ??= []).push(index);
  }
  return { first_user_id: firstUser, request_key_prefix: 'cap-' + activityId + '-', confirmed,
    unknown_indices: indeterminate, client_skipped_indices: skipped, indices_by_client_outcome: indicesByClass };
}

module.exports = { auditQuietLedger, readProbe, readFields, commitWindow, readCutoff, recoveryReceipts };
