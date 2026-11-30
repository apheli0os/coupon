const { execFile } = require('node:child_process');
const { join } = require('node:path');
const { promisify } = require('node:util');
const { setTimeout: delay } = require('node:timers/promises');
const exec = promisify(execFile);

async function until(read, predicate, timeout = 30000) {
  const deadline = Date.now() + timeout;
  do {
    const value = await read();
    if (predicate(value)) return value;
    await delay(150);
  } while (Date.now() < deadline);
  throw new Error('Fault experiment did not reach the expected state');
}

async function verifyOrderRetry({ stockActivity, query, buy, dbActivity }) {
  const id = await stockActivity(10);
  const errors = async () => Number(await query("SELECT COALESCE(SUM(SUM_ERRORS),0) "
    + "FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='mall_order' "
    + "AND DIGEST_TEXT LIKE 'INSERT INTO %seckill_order%'"));
  const before = await errors();
  const state = orderId => {
    if (!/^\d+$/.test(orderId)) throw new Error('Invalid admission identity');
    return query("SELECT IF(retry_at IS NULL,'MATERIALIZED','PENDING') FROM mall_seckill.seckill_admission_receipt "
      + "WHERE activity_id=" + id + " AND order_id='" + orderId + "' AND active=TRUE");
  };
  let orderId;
  let failed;
  await query('USE mall_order; CREATE TRIGGER bench_order_failure BEFORE INSERT ON seckill_order FOR EACH ROW '
    + 'SET NEW.seckill_price=IF(NEW.activity_id=' + id + ',NULL,NEW.seckill_price)');
  try {
    orderId = await buy(id);
    failed = await until(errors, count => count > before) - before;
    if ((await dbActivity(id)).rows !== 0 || await state(orderId) !== 'PENDING') {
      throw new Error('Insert failure must leave the reservation retryable');
    }
  } finally {
    await query('DROP TRIGGER mall_order.bench_order_failure');
  }
  const settled = await until(() => dbActivity(id), row => row.sold === 1 && row.rows === 1);
  const finalState = await until(() => state(orderId), value => value === 'MATERIALIZED');
  return { failed_inserts: failed, admission_after_failure: 'PENDING', final_state: finalState, settled };
}

module.exports = async function investigate({ stockActivity, query, buy, dbActivity }) {
  const orderRetry = await verifyOrderRetry({ stockActivity, query, buy, dbActivity });
  const first = await stockActivity(10);
  const updateFailures = () => query("SELECT COALESCE(SUM(SUM_ERRORS),0) FROM performance_schema.events_statements_summary_by_digest "
    + "WHERE SCHEMA_NAME='mall_seckill' AND DIGEST_TEXT LIKE 'UPDATE%seckill_activity%SET%sold_count%'");
  const errorsBefore = Number(await updateFailures());
  await query('USE mall_seckill; CREATE TRIGGER bench_sold_rollback BEFORE UPDATE ON seckill_activity '
    + 'FOR EACH ROW SET NEW.sold_count=IF(OLD.id=' + first + ' AND NEW.sold_count<>OLD.sold_count,NULL,NEW.sold_count)');
  let rolledBack;
  let injectedFailures;
  try {
    await buy(first);
    await until(() => query('SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id='
      + first + ' AND event_flags=0'), n => n === '1');
    injectedFailures = Number(await until(updateFailures, n => Number(n) > errorsBefore)) - errorsBefore;
    rolledBack = Number(await query('SELECT COUNT(*) FROM mall_seckill.seckill_sold_contribution WHERE activity_id=' + first));
    if (rolledBack !== 0 || (await dbActivity(first)).sold !== 0) throw new Error('Sale update partially committed');
  } finally {
    await query('DROP TRIGGER mall_seckill.bench_sold_rollback');
  }
  const repaired = await until(() => dbActivity(first), row => row.sold === 1 && row.rows === 1);

  const second = await stockActivity(10);
  const flags = () => query('SELECT event_flags FROM mall_order.seckill_order WHERE activity_id=' + second);
  const scripts = name => exec('powershell.exe', ['-ExecutionPolicy', 'Bypass', '-File',
    join(__dirname, name + '-apps.ps1'), 'order'], { timeout: 45000, windowsHide: true });
  let attempts;
  let pending;
  let stopped = false;
  await query('CREATE TABLE mall_order.bench_event_attempts (id BIGINT AUTO_INCREMENT PRIMARY KEY)');
  try {
    await query('USE mall_order; CREATE TRIGGER bench_ack_hold BEFORE UPDATE ON seckill_order FOR EACH ROW '
      + 'SET NEW.event_flags=IF(OLD.activity_id=' + second
      + ' AND OLD.event_flags=1 AND NEW.event_flags=0,1,NEW.event_flags)');
    await query('USE mall_order; CREATE TRIGGER bench_ack_count AFTER UPDATE ON seckill_order FOR EACH ROW '
      + 'INSERT INTO bench_event_attempts (id) SELECT NULL FROM DUAL WHERE OLD.activity_id=' + second
      + ' AND OLD.event_flags=1 AND NEW.event_flags=1');
    await buy(second);
    attempts = Number(await until(() => query('SELECT COUNT(*) FROM mall_order.bench_event_attempts'), n => Number(n) >= 2));
    await until(() => dbActivity(second), row => row.rows === 1 && row.sold === 1);
    await scripts('stop');
    stopped = true;
    pending = Number(await flags());
    if (pending !== 1) throw new Error('Pending event disappeared when relay stopped');
  } finally {
    try {
      await query('DROP TRIGGER IF EXISTS mall_order.bench_ack_hold; DROP TRIGGER IF EXISTS mall_order.bench_ack_count; '
        + 'DROP TABLE mall_order.bench_event_attempts');
    } finally {
      if (stopped) await scripts('start');
    }
  }
  await until(flags, n => n === '0', 90000);
  const recovered = await dbActivity(second);
  if (recovered.rows !== 1 || recovered.sold !== 1) throw new Error('Restart replay duplicated the sale');
  return { order_retry: orderRetry, injected_sql_failures: injectedFailures, rolled_back_contributions: rolledBack, after_retry: repaired, ack_attempts_before_restart: attempts,
    pending_while_stopped: pending, pending_after_restart: 0, after_restart: recovered };
};
