const { execFile } = require('node:child_process');
const { join } = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');
const { promisify } = require('node:util');
const exec = promisify(execFile);

const peer = (action, ...options) => exec('powershell.exe', ['-ExecutionPolicy', 'Bypass', '-File',
  join(__dirname, action + '-apps.ps1'), 'order-peer', ...options], { windowsHide: true, timeout: 20000 });

async function assigned(scrape, port) {
  const text = await scrape(port);
  return text.split('\n').filter(line => line.startsWith('kafka_consumer_coordinator_assigned_partitions{')
    && /\bclient_id="consumer-order-admission-v2-group-\d+"/.test(line))
    .reduce((total, line) => total + Number(line.slice(line.lastIndexOf(' ') + 1)), 0);
}

module.exports = async function verifyFailover({ stockActivity, buy, query, dbActivity, redisStock, metric, headroom, scrape, openJournal }) {
  let minimumHeadroom = headroom();
  function checkMemory(requiredMargin) {
    minimumHeadroom = Math.min(minimumHeadroom, headroom());
    if (minimumHeadroom < requiredMargin) {
      throw new Error('Consumer failover requires ' + requiredMargin.toFixed(2)
        + ' GiB above reserve; observed ' + minimumHeadroom.toFixed(2) + ' GiB');
    }
  }
  checkMemory(2.2);
  const initialStock = 2000;
  const id = await stockActivity(initialStock);
  const journal = openJournal(id, initialStock);
  const outcomes = {};
  const ids = new Set();
  let accepted = 0;
  let before;
  let example;
  let readExample;
  let peerStarted = false;
  async function placeOrder(observeWaiting = false) {
    const response = await buy(id, journal);
    const ok = response.http === 200 && response.json.code === 0 && /^\d+$/.test(String(response.json.data));
    const key = ok ? 'accepted' : 'http_' + response.http + '_biz_' + response.json.code;
    outcomes[key] = (outcomes[key] || 0) + 1;
    if (ok) {
      ids.add(String(response.json.data));
      accepted++;
      if (observeWaiting && !example) {
        const detail = await response.detail();
        if (detail.http === 200 && detail.json.code !== 0) {
          example = { order_id: String(response.json.data), buy_trace: response.traceId,
            first_detail_trace: detail.traceId, first_detail_code: detail.json.code };
          readExample = response.detail;
        }
      }
    }
    return ok;
  }
  try {
    await peer('start');
    peerStarted = true;
    const deadline = performance.now() + 90000;
    do {
      checkMemory(0.5);
      const counts = await Promise.all([assigned(scrape, 33183), assigned(scrape, 33187)]).catch(() => null);
      if (counts && counts.every(n => n > 0) && counts[0] + counts[1] === 8) before = counts;
      if (!before) await delay(500);
    } while (!before && performance.now() < deadline);
    if (!before) throw new Error('Both order JVMs must own live partitions');
    if (!await placeOrder()) throw new Error('Pre-fault order failed');
    const readyDeadline = performance.now() + 15000;
    while ((await dbActivity(id)).sold !== accepted || await metric('mall.gateway.adaptive.kafka.lag') !== 0) {
      checkMemory(0.5);
      if (performance.now() >= readyDeadline) throw new Error('Pre-fault order did not drain');
      await delay(200);
    }
    const ended = JSON.parse((await peer('stop', '-MeasureExit')).stdout.trim());
    peerStarted = false;
    const seconds = () => +((performance.timeOrigin + performance.now() - ended.exit_confirmed_ms) / 1000).toFixed(3);
    const stopped = seconds();
    let fullAssignment = null;
    let firstBacklogRejection = null;
    let guardReopened = null;
    let firstSuccessfulAfterGate = null;
    let first503 = null;
    let backlogOrders = null;
    let cohortPersisted = null;
    let drained = null;
    let stopBuying = false;
    const timeline = [];
    while (seconds() < 100) {
      checkMemory(0);
      const [partitions, lag, admitting, db] = await Promise.all([assigned(scrape, 33183),
        metric('mall.gateway.adaptive.kafka.lag'), metric('mall.gateway.adaptive.kafka.admitting'), dbActivity(id)]);
      const t = seconds();
      timeline.push({ t_s: t, partitions, lag, admitting, rows: db.rows, sold: db.sold, accepted });
      if (partitions === 8 && fullAssignment == null) fullAssignment = t;
      if (admitting === 0 && firstBacklogRejection == null) firstBacklogRejection = t;
      if (firstBacklogRejection != null && admitting === 1 && guardReopened == null) guardReopened = t;
      if (admitting === 0 && backlogOrders == null) backlogOrders = [...ids];
      if (backlogOrders && cohortPersisted == null && db.rows >= backlogOrders.length) {
        const count = await query('SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id=' + id
          + ' AND order_id IN (' + backlogOrders.map(key => "'" + key + "'").join(',') + ')');
        if (Number(count) === backlogOrders.length) cohortPersisted = seconds();
      }
      if (stopBuying && admitting === 1 && lag === 0 && db.rows === accepted && db.sold === accepted) {
        drained = t;
        break;
      }
      if (!stopBuying) {
        const ok = await placeOrder(partitions < 8 && lag > 0);
        if (outcomes.http_503_biz_503 && first503 == null) first503 = seconds();
        if (ok && first503 != null && firstSuccessfulAfterGate == null) firstSuccessfulAfterGate = seconds();
        if (ok && fullAssignment != null && admitting === 1) stopBuying = true;
      }
      await delay(120);
    }
    let db;
    const drain = performance.now() + 15000;
    do {
      db = await dbActivity(id);
      if (db.sold === accepted && db.rows === accepted) break;
      await delay(200);
    } while (performance.now() < drain);
    const rows = (await query('SELECT order_id FROM mall_order.seckill_order WHERE activity_id=' + id)).split(/\s+/);
    const stored = new Set(rows);
    const missing = [...ids].filter(key => !stored.has(key)).length;
    const remainingStock = (await redisStock(id)).reduce((a, b) => a + b, 0);
    if (example) {
      const detail = await readExample();
      example.final_detail_code = detail.json.code;
      example.visible_after_recovery = detail.http === 200 && detail.json.code === 0
        && String(detail.json.data?.orderId) === example.order_id;
    }
    journal.seal();
    return { activity: id, receipt_journal: journal.file, initial_stock: initialStock, before_partition_counts: before, stop_returned_s: stopped,
      time_origin: 'peer process confirmed absent on host', exit_confirmed_utc: new Date(ended.exit_confirmed_ms).toISOString(),
      kill_to_exit_confirmed_ms: ended.exit_confirmed_ms - ended.kill_start_ms,
      all_partitions_on_survivor_s: fullAssignment, first_guard_closed_s: firstBacklogRejection,
      guard_reopened_s: guardReopened, first_503_s: first503, first_success_after_503_s: firstSuccessfulAfterGate,
      pre_gate_accepted_orders: backlogOrders?.length ?? null, pre_gate_orders_persisted_s: cohortPersisted,
      drained_s: drained, outcomes, missing_accepted_ids: missing, settled: db,
      stock_left: remainingStock, minimum_sampled_headroom_above_reserve_gib: +minimumHeadroom.toFixed(2),
      example, timeline, passed: fullAssignment != null && drained != null && (backlogOrders == null || cohortPersisted != null)
        && ids.size === accepted && (!example || example.visible_after_recovery)
        && (firstBacklogRejection == null || guardReopened != null) && !missing && db.users === accepted
        && db.sold === accepted && db.rows === accepted && initialStock - remainingStock === accepted };
  } finally {
    journal.close();
    if (peerStarted) await peer('stop');
  }
};
