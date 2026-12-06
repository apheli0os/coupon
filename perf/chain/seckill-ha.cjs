const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const fs = require('node:fs');
const { createServer, request } = require('node:http');
const { resolve, join } = require('node:path');
const { performance } = require('node:perf_hooks');
const { setTimeout: delay } = require('node:timers/promises');
const { durable, loadRows, scoreRecovery, summarizeFault, stockCheck, reconcileFirstPurchases,
  crossingVisibilityDeadline, backlogScore, receiptKey } = require('./seckill-ha-score.cjs');
const { fixture, durableTopic, createdTopic, dlqTopic } = require('./seckill-ha-fixture.cjs');

const rate = 4;
const intervalMs = 1000 / rate;
const measureAfterMs = 155000;
const orderVisibleTimeoutMs = 2500;
const receiptTable = 'mall_seckill.seckill_admission_receipt';
const inventoryTable = 'mall_seckill.seckill_admission_inventory';
const orderTable = 'mall_order.seckill_order';
const clock = () => Math.round(performance.now());

function seckillHa(options) {
  const { id, sql, poll, signal, phase, sampleMysql, startSqlSession, cancel } = options;
  const output = resolve(__dirname, '../../target/scheme-a-ha-review/w2', id);
  fs.mkdirSync(output, { recursive: true });
  const journal = join(output, 'client.ndjson');
  const client = fs.openSync(journal, 'ax');
  const visibilityJournal = fs.openSync(join(output, 'visibility.ndjson'), 'ax');
  const report = (name, data) => fs.writeFileSync(join(output, name + '.json'), JSON.stringify(data, null, 2) + '\n', { flag: 'wx' });
  const state = { correctnessPassed: false, localSloPassed: false, productionSloPassed: false, controlled: {}, artifacts: {},
    storage: {}, lifecycle: [], workload: { buyRate: rate, queryRate: rate, minimumPostFaultMs: measureAfterMs, stock: 2000 },
    clientJournal: 'client.ndjson', clock: 'monotonic ms relative to Node process; UTC anchor', startedUtc: new Date().toISOString(),
    startedAt: clock() };
  const apps = fixture(options, state);
  const append = event => fs.writeSync(client, JSON.stringify(event) + '\n');
  const events = () => fs.readFileSync(journal, 'utf8').trim().split(/\r?\n/).filter(Boolean).map(line => JSON.parse(line));
  const mark = (event, details = {}) => state.lifecycle.push({ event, at: clock(), ...details });
  let blocker, proxy, stream, stopStream, background, stopBackground, poolObservations;
  let attemptNumber = 0;

  function identity(lane, operation, item, target, extra) {
    return { attempt: ++attemptNumber, lane, operation, activity: item.activity, user: item.user, key: item.key, target, ...extra };
  }

  const pathFor = (operation, activity) =>
    '/api/seckill/' + activity + '/' + (operation === 'buy' ? 'buy' : 'receipt') + '?receiptVersion=2';

  async function observe(row, options = {}) {
    append({ ...row, kind: 'send', at: clock() });
    let outcome;
    try {
      const response = await apps.call(row.operation === 'buy' ? 'POST' : 'GET', pathFor(row.operation, row.activity), { ...row, ...options });
      outcome = { ...row, kind: 'reply', at: clock(), response };
    } catch (error) {
      outcome = { ...row, kind: 'reply', at: clock(), transport: error.cause?.code ?? error.name };
    }
    append(outcome);
    return outcome;
  }

  async function probe(lane, operation, item, target, options = {}) {
    const row = identity(lane, operation, item, target);
    append({ ...row, kind: 'plan', at: clock() });
    return observe(row, options);
  }

  function expectReceipt(reply, order) {
    assert.ok(durable(reply.response), JSON.stringify(reply));
    const actual = reply.response.data.orderId;
    if (order !== undefined) assert.equal(actual, order);
    return actual;
  }

  function expectMissing(reply) {
    assert.deepEqual(reply.response, { http: 200, code: 0, data: null }, JSON.stringify(reply));
  }

  async function orderVisible(row, order, target, record) {
    const at = clock();
    let response;
    try { response = await apps.call('GET', '/api/orders/' + order, { user: row.user, target, timeout: orderVisibleTimeoutMs }); }
    catch (error) {
      record?.({ at, completedAt: clock(), transport: error.cause?.code ?? error.name });
      throw error;
    }
    record?.({ at, completedAt: clock(), http: response.http, code: response.code, returnedOrder: response.data?.orderId ?? null });
    const item = response.data;
    if (response.http !== 200 || response.code !== 0 || item == null) return false;
    assert.equal(item.orderId, order);
    assert.equal(String(item.userId), String(row.user));
    assert.equal(String(item.activityId), row.activity);
    assert.equal(item.quantity, 1);
    assert.equal(item.status, 0);
    return true;
  }

  async function visibleSoon(row, reply) {
    const order = reply.response?.data?.orderId;
    const deadline = () => row.at >= state.faultAt - 2000 && row.at < state.faultAt ?
      state.faultAt + measureAfterMs : reply.at + 18000;
    const record = probe => fs.writeSync(visibilityJournal, JSON.stringify({ attempt: row.attempt, activity: row.activity,
      user: row.user, key: row.key, order, ...probe }) + '\n');
    while (!signal.aborted && clock() < deadline()) {
      try {
        if (await orderVisible(row, order, 'B', record)) {
          append({ ...row, kind: 'visible', at: clock(), order });
          return;
        }
      } catch (error) {
        if (error instanceof assert.AssertionError) throw error;
      }
      await delay(clock() - row.at < 2000 ? 140 : 500);
    }
  }

  async function recordPool(point) {
    const at = clock();
    const metrics = await apps.poolEvidence();
    fs.appendFileSync(join(output, 'pools.ndjson'), JSON.stringify({ point, at, observedAt: clock(), metrics }) + '\n');
  }

  async function observePoolRecovery() {
    await delay(0);
    const end = clock() + 16000;
    while (!signal.aborted && clock() < end) {
      await recordPool('recovery');
      await delay(1000);
    }
  }

  function launchStream(loadActivity, reference, end) {
    const first = clock() + 300;
    const plans = [];
    let stopping = false;
    const httpInFlight = new Set();
    const backgroundChecks = new Set();
    const failures = [];
    for (let i = 0, at = first; at < end; i++, at += intervalMs) {
      const rows = [
        identity('load', 'buy', { activity: loadActivity.id, user: 601000 + i, key: 'load-' + i }, 'A'),
        identity('load', 'receipt', reference, 'B', { expectedOrder: reference.order })
      ];
      for (const row of rows) {
        const header = { ...row, kind: 'plan', at };
        append(header);
        plans.push(header);
      }
    }
    stopStream = () => { stopping = true; };
    stream = (async () => {
      let next = 0;
      try {
        for (; next < plans.length; next++) {
          if (stopping || signal.aborted) break;
          const row = plans[next];
          let wait = row.at - clock();
          while (wait > 0 && !stopping && !signal.aborted) {
            await delay(wait);
            wait = row.at - clock();
          }
          if (stopping || signal.aborted) break;
          if (clock() >= row.at + intervalMs || httpInFlight.size >= 96) {
            append({ ...row, kind: 'hole', at: clock(), reason: httpInFlight.size >= 96 ? 'in-flight limit' : 'missed start slot' });
            continue;
          }
          const outcome = observe(row).then(reply => {
            if (row.operation === 'buy' && durable(reply.response)) {
              const check = visibleSoon(row, reply).catch(error => failures.push(error))
                .finally(() => backgroundChecks.delete(check));
              backgroundChecks.add(check);
            }
          }).catch(error => failures.push(error)).finally(() => httpInFlight.delete(outcome));
          httpInFlight.add(outcome);
        }
      } finally {
        for (; next < plans.length; next++) append({ ...plans[next], kind: 'hole', at: clock(), reason: 'run stopped' });
        await Promise.all(httpInFlight);
        await Promise.all(backgroundChecks);
      }
      if (failures.length) throw failures[0];
      return { first, end, planned: plans.length };
    })();
    stream.catch(() => {});
    return first;
  }

  async function holdInventory(fixture) {
    blocker = startSqlSession(fixture.port);
    blocker.once('error', () => {});
    const ready = new Promise((resolve, reject) => {
      const deadline = setTimeout(() => reject(new Error('Timed out taking inventory row lock')), 4500);
      let received = '';
      blocker.stdout.setEncoding('utf8').on('data', data => {
        received += data;
        const witness = received.match(/W2_LOCK_HELD\t([1-9]\d*)\r?\n/);
        if (witness) {
          clearTimeout(deadline);
          resolve(witness[1]);
        }
      });
      blocker.once('close', code => {
        clearTimeout(deadline);
        reject(new Error('Inventory lock session closed: ' + code));
      });
    });
    blocker.stdin.write('START TRANSACTION; SELECT remaining FROM ' + inventoryTable + ' WHERE activity_id=' +
      fixture.activity + " FOR UPDATE; SELECT 'W2_LOCK_HELD',CONNECTION_ID();\n");
    return ready;
  }

  async function responseDrop(item) {
    const nonce = randomUUID();
    let stored;
    let downstream;
    proxy = createServer((incoming, outgoing) => {
      if (incoming.method !== 'POST' || incoming.url !== pathFor('buy', item.activity) ||
          incoming.headers['x-w2-fault-nonce'] !== nonce || incoming.headers['idempotency-key'] !== item.key || downstream) {
        outgoing.writeHead(400).end();
        return;
      }
      downstream = outgoing;
      const headers = { authorization: incoming.headers.authorization, 'Idempotency-Key': item.key };
      const upstream = request({ hostname: '127.0.0.1', port: apps.gatewayA, path: incoming.url, method: 'POST', headers }, response => {
        let body = '';
        response.setEncoding('utf8').on('data', chunk => {
          body += chunk;
          if (body.length > 8192) upstream.destroy(new Error('Proxy response limit'));
        });
        response.on('end', () => {
          try {
            const value = JSON.parse(body);
            stored = { at: clock(), http: response.statusCode, code: value.code, data: value.data };
          } catch { outgoing.destroy(); }
        });
      });
      upstream.on('error', () => outgoing.destroy());
      upstream.setTimeout(4500, () => upstream.destroy());
      upstream.end();
    });
    await new Promise((resolve, reject) => proxy.once('error', reject).listen(0, '127.0.0.1', resolve));
    const reply = probe('lost-before-fault', 'buy', item, 'A', { port: proxy.address().port, nonce, timeout: 35000 });
    const captured = await poll(() => stored, 7, 'Proxy captured the complete upstream v2 response');
    assert.ok(durable(captured), JSON.stringify(captured));
    return { captured, reply, drop: () => {
      assert.ok(downstream && !downstream.headersSent && !downstream.destroyed, 'Client response already released');
      downstream.destroy();
    } };
  }

  const singleReceipt = (port, row) => sql(port, 'SELECT order_id FROM ' + receiptTable +
    ' WHERE activity_id=' + row.activity + ' AND user_id=' + row.user + " AND request_key='" + row.key + "'");
  const remaining = (port, activity) => sql(port, 'SELECT remaining FROM ' + inventoryTable + ' WHERE activity_id=' + activity).then(Number);

  async function lockWitness(port, activity, blockingConnection) {
    return sql(port, 'SELECT t.PROCESSLIST_ID,t.PROCESSLIST_USER,l.OBJECT_SCHEMA,l.OBJECT_NAME,l.LOCK_STATUS,l.LOCK_DATA,b.PROCESSLIST_ID ' +
      'FROM performance_schema.data_lock_waits w JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID ' +
      'JOIN performance_schema.threads t ON t.THREAD_ID=w.REQUESTING_THREAD_ID ' +
      'JOIN performance_schema.threads b ON b.THREAD_ID=w.BLOCKING_THREAD_ID ' +
      "WHERE t.PROCESSLIST_USER='w2_seckill_a' AND l.OBJECT_SCHEMA='mall_seckill' AND l.OBJECT_NAME='seckill_admission_inventory' " +
      "AND l.LOCK_STATUS='WAITING' AND l.LOCK_DATA='" + activity + "' AND b.PROCESSLIST_ID=" + blockingConnection);
  }

  async function pendingAt(port) {
    const row = await sql(port, 'SELECT COUNT(*),COALESCE(MAX(TIMESTAMPDIFF(MICROSECOND,accepted_at,CURRENT_TIMESTAMP(3)) DIV 1000),0),' +
      'COALESCE(SUM(NOT EXISTS(SELECT 1 FROM ' + orderTable + ' o WHERE o.order_id=r.order_id)),0) ' +
      'FROM ' + receiptTable + ' r WHERE r.retry_at IS NOT NULL', 'root', 1600);
    const [pending, oldestMs, missingOrders] = row.split('\t').map(Number);
    assert.ok([pending, oldestMs, missingOrders].every(n => Number.isSafeInteger(n) && n >= 0));
    return { pending, oldestMs, missingOrders };
  }

  function monitorBacklog(getPort) {
    const raw = join(output, 'backlog.ndjson');
    const fd = fs.openSync(raw, 'ax');
    const rows = [];
    let stopping = false;
    let nextStorageCheck = Infinity;
    stopBackground = () => { stopping = true; };
    background = (async () => {
      try {
        while (!stopping && !signal.aborted) {
          const at = clock();
          const port = getPort();
          let point;
          try { point = port ? { ...await pendingAt(port), port } : { error: 'primary not yet verified' }; }
          catch (error) { point = { error: options.redact(error.message).slice(0, 240), port }; }
          const sample = { at, observedAt: clock(), ...point };
          rows.push(sample);
          fs.writeSync(fd, JSON.stringify(sample) + '\n');
          if (!port) nextStorageCheck = Math.min(nextStorageCheck, at + 8000);
          if (port && at >= nextStorageCheck) {
            try { await Promise.all([sampleMysql(), apps.sampleStorage()]); }
            catch (error) { cancel(error); throw error; }
            nextStorageCheck = at + 8000;
          }
          await delay(850);
        }
      } finally { fs.closeSync(fd); }
      return rows;
    })();
    background.catch(() => {});
  }

  async function audit(port, activities) {
    const rows = { receipts: [], orders: [], stock: [] };
    const columns = ['orderId', 'userId', 'activityId', 'quantity', 'durableAdmission', 'stockBucket', 'productCode']
      .map(field => "JSON_UNQUOTE(JSON_EXTRACT(payload,'$." + field + "'))");
    for (const { id: activity } of activities) {
      for (let page = 0; page < 8; page++) {
        const limit = ' WHERE activity_id=' + activity + ' ORDER BY order_id LIMIT 120 OFFSET ' + page * 120;
        const data = await sql(port, 'SELECT order_id,user_id,CAST(request_key AS CHAR),active,retry_at IS NOT NULL,' +
          columns.join(',') + ' FROM ' + receiptTable + limit);
        const records = data ? data.split(/\r?\n/).map(line => line.split('\t')) : [];
        for (const [order, user, key, active, pending, ...payload] of records) {
          rows.receipts.push({ activity, order, user: Number(user), key, active: Number(active), pending: Number(pending), payload });
        }
        const orders = await sql(port, 'SELECT order_id,user_id,quantity,stock_bucket,status,product_code,total_amount FROM ' + orderTable + limit);
        const orderRows = orders ? orders.split(/\r?\n/).map(line => line.split('\t')) : [];
        for (const [order, user, qty, bucket, status, product, amount] of orderRows) {
          rows.orders.push({ activity, order, user: Number(user), quantity: Number(qty), bucket: Number(bucket), state: Number(status), product, amount });
        }
        if (records.length < 120 && orderRows.length < 120) break;
        assert.ok(page < 7, 'Audit row budget exceeded');
      }
      const raw = await sql(port, 'SELECT a.total_stock,i.remaining,i.revision,i.frozen,a.sold_count,s.quantity,p.available,p.verified,' +
        '(SELECT COUNT(*) FROM mall_seckill.seckill_sold_contribution WHERE activity_id=a.id) FROM mall_seckill.seckill_activity a ' +
        'JOIN ' + inventoryTable + ' i ON i.activity_id=a.id JOIN mall_seckill.sku_activity_allocation s ON s.activity_id=a.id ' +
        'JOIN mall_seckill.sku_inventory p ON p.product_code=a.product_code WHERE a.id=' + activity);
      const [total, remaining, revision, frozen, sold, allocation, available, verified, contributions] = raw.split('\t').map(Number);
      rows.stock.push({ activity, total, remaining, revision, frozen, sold, allocation, available, verified, contributions });
    }
    return rows;
  }

  async function waitUntilSettled(port, activities) {
    await poll(async () => {
      if ((await pendingAt(port)).pending !== 0) return false;
      const missing = await sql(port, 'SELECT COUNT(*) FROM ' + receiptTable + ' r LEFT JOIN ' + orderTable + ' o ON o.order_id=r.order_id ' +
        'JOIN mall_seckill.seckill_activity a ON a.id=r.activity_id WHERE o.order_id IS NULL AND a.id IN (' + activities.map(a => a.id).join(',') + ')');
      return missing === '0';
    }, 120, 'SQL outbox and orders settle');
  }

  async function exercise({ originalPort, oldUuid, failover, rejoin }) {
    mark('fixture-ready', { oldUuid });
    const controlled = await apps.createActivity('control', 12);
    const loaded = await apps.createActivity('load', state.workload.stock);
    const activities = [controlled, loaded];
    state.activities = activities;
    const fixture = (user, key) => ({ activity: controlled.id, user, key });
    const ack = fixture(501101, 'original-ack');
    const lost = fixture(501102, 'lost-response');
    const pre = fixture(501103, 'pre-commit');
    const fresh = fixture(501104, 'fresh-on-new-primary');

    const forbidden = await apps.call('POST', '/api/seckill/activities/' + controlled.id + '/publish', { user: ack.user, target: 'A', body: {} });
    assert.equal(forbidden.code, 403, 'Buyer identity must reach the same gateway and be denied administrator access');
    state.gatewayIdentity = { target: 'A', administratorCreatedAndPublished: true, buyerPublish: forbidden };
    ack.order = await poll(async () => {
      const readiness = await probe('readiness', 'receipt', ack, 'A');
      return readiness.response?.http === 200 && readiness.response.code === 0 && readiness.response.data === null;
    }, 15, 'Gateway receipt route').then(async () => expectReceipt(await probe('ack-before-fault', 'buy', ack, 'A')));
    fs.fsyncSync(client);
    assert.equal(await singleReceipt(originalPort, ack), ack.order);
    await poll(() => orderVisible(ack, ack.order, 'A'), 20, 'ACK fixture traverses Kafka to an order');
    state.gatewayIdentity.buyerAcceptedAndOrderVisible = true;
    state.controlled.ack = { ...ack };
    await recordPool('before-load');
    phase('starting scheduled purchase and receipt streams');
    const end = clock() + measureAfterMs + 30000;
    const first = launchStream(loaded, ack, end);
    let samplePort = originalPort;
    monitorBacklog(() => samplePort);
    await delay(Math.max(0, first + 18800 - clock()), undefined, { signal });
    const dropped = await responseDrop(lost);
    lost.order = dropped.captured.data.orderId;
    assert.equal(await singleReceipt(originalPort, lost), lost.order);
    state.controlled.lost = { ...lost, independentlyReadOnOriginal: true, upstream: dropped.captured };
    const blockingConnection = await holdInventory({ ...pre, port: originalPort });
    let preReply;
    const intent = probe('pre-before-fault', 'buy', pre, 'A').then(reply => { preReply = reply; return reply; });
    const lock = await poll(() => lockWitness(originalPort, pre.activity, blockingConnection), 3,
      'Real pre-commit purchase waits on its inventory row');
    assert.equal(await singleReceipt(originalPort, pre), '');
    assert.equal(preReply, undefined, 'Pre-commit purchase terminated before primary isolation');
    state.controlled.pre = { ...pre, lock, absentOnOriginalWhileBlocked: true };
    phase('killing original MySQL primary with pre-commit transaction blocked');
    let current;
    let controlledError;
    try {
      current = await failover(() => {
        assert.equal(preReply, undefined, 'Pre-commit purchase stopped before fault');
        state.faultAt = clock();
        state.faultUtc = new Date().toISOString();
        samplePort = undefined;
        dropped.drop();
        poolObservations = observePoolRecovery();
        poolObservations.catch(cancel);
      });
      samplePort = current.port;
      mark('router-new-primary', { uuid: current.uuid });
      const lostReply = await dropped.reply;
      assert.ok(lostReply.transport && !lostReply.response && lostReply.at >= state.faultAt, 'Client must observe a lost HTTP response');
      const failed = await intent;
      assert.ok(!durable(failed.response) && failed.at >= state.faultAt, 'Pre-commit client must remain unacknowledged');
      assert.equal(await singleReceipt(current.port, pre), '');
      assert.equal(await singleReceipt(current.port, lost), lost.order);
      assert.equal(await singleReceipt(current.port, ack), ack.order);
      state.controlled.pre.absentOnNewBeforeReplay = true;

      for (const item of [ack, lost]) {
        for (const operation of ['receipt', 'buy']) {
          await poll(async () => {
            const reply = await probe('replacement-instance', operation, item, 'B');
            if (!durable(reply.response)) return false;
            return expectReceipt(reply, item.order);
          }, 28, 'Original ' + operation + ' through replacement gateway');
        }
        expectMissing(await probe('wrong-owner', 'receipt', { ...item, user: 505000 }, 'B'));
        expectMissing(await probe('wrong-key', 'receipt', { ...item, key: 'wrong-' + item.key }, 'B'));
        await poll(() => orderVisible(item, item.order, 'B'), 35, 'Original order through replacement gateway');
      }
      expectMissing(await probe('pre-retry-missing', 'receipt', pre, 'B'));
      const beforeFresh = await remaining(current.port, controlled.id);
      assert.equal(beforeFresh, controlled.stock - 2);
      const freshReply = await probe('fresh-candidate', 'buy', fresh, 'B');
      fresh.order = expectReceipt(freshReply);
      assert.ok(![ack.order, lost.order].includes(fresh.order));
      assert.equal(await singleReceipt(current.port, fresh), fresh.order);
      const afterFresh = await remaining(current.port, controlled.id);
      assert.equal(afterFresh, beforeFresh - 1);
      expectReceipt(await probe('fresh-check', 'receipt', fresh, 'A'), fresh.order);
      await poll(() => orderVisible(fresh, fresh.order, 'B'), 35, 'Fresh order');
      state.controlled.fresh = { ...fresh, beforeFresh, afterFresh, newPrimary: current.uuid, attempt: freshReply.attempt };
      const retried = await probe('pre-retry-buy', 'buy', pre, 'B');
      pre.order = expectReceipt(retried);
      assert.ok(![ack.order, lost.order, fresh.order].includes(pre.order));
      expectReceipt(await probe('pre-after-retry', 'receipt', pre, 'B'), pre.order);
      await poll(() => orderVisible(pre, pre.order, 'B'), 35, 'Pre-commit first successful order on replacement');
      state.controlled.pre.orderAfterRetry = pre.order;
    } catch (error) {
      controlledError = error;
      state.controlled.error = options.redact(error.message);
      if (state.faultAt === undefined || signal.aborted) throw error;
    }

    await Promise.all([sampleMysql(), apps.sampleStorage()]);
    const arrival = await stream;
    stopBackground();
    const samples = await background;
    fs.fsyncSync(client);
    const tickets = loadRows(events());
    state.arrival = { ...arrival, sent: tickets.filter(r => r.send).length, holes: tickets.filter(r => r.hole).length };
    assert.ok(state.faultAt - arrival.first >= 17000 && arrival.end - state.faultAt >= measureAfterMs, 'Missing required measurement coverage');
    state.localScore = scoreRecovery(tickets, state.faultAt, arrival.end, rate);
    state.faultEffects = summarizeFault(tickets, state.faultAt);
    state.backlog = backlogScore(samples, tickets, state.localScore, state.faultAt, arrival.end, rate);
    report('windows', { faultAt: state.faultAt, ...state.localScore, backlog: state.backlog });
    if (!current) {
      report('fault-effects', state.faultEffects);
      throw controlledError;
    }
    phase('reconciling acknowledged and unconfirmed purchases');
    let settlementError;
    try { await waitUntilSettled(current.port, activities); }
    catch (error) { settlementError = error; }
    const primary = await audit(current.port, activities);
    report('primary-sql', primary);
    const visibilityDeadline = crossingVisibilityDeadline(state.localScore, state.faultAt, arrival.end);
    state.faultEffects = summarizeFault(tickets, state.faultAt, primary, visibilityDeadline);
    report('fault-effects', state.faultEffects);
    state.localSloPassed = state.localScore.buy.passed && state.localScore.receipt.passed &&
      state.backlog.passed && state.faultEffects.crossingVisibilityPassed;
    if (settlementError) throw settlementError;
    if (controlledError) throw controlledError;
    stockCheck(primary, activities);
    const controlledOnly = primary.receipts.filter(r => r.activity === controlled.id);
    const freshEvents = events().filter(row => row.lane === 'fresh-candidate' && row.kind === 'reply');
    assert.equal(freshEvents.filter(row => durable(row.response)).length, 1);
    assert.equal(freshEvents.length, 1, 'Controlled fresh candidate must succeed on its first attempt');
    const preRetried = primary.receipts.find(r => r.order === pre.order);
    assert.ok(preRetried, 'Missing order from the replacement pre-commit first success');
    assert.equal(receiptKey(preRetried), receiptKey(pre));
    assert.equal(controlledOnly.length, 4);
    const tallies = reconcileFirstPurchases(events(), primary);
    assert.ok(tallies.unknownCommitted.some(row => receiptKey(row) === receiptKey(lost) && row.order === lost.order));
    assert.deepEqual(tallies.retriedAcknowledgedOrders, [{ activity: pre.activity, user: pre.user, key: pre.key, order: pre.order }]);
    assert.equal(tallies.acknowledged + tallies.unknownCommitted.length + tallies.retriedAcknowledged, primary.receipts.length);
    report('client-sql-join', tallies);
    for (const receipt of tallies.unknownCommitted) {
      expectReceipt(await probe('unconfirmed-sql-commit', 'receipt', receipt, 'B'), receipt.order);
      assert.ok(await orderVisible(receipt, receipt.order, 'B'));
    }
    state.outcomes = { acknowledged: tallies.acknowledged, unknownCommitted: tallies.unknownCommitted.length,
      retriedAcknowledged: tallies.retriedAcknowledged, noReceipt: tallies.noReceipt.length, holes: tallies.holes,
      orders: primary.orders.length, receipts: primary.receipts.length };
    state.kafka = await apps.kafkaEvidence();
    assert.ok(state.kafka.totals[durableTopic] >= primary.receipts.length);
    assert.ok(state.kafka.totals[createdTopic] >= primary.orders.length);
    assert.equal(state.kafka.totals[dlqTopic], 0);
    for (const activity of activities) {
      const tag = 'seckill:{' + activity.id + '}:';
      const projection = await apps.redisCommand('MGET', tag + 'status', ...Array.from({ length: 16 }, (_, n) => tag + 'stock:' + n));
      const [status, ...buckets] = projection.split(/\r?\n/);
      const row = primary.stock.find(r => r.activity === activity.id);
      assert.equal(status, 'D:' + row.revision + ':' + row.remaining);
      assert.equal(buckets.length, 16);
      assert.ok(buckets.every(value => /^\d+$/.test(value)));
      assert.equal(buckets.reduce((sum, value) => sum + Number(value), 0), row.remaining);
      row.redis = { status, buckets: buckets.map(Number) };
    }
    report('redis-projection', primary.stock);
    for (const row of primary.stock) delete row.redis;
    phase('validating the fenced former primary after replication catch-up');
    const rejoined = await rejoin();
    await assert.rejects(sql(rejoined, 'UPDATE ' + inventoryTable + ' SET remaining=remaining+1 WHERE activity_id=' + controlled.id,
      'w2_seckill_a'), /1290|offline mode|read.only/i);
    const secondary = await audit(rejoined, activities);
    report('secondary-sql', secondary);
    stockCheck(secondary, activities);
    assert.deepEqual(secondary, primary);
    assert.equal(await singleReceipt(rejoined, fresh), fresh.order);
    await Promise.all([sampleMysql(), apps.sampleStorage()]);
    state.correctnessPassed = true;
  }

  async function stop() {
    stopStream?.();
    stopBackground?.();
    blocker?.kill();
    if (proxy) {
      proxy.closeAllConnections();
      await new Promise(resolve => proxy.close(resolve));
    }
    await Promise.allSettled([stream, background, poolObservations]);
    fs.fsyncSync(client);
    fs.closeSync(client);
    fs.closeSync(visibilityJournal);
    await apps.stop();
  }

  return { state, prepare: apps.prepare, exercise, stop, diagnostics: apps.diagnostics };
}

module.exports = { seckillHa };
