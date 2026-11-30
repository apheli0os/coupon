const { execFile } = require('node:child_process');
const { closeSync, fdatasyncSync, openSync, writeSync } = require('node:fs');
const { join } = require('node:path');
const { performance } = require('node:perf_hooks');
const { setTimeout: delay } = require('node:timers/promises');
const { promisify } = require('node:util');
const { createHash } = require('node:crypto');
const { addCount, auditStage, classifyPurchase, classifyTransport, isAdmissionRejection, receiptId } = require('./capacity-audit.cjs');
const execute = promisify(execFile);

const ok = response => response.http === 200 && response.json?.code === 0;
const currentMs = () => performance.timeOrigin + performance.now();
class InvalidSnapshot extends Error {}
async function snapshotFingerprint(bytes, order, read) {
  const length = Number(bytes);
  if (!Number.isSafeInteger(length) || length <= 0) throw new Error('Invalid export length');
  const hash = createHash('sha256');
  const marker = Buffer.from(String(order));
  let offset = 0, chunks = 0, containsOrder = false, firstChunk;
  let tail = Buffer.alloc(0);
  while (offset < length) {
    const response = await read(offset);
    const block = response?.bytes;
    if (response?.http !== 200) throw new Error('Export HTTP ' + response?.http + ' at offset ' + offset);
    if (!Buffer.isBuffer(block) || !block.length || block.length > length - offset) throw new InvalidSnapshot('Invalid export content at offset ' + offset);
    if (!firstChunk) firstChunk = createHash('sha256').update(block).digest('hex');
    if (!containsOrder) {
      const joined = Buffer.concat([tail, block]);
      containsOrder = joined.includes(marker);
      tail = Buffer.from(joined.subarray(Math.max(0, joined.length - marker.length + 1)));
    }
    hash.update(block);
    chunks++;
    offset += block.length;
  }
  if (!containsOrder) throw new InvalidSnapshot('Missing original order in export');
  return { bytes: offset, chunks, sha256: hash.digest('hex'), firstChunk };
}

const peer = (verb, ...flags) => execute('powershell', ['-ExecutionPolicy', 'Bypass', '-File',
  join(__dirname, verb + '-apps.ps1'), 'order-peer', ...flags], { windowsHide: true, timeout: 30000 });

function observed(metrics) {
  let partitions = 0, reads = 0;
  for (const line of metrics.split('\n')) {
    const value = Number(line.slice(line.lastIndexOf(' ') + 1));
    if (line.startsWith('kafka_consumer_coordinator_assigned_partitions{')
        && /client_id="consumer-order-admission-v2-group-\d+"/.test(line)) partitions += value;
    if (line.startsWith('http_server_requests_seconds_count{') && line.includes('uri="/api/orders/{orderId}"')
        && line.includes('status="200"')) reads += value;
  }
  return { partitions, reads };
}

async function haLoad({ rate, state, credential, stockActivity, query, request, redisStock, metric, headroom }) {
  if (process.env.BENCH_HTTP_HA !== '1') throw new Error('Start the environment with BENCH_HTTP_HA=1 first');
  if (!Number.isInteger(rate) || rate < 1 || rate > 1250) throw new Error('Invalid HA load rate');
  if (headroom() < 1.3) throw new Error('Insufficient headroom for the second order JVM');
  const abort = new AbortController();
  let minimum = headroom();
  const guard = setInterval(() => {
    minimum = Math.min(minimum, headroom());
    if (minimum < 0.25) abort.abort(new Error('Training memory reserve reached'));
  }, 250);
  const verify = () => abort.signal.throwIfAborted();
  const time = () => Math.round(currentMs());
  const pause = ms => delay(ms, undefined, { signal: abort.signal });
  let startedPeer = false, finished = false, launched = 0, dropped = 0, scheduled = 0, killTime;
  let phase = 'start_order_peer', id, baseline, lastReplicaSample;
  const firstUser = 87000000;
  const acknowledged = new BigUint64Array(rate * 82 + 1);
  const unknown = new Uint8Array(acknowledged.length);
  const origins = new Array(acknowledged.length), buyClasses = {};
  const pending = new Set(), receipts = new Map(), outcomes = {}, samples = [], reads = [];
  let backlogRecovered, fullOwnership, firstOrder, firstRefusal, resumedOrder, firstFreshOrder, reopened, lastProgress;
  let monitor, journal, exportId, exportReader, liveExport, kill;
  const liveExportAttempts = [];
  const exportOwner = credential(87999999, 'ADMIN');
  const exportPath = '/api/orders/admin/exports';
  const families = 'kafka_consumer_coordinator_assigned_partitions,http_server_requests_seconds,http_server_requests_seconds_count';
  const scrape = async port => observed((await request(port, '/actuator/prometheus?includedNames=' + families, null)).text);
  try {
    await peer('start');
    startedPeer = true;
    const stock = rate * 100 + 3;
    phase = 'prepare_canary';
    id = await stockActivity(stock);
    const canaryUser = firstUser;
    const jwt = credential(canaryUser);
    const readyDeadline = currentMs() + 90000;
    let canary;
    do {
      verify();
      canary = await request(33180, '/api/seckill/' + id + '/buy', jwt, 'POST', 'cap-' + id + '-0').catch(() => null);
      if (canary && ok(canary)) break;
      await pause(250);
    } while (currentMs() < readyDeadline);
    if (!canary || !ok(canary) || !receiptId(canary.json.data)) throw new Error('Could not establish a pre-fault order');
    acknowledged[0] = BigInt(canary.json.data);
    origins[0] = 'accepted';
    journal = openSync(join(state, 'ha-accepted-' + id + '.jsonl'), 'wx');
    writeSync(journal, JSON.stringify([String(canary.json.data), canaryUser]) + '\n');
    receipts.set(String(canary.json.data), canaryUser);
    const detail = () => request(33180, '/api/orders/' + canary.json.data, jwt);
    const untilReady = currentMs() + 90000;
    phase = 'wait_for_both_replicas';
    while (currentMs() < untilReady) {
      verify();
      await detail().catch(() => null);
      const counts = await Promise.all([scrape(33183), scrape(33187)]).catch(() => null);
      if (counts) lastReplicaSample = counts;
      if (counts && counts.every(n => n.partitions > 0 && n.reads > 0) && counts[0].partitions + counts[1].partitions === 8) {
        baseline = counts;
        break;
      }
      await pause(250);
    }
    if (!baseline) throw new Error('Both HTTP replicas must handle a read and own live partitions before injection');
    phase = 'reference_export';
    const created = await request(33187, exportPath, exportOwner, 'POST');
    if (!ok(created) || !/^[a-f\d-]{36}$/.test(created.json.data?.id)) throw new Error('Peer failed to create canary export');
    exportId = created.json.data.id;
    const artifact = exportPath + '/' + exportId;
    const readSnapshot = (port, bytes) => snapshotFingerprint(bytes, canary.json.data, offset => {
      verify();
      return request(port, artifact + '/content?offset=' + offset, exportOwner);
    });
    const exportDeadline = currentMs() + 15000;
    let reference;
    do {
      verify();
      const status = await request(33183, artifact, exportOwner);
      if (ok(status) && status.json.data?.state === 'READY') {
        reference = await readSnapshot(33187, status.json.data.bytes);
        break;
      }
      await pause(200);
    } while (currentMs() < exportDeadline);
    if (!reference) throw new Error('Existing order snapshot was not readable on the second replica');
    const start = currentMs(), killAt = start + 12000, stopAt = start + 82000;
    phase = 'send_purchases';
    const downloadDuringPurchases = async () => {
      while (!finished && currentMs() < stopAt) {
        verify();
        const attempt = { started_at_ms: time(), launched_before: launched };
        liveExportAttempts.push(attempt);
        try {
          const snapshot = await readSnapshot(33180, reference.bytes);
          attempt.finished_at_ms = time();
          attempt.launched_after = launched;
          if (snapshot.sha256 !== reference.sha256 || snapshot.bytes !== reference.bytes) {
            throw new InvalidSnapshot('Published export content changed');
          }
          if (attempt.launched_after > attempt.launched_before && attempt.finished_at_ms <= stopAt) {
            liveExport = snapshot;
            return;
          }
        } catch (error) {
          attempt.error = error.message;
          if (error instanceof InvalidSnapshot) throw error;
        }
        await pause(300);
      }
    };
    const drill = async () => {
      while (!finished) {
        verify();
        const sent = time();
        const response = await detail().catch(() => null);
        const at = time();
        const readable = response && ok(response) && String(response.json.data?.orderId) === String(canary.json.data);
        reads.push([at, !!readable, sent]);
        const [part, lag, admitting] = await Promise.all([scrape(33183),
          metric('mall.gateway.adaptive.kafka.lag'), metric('mall.gateway.adaptive.kafka.admitting')]).catch(() => []);
        const measured = time();
        samples.push({ at: measured, partitions: part?.partitions, lag, admitting, accepted: receipts.size });
        if (killTime && part?.partitions === 8 && fullOwnership == null) fullOwnership = measured;
        if (fullOwnership && lag === 0 && admitting === 1 && backlogRecovered == null) backlogRecovered = measured;
        await pause(200);
      }
    };
    monitor = drill().catch(e => { if (!abort.signal.aborted) abort.abort(e); });
    let index = 0;
    while (index < rate * 82) {
      verify();
      if (!kill && currentMs() >= killAt) {
        kill = peer('stop', '-MeasureExit').then(result => {
          killTime = JSON.parse(result.stdout.trim()).exit_confirmed_ms;
          startedPeer = false;
          exportReader = downloadDuringPurchases().catch(e => { if (!abort.signal.aborted) abort.abort(e); });
        }).catch(e => abort.abort(e));
      }
      const due = currentMs() >= stopAt ? rate * 82 : Math.floor((currentMs() - start) * rate / 1000);
      while (index < due) {
        const sequence = ++index;
        const user = firstUser + sequence;
        scheduled = sequence;
        if (pending.size >= 512) { dropped++; continue; }
        launched++;
        const token = credential(user);
        const sent = time();
        const task = request(33180, '/api/seckill/' + id + '/buy', token, 'POST', 'cap-' + id + '-' + sequence).then(res => {
          const at = time();
          const label = res.http + '/' + (res.json?.code ?? 'invalid');
          outcomes[label] = (outcomes[label] || 0) + 1;
          const kind = origins[sequence] = classifyPurchase(res);
          addCount(buyClasses, kind);
          if (kind === 'accepted') {
            const order = String(res.json.data);
            acknowledged[sequence] = BigInt(order);
            receipts.set(order, user);
            writeSync(journal, JSON.stringify([order, user]) + '\n');
            if (killTime && at >= killTime && firstOrder == null) firstOrder = at;
            if (killTime && sent >= killTime && firstFreshOrder == null) firstFreshOrder = at;
            if (firstRefusal != null && at > firstRefusal && resumedOrder == null) resumedOrder = at;
            if (firstRefusal != null && sent > firstRefusal && reopened == null) reopened = at;
          } else {
            if (kind.startsWith('unknown_')) unknown[sequence] = 1;
            if (isAdmissionRejection(kind) && killTime && sent >= killTime && firstRefusal == null) firstRefusal = at;
          }
        }, e => {
          const kind = origins[sequence] = classifyTransport(e);
          addCount(buyClasses, kind);
          if (kind.startsWith('unknown_')) unknown[sequence] = 1;
          const reason = 'transport/' + (e.code || e.name);
          outcomes[reason] = (outcomes[reason] || 0) + 1;
        }).catch(e => abort.abort(e)).finally(() => pending.delete(task));
        pending.add(task);
      }
      await pause(10);
    }
    await kill;
    await Promise.all([...pending]);
    if (exportReader) await exportReader;
    verify();
    if (!killTime) throw new Error('Peer exit was not confirmed');
    phase = 'drain_orders';
    const drainLimit = currentMs() + 60000;
    let consistentSince;
    fdatasyncSync(journal);
    do {
      verify();
      const [rows, sold, durable, pendingDelivery] = (await query('SELECT (SELECT COUNT(*) FROM mall_order.seckill_order WHERE activity_id=' + id
        + '),(SELECT sold_count FROM mall_seckill.seckill_activity WHERE id=' + id
        + '),COUNT(*),COALESCE(SUM(retry_at IS NOT NULL),0) FROM mall_seckill.seckill_admission_receipt WHERE activity_id=' + id)).split(/\s+/).map(Number);
      if (rows >= receipts.size && rows === durable && sold === rows && pendingDelivery === 0 && await metric('mall.gateway.adaptive.kafka.lag') === 0) {
        if (consistentSince == null || consistentSince.rows !== rows) consistentSince = { at: time(), rows };
        if (time() - consistentSince.at >= 1000) { lastProgress = time(); break; }
      } else {
        consistentSince = undefined;
      }
      await pause(400);
    } while (currentMs() < drainLimit);
    finished = true;
    await monitor;
    phase = 'verify_orders';
    const db = new Map();
    let cursor = '';
    for (;;) {
      verify();
      const page = await query('SELECT order_id,user_id FROM mall_order.seckill_order WHERE activity_id=' + id
        + " AND order_id>'" + cursor + "' ORDER BY order_id LIMIT 2000");
      if (!page) break;
      for (const line of page.split(/\r?\n/)) {
        const [order, user] = line.split('\t');
        if (!/^\d+$/.test(order)) throw new Error('Unexpected order identifier in drill cohort');
        db.set(order, user);
        cursor = order;
      }
    }
    const missing = [...receipts].filter(([order, user]) => db.get(order) !== String(user));
    const extra = [...db].filter(([order, user]) => !receipts.has(order) && !unknown[Number(user) - firstUser]);
    const after = reads.filter(([at]) => at >= killTime);
    const freshReads = after.filter(([, , sent]) => sent >= killTime);
    phase = 'download_after_writer_exit';
    const status = await request(33180, artifact, exportOwner);
    const recovered = ok(status) && status.json.data?.state === 'READY'
      ? await readSnapshot(33180, status.json.data.bytes) : null;
    const crossReplicaExport = recovered?.sha256 === reference.sha256 && recovered.bytes === reference.bytes;
    const lastBad = freshReads.reduce((i, [, good], j) => good ? i : j, -1);
    const stable = freshReads.length >= lastBad + 11 ? freshReads[lastBad + 1][0] : null;
    const firstHttp = after.find(([, good]) => good)?.[0];
    const stockLeft = (await redisStock(id)).reduce((a, b) => a + b, 0);
    const admission = (await query('SELECT COUNT(*),COALESCE(SUM(r.retry_at IS NOT NULL),0),'
      + 'COALESCE(SUM(r.active=0 OR o.order_id IS NULL),0),i.remaining,i.frozen '
      + 'FROM mall_seckill.seckill_admission_inventory i JOIN mall_seckill.seckill_admission_receipt r ON r.activity_id=i.activity_id '
      + 'LEFT JOIN mall_order.seckill_order o ON o.order_id=r.order_id AND o.user_id=r.user_id AND o.activity_id=r.activity_id '
      + 'WHERE i.activity_id=' + id + ' GROUP BY i.remaining,i.frozen')).split('\t').map(Number);
    const [durable, pendingDelivery, discrepancies, authoritativeStock, frozen] = admission;
    phase = 'verify_original_receipts';
    const audit = await auditStage(query, id, firstUser, acknowledged, unknown, { receipts: durable, rows: db.size }, {}, origins);
    const unknownCount = unknown.reduce((count, value) => count + value, 0);
    const relative = t => t == null ? null : Math.round(t - killTime);
    return { rate, activity_id: id, baseline, scheduled, launched, client_skipped: dropped, outcomes, buy_response_classes: buyClasses,
      export_read_after_writer_exit: crossReplicaExport, export_chunk_sha256: reference.firstChunk,
      export_snapshot: { writer: reference, gateway_during_purchases: liveExport ?? null, gateway_after_exit: recovered },
      live_export_attempts: liveExportAttempts,
      first_http_success_ms: relative(firstHttp), stable_http_reads_ms: relative(stable), failed_canary_reads: after.filter(([, good]) => !good).length,
      first_fresh_http_success_ms: relative(freshReads.find(([, good]) => good)?.[0]), first_fresh_buy_ack_ms: relative(firstFreshOrder),
      first_buy_ack_sent_after_refusal_ms: relative(reopened),
      all_partitions_ms: relative(fullOwnership), first_buy_ack_ms: relative(firstOrder), first_buy_refusal_ms: relative(firstRefusal),
      next_buy_ack_after_refusal_ms: relative(resumedOrder), healthy_empty_kafka_ms: relative(backlogRecovered), all_orders_reconciled_ms: relative(lastProgress),
      accepted_including_canary: receipts.size, db_orders: db.size, missing_count: missing.length, unexpected_count: extra.length,
      durable_receipts: durable, pending_delivery: pendingDelivery, receipt_order_mismatches: discrepancies, authoritative_stock: authoritativeStock,
      receipt_audit: audit, unknown_responses: unknownCount, unknown_without_order_at_reconciliation: unknownCount - audit.committed_unknown,
      remaining_stock: stockLeft, initial_stock: stock, kill_confirmed_at: new Date(killTime).toISOString(), minimum_headroom_gib: +minimum.toFixed(3),
      samples, canary_reads: reads, passed: crossReplicaExport && liveExport != null && lastProgress != null && fullOwnership != null && backlogRecovered != null
        && firstFreshOrder != null && (firstRefusal == null || reopened != null) && stable != null && !dropped && !missing.length && !extra.length
        && scheduled === rate * 82 && audit.passed && durable === receipts.size + audit.committed_unknown && authoritativeStock === stockLeft
        && !buyClasses.client_unsent_before_connect && !buyClasses.client_unsent_port_exhausted
        && pendingDelivery === 0 && discrepancies === 0 && frozen === 0
        && receipts.size === (outcomes['200/0'] || 0) + 1 && stockLeft + durable === stock };
  } catch (error) {
    return { passed: false, phase, failure: (abort.signal.reason ?? error).message, rate, activity_id: id ?? null,
      baseline, last_replica_sample: lastReplicaSample, scheduled, launched, client_skipped: dropped, outcomes,
      buy_response_classes: buyClasses, samples, canary_reads: reads,
      live_export_attempts: liveExportAttempts, gateway_export_during_purchases: liveExport ?? null,
      accepted_at_interruption: receipts.size, minimum_headroom_gib: +minimum.toFixed(3),
      kill_confirmed_at: killTime ? new Date(killTime).toISOString() : null };
  } finally {
    finished = true;
    if (kill) await kill;
    if (exportReader) await exportReader;
    if (exportId) await request(33183, exportPath + '/' + exportId, exportOwner, 'DELETE').catch(() => {});
    await Promise.allSettled([...pending]);
    if (monitor) await monitor;
    if (journal != null) closeSync(journal);
    clearInterval(guard);
    if (startedPeer) await peer('stop');
  }
}

module.exports = { haLoad, observed, snapshotFingerprint };
