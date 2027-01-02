const { setTimeout: wait, setImmediate: yieldLoop } = require('node:timers/promises');
const { request, credential, setup, id, idleSockets, close, port } = require('./cloud-checkout.cjs');

const cohortStride = 300000;
const wideRates = new Set([2000, 2250, 2500, 3000, 4000]);
const boundedCatchupRates = new Set([4000, 6000, 8000, 10000]);
const rates = new Set([10, 25, 50, 100, 200, 400, 600, 800, 1000, 1100, 1200, 1400, 1600]);

function validate(first, rate, seconds, wide = false, fixedWalletRate = null) {
  const allowed = [5000, 6000, 8000].includes(rate) ? wide && fixedWalletRate === rate && seconds === 30
    : rate === 10000 ? wide && seconds === 15
    : rate === 4500 ? wide && [30, 60].includes(seconds)
    : (rates.has(rate) || (wide && wideRates.has(rate))) && [15, 30, 60].includes(seconds);
  if (!Number.isSafeInteger(first) || first < 800000000 || first > 810000000 ||
      !allowed) throw new Error('invalid_cohort');
}

function bufferedBuyers(first, count, sign) {
  const pages = [];
  const pageIndex = new Uint32Array(count);
  const offsets = new Uint32Array(count);
  const lengths = new Uint32Array(count);
  let page;
  let offset = 0;
  for (let index = 0; index < count; index++) {
    const token = sign(first + index);
    if (typeof token !== 'string' || !token.length || /[^\w.-]/.test(token)) throw new Error('invalid_buyer_token');
    if (!page || offset + token.length > page.bytes.length) {
      page = { bytes: Buffer.alloc(Math.max(65536, token.length)), remaining: 0 };
      pages.push(page);
      offset = 0;
    }
    pageIndex[index] = pages.length - 1;
    offsets[index] = offset;
    lengths[index] = token.length;
    offset += page.bytes.write(token, offset, token.length, 'ascii');
    page.remaining++;
  }
  return user => {
    const index = user - first;
    if (!Number.isSafeInteger(user) || !lengths[index]) throw new Error('unexpected_buyer');
    const slot = pageIndex[index];
    const source = pages[slot];
    const token = source.bytes.toString('ascii', offsets[index], offsets[index] + lengths[index]);
    lengths[index] = 0;
    if (--source.remaining === 0) pages[slot] = undefined;
    return token;
  };
}

function prepareBuyers(first, rate, seconds, sign = credential, storage = 'array', fixedWalletRate = null) {
  validate(first, rate, seconds, true, fixedWalletRate);
  if (storage === 'buffer') return bufferedBuyers(first, rate * seconds, sign);
  if (storage !== 'array') throw new Error('invalid_buyer_storage');
  const tokens = Array.from({ length: rate * seconds }, (_, index) => sign(first + index));
  return user => {
    const index = user - first;
    if (!Number.isSafeInteger(index) || index < 0 || index >= tokens.length || !tokens[index]) {
      throw new Error('unexpected_buyer');
    }
    const token = tokens[index];
    tokens[index] = undefined;
    return token;
  };
}

function buyerStorage(env, rate) {
  if (rate === 4500 && (!['striped-wake', 'striped-keepalive', 'striped-buffer'].includes(env.ISSUER_CONTROL)
      || env.CLAIM_CONNECTION_TRACE !== 'true')) throw new Error('invalid_diagnostic_target');
  const storage = env.CLAIM_BUYER_STORAGE;
  if (env.ISSUER_CONTROL !== 'striped-buffer' && storage === undefined) return null;
  const expected = env.CHECKOUT_SECOND_STACK === 'true' ? 'array' : 'buffer';
  if (env.ISSUER_CONTROL !== 'striped-buffer' || storage !== expected ||
      !['false', 'true'].includes(env.CHECKOUT_SECOND_STACK) || env.CLAIM_CONNECTION_TRACE !== 'true') {
    throw new Error('invalid_buyer_storage');
  }
  return storage;
}

const milliseconds = n => Math.round(n * 1000) / 1000;

function clientPoint() {
  let schedule = [];
  if (process.platform === 'linux') {
    try {
      schedule = require('node:fs').readFileSync('/proc/thread-self/schedstat', 'utf8').trim().split(/\s+/).map(Number);
    } catch (error) {
      if (!['ENOENT', 'EACCES', 'EPERM'].includes(error.code)) throw error;
    }
  }
  const { heapUsed, external, rss } = process.memoryUsage();
  return { at: performance.now(), cpu: process.cpuUsage(), schedule, memory: { heap_used: heapUsed, external, rss } };
}

function gcEvidence(entries, begin, end) {
  const { NODE_PERFORMANCE_GC_MAJOR } = require('node:perf_hooks').constants;
  let count = 0;
  let major = 0;
  let total = 0;
  let maximum = 0;
  let at = null;
  let covered = begin;
  for (const entry of entries) {
    const from = Math.max(begin, entry.startTime);
    const to = Math.min(end, entry.startTime + entry.duration);
    if (to <= from) continue;
    count++;
    if (entry.detail.kind === NODE_PERFORMANCE_GC_MAJOR) major++;
    total += Math.max(0, to - Math.max(covered, from));
    covered = Math.max(covered, to);
    if (to - from > maximum) {
      maximum = to - from;
      at = milliseconds(from - begin);
    }
  }
  return { count, major_count: major, total_ms: milliseconds(total), max_ms: milliseconds(maximum), max_at_ms: at };
}

function clientPhase(before, after, entries, start = before.at, end = after.at) {
  const delta = i => Number.isFinite(after.schedule[i]) && after.schedule[i] >= before.schedule[i]
    ? milliseconds((after.schedule[i] - before.schedule[i]) / 1e6) : null;
  return { elapsed_ms: milliseconds(end - start), user_us: after.cpu.user - before.cpu.user,
    system_us: after.cpu.system - before.cpu.system, main_runtime_ms: delta(0), main_runnable_ms: delta(1),
    gc: gcEvidence(entries, start, end) };
}

function worstDelay(start, rate, sends, stopAt, entries) {
  let due = 0;
  let observed = 0;
  for (let index = 0; index < sends.length; index++) {
    const planned = index * 1000 / rate;
    if (sends[index] - planned > observed - due) {
      due = planned;
      observed = sends[index];
    }
  }
  if (stopAt && stopAt.observed_ms - stopAt.due_ms >= observed - due) {
    due = stopAt.due_ms;
    observed = stopAt.observed_ms;
  }
  const gc = gcEvidence(entries, start + due, start + observed);
  return { due_ms: milliseconds(due), observed_ms: milliseconds(observed), gc_count: gc.count,
    gc_major_count: gc.major_count, gc_overlap_ms: gc.total_ms };
}

function clientDiagnostics(storage, preparationGc = null, reuseFlush = false) {
  const { PerformanceObserver, monitorEventLoopDelay } = require('node:perf_hooks');
  const batches = [];
  const observer = new PerformanceObserver(list => batches.push(list));
  const resolution = 10;
  const loop = monitorEventLoopDelay({ resolution });
  let prepared;
  let opening;
  observer.observe({ entryTypes: ['gc'] });
  const before = clientPoint();
  return {
    preparationGc,
    reuseFlush,
    prepared() { prepared = clientPoint(); },
    start() {
      opening = clientPoint();
      loop.enable();
      return opening;
    },
    async finish(start, end, rate, sends, stopAt) {
      loop.disable();
      const closing = clientPoint();
      await yieldLoop();
      await yieldLoop();
      const entries = batches.flatMap(list => list.getEntries()).concat(observer.takeRecords())
        .sort((a, b) => a.startTime - b.startTime);
      const samples = loop.count;
      return { storage, memory_bytes: { before_prepare: before.memory, after_prepare: prepared.memory,
        window_start: opening.memory, window_end: closing.memory },
        preparation: clientPhase(before, prepared, entries),
        window: clientPhase(opening, closing, entries, start, end),
        event_loop: { resolution_ms: resolution, samples, p99_ms: samples ? milliseconds(loop.percentile(99) / 1e6) : null,
          max_ms: samples ? milliseconds(loop.max / 1e6) : null },
        worst_delay: worstDelay(start, rate, sends, stopAt, entries) };
    },
    close() {
      observer.disconnect();
      loop.disable();
    }
  };
}

function receiptId(receipt) {
  if (!id(receipt?.claimId) || receipt.claimId !== receipt.userCouponId ||
      !['PENDING', 'DELIVERED'].includes(receipt.state)) throw new Error('invalid_receipt');
  return receipt.claimId;
}

const boundaryClock = new Int32Array(new SharedArrayBuffer(4));

function parkBeforeDeadline(due, now, park) {
  const remaining = due - now();
  if (remaining > 0.15 && remaining < 3) park(remaining - 0.15);
}

async function yieldAtBoundary(due, precise, poll, spin = false, trace) {
  if (precise) {
    if (poll) await yieldLoop();
    else if (!trace?.reuse) await new Promise(resolve => process.nextTick(resolve));
    if (trace) trace.resume = performance.now();
    if (!spin) parkBeforeDeadline(due, () => performance.now(), delay => {
      if (trace) trace.park = delay;
      Atomics.wait(boundaryClock, 0, 0, delay);
    });
    if (trace) trace.wake = performance.now();
  } else {
    await yieldLoop();
  }
  while (performance.now() < due) {}
}

function timingWindow(start, end, first, point, preparationGc, reuseFlush) {
  let opening;
  let tail;
  let closed;
  let last;
  let reused = 0;
  const micros = ms => Math.round(ms * 1000);
  return {
    checkpoint(tick) {
      if (!opening && tick - start >= 400) {
        opening = point();
        return true;
      }
      if (!tail && tick >= end - 25 && tick < end - 10) {
        tail = point();
        return true;
      }
      return false;
    },
    wait(tick, due) {
      last = { tick, due, kind: 'timer', park: 0, reuse: false };
      return last;
    },
    afterFlush() {
      if (reuseFlush) {
        last.reuse = true;
        reused++;
      }
    },
    close() { closed ??= point(); },
    summary(writes) {
      closed ??= point();
      const span = (a, b) => {
        const { gc, ...phase } = clientPhase(a, b, []);
        phase.main_slices = Number.isSafeInteger(a.schedule[2]) && Number.isSafeInteger(b.schedule[2])
          ? b.schedule[2] - a.schedule[2] : null;
        return phase;
      };
      let edge = null;
      if (last) {
        const { tick, due, kind, park, ready, resume, wake, returned } = last;
        edge = { kind, reused_flush: last.reuse, due_before_end_us: micros(end - due), entered_before_end_us: micros(end - tick),
          flush_us: ready == null ? null : micros(ready - tick),
          yield_us: resume == null ? null : micros(resume - ready),
          park_requested_us: micros(park), park_elapsed_us: wake == null ? null : micros(wake - resume),
          elapsed_us: micros(returned - tick), overshoot_us: micros(returned - due) };
      }
      return { preparation_gc: preparationGc, reuse_flush: reuseFlush, reused_turns: reused,
        serial_v8: process.execArgv.includes('--single-threaded'),
        opening: span(first, opening ?? closed), tail: tail && span(tail, closed),
        last_wait: edge, last_write_before_end_us: writes.end_margin_us };
    }
  };
}

async function yieldAtStartup(target, tick, now, pause, yieldOnce) {
  const deadline = yieldOnce === yieldAtBoundary
    ? performance.now() + Math.max(0, target - tick)
    : Math.max(target, tick);
  await yieldOnce(deadline, true, true, true);
  const next = now();
  if (next <= tick && next < target) {
    await pause(Math.max(1, target - next));
    const resumed = now();
    if (resumed <= tick) throw new Error('pacing_clock_stalled');
    return resumed;
  }
  return next;
}

async function drive(first, rate, seconds, template, send, now = () => performance.now(), pause = wait, yieldOnce = yieldAtBoundary,
                     wide = false, pacing = null, available = null, diagnostics = null, fixedWalletRate = null, tailSpinMs = 5,
                     explore = false, firstPace = 'off', catchupPolicy = 'legacy') {
  validate(first, rate, seconds, wide, fixedWalletRate);
  if (pacing !== null && (!wide || !['loop', 'tick'].includes(pacing))) throw new Error('invalid_pacing');
  const fixedProbe = fixedWalletRate === rate && wide && pacing === 'tick' && available !== null;
  if (explore && !fixedProbe) throw new Error('invalid_exploration');
  if (!['off', 'observe', 'paced'].includes(firstPace) ||
      (firstPace !== 'off' && (!fixedProbe || explore || rate < 4000))) throw new Error('invalid_first_pace');
  if (!['legacy', 'bounded', 'flush'].includes(catchupPolicy) ||
      (catchupPolicy === 'bounded' && (!fixedProbe || explore || !boundedCatchupRates.has(rate))) ||
      (catchupPolicy === 'flush' && (!fixedProbe || explore || ![2000, 3000].includes(rate) || seconds !== 30))) {
    throw new Error('invalid_catchup');
  }
  let paceStartup = firstPace === 'paced';
  const startupWindowMs = 100;
  const startupTransitionMs = 2;
  const startupSpacing = (1000 / rate) * 0.9;
  const responseBatch = 16;
  const boundedCatchup = catchupPolicy === 'bounded';
  const catchupMaxBatch = boundedCatchup ? Math.ceil(rate / 32) : responseBatch;
  const catchupMaxRunMs = boundedCatchup ? 4 : 0;
  let shifted = 0;
  let resume;
  let consecutive = 0;
  let turnStart = null;
  const limit = wide ? 1536 : 256;
  const ids = Array.isArray(template) ? template : [template];
  if (![1, 10].includes(ids.length) || !ids.every(id) || new Set(ids).size !== ids.length ||
      (ids.length > 1 && (!wide || pacing !== 'tick' || rate * seconds % (2 * ids.length) !== 0))) {
    throw new Error('invalid_template');
  }
  const paths = ids.map(value => '/api/coupon/claim/' + value + '/requests?receiptVersion=2');
  const pending = new Set();
  const sends = new Float64Array(rate * seconds);
  const completions = new Float64Array(rate * seconds);
  const receipts = new Array(rate * seconds);
  let launched = 0;
  const failures = {};
  const transport = {};
  let peak = 0;
  let stop = '';
  let firstError = null;
  let delay = 0;
  const firstPoint = diagnostics?.start();
  const initialCpu = process.cpuUsage();
  const epoch = Date.now();
  const start = now();
  const end = start + seconds * 1000;
  const timing = fixedProbe && diagnostics?.preparationGc
    ? timingWindow(start, end, firstPoint, clientPoint, diagnostics.preparationGc, diagnostics.reuseFlush) : null;
  const slowWrites = timing ? new Map() : null;
  const startupPacingEnd = start + startupWindowMs + startupTransitionMs;
  let stopAt = null;
  const writes = { pacing, observed: 0, early: 0, past_end: 0, end_margin_us: null, max_delay_us: 0 };
  const startup = firstPace === 'off' ? null : {
    mode: firstPace, slots: Math.ceil(rate * startupWindowMs / 1000), launched: 0, observed: 0, fresh: 0,
    max_launch_lag_us: 0, max_write_lag_us: 0, turns: 0,
  };
  if (startup) writes.startup = startup;
  const catchup = (rate === 4000 || boundedCatchup) && fixedProbe && !explore
    ? { policy: catchupPolicy, max_batch: catchupMaxBatch, max_run_ms: catchupMaxRunMs, max_turn_ms: 0, yields: 0 }
    : null;
  if (catchup) writes.catchup = catchup;
  if (explore) writes.exploration = { late_resets: 0, capacity_waits: 0, capacity_wait_ms: 0, offset_ms: 0 };
  const connection = () => ({ count: 0, total_write_us: 0, max_write_us: 0, over_100ms: 0 });
  if (pacing) {
    writes.connections = { fresh: connection(), reused: connection() };
    writes.tail = [];
    if (available) writes.boundary = { rounds: 0, polls: 0, shortage: 0, flushTurns: 0, flushed: 0 };
    if (fixedProbe) Object.assign(writes.boundary, { responseTurns: 0, tailSpins: 0 });
  }
  function observedWrite(index, due, sent, reused, startupSlot) {
    const time = now();
    const write = writes.connections[reused ? 'reused' : 'fresh'];
    const elapsed = time - start - sent;
    write.count++;
    write.total_write_us += Math.round(elapsed * 1000);
    write.max_write_us = Math.max(write.max_write_us, Math.ceil(elapsed * 1000));
    if (elapsed > 100) {
      write.over_100ms++;
      if (slowWrites && !slowWrites.has(index)) slowWrites.set(index, [index, elapsed, Boolean(reused)]);
    }
    if (end - due <= 10) {
      writes.tail.push([Math.round((end - due) * 1000), Math.floor((end - start - sent) * 1000),
        Math.floor((end - time) * 1000), reused ? 1 : 0]);
    }
    writes.observed++;
    const micros = Math.round(elapsed * 1000);
    if (time < due) writes.early++;
    if (time >= end) writes.past_end++;
    writes.end_margin_us = Math.floor((end - time) * 1000);
    if (timing && writes.observed === sends.length) timing.close();
    const writeLag = Math.ceil((time - due) * 1000);
    writes.max_delay_us = Math.max(writes.max_delay_us, writeLag);
    if (startupSlot) {
      startup.observed++;
      if (!reused) startup.fresh++;
      startup.max_write_lag_us = Math.max(startup.max_write_lag_us, writeLag);
    }
    return micros;
  }
  for (let index = 0; index < rate * seconds && !stop; index++) {
    const planned = start + index * 1000 / rate;
    const due = Math.min(end, planned + shifted);
    const startupSlot = startup !== null && index < startup.slots;
    let tick = now();
    if (timing?.checkpoint(tick)) tick = now();
    if (paceStartup) {
      const target = index === 0 ? due : Math.max(due, start + sends[index - 1] + startupSpacing);
      paceStartup = tick < startupPacingEnd && target < startupPacingEnd && index < startup.slots + responseBatch &&
        (startupSlot || tick > due || target > due);
      if (!paceStartup && tick > due) consecutive = responseBatch;
      if (paceStartup && index > 0 && (tick < due || (tick - due <= 100 && pending.size < limit))) {
        do {
          consecutive = 0;
          turnStart = null;
          if (startupSlot) startup.turns++;
          tick = await yieldAtStartup(target, tick, now, pause, yieldOnce);
        } while (tick < target && !stop);
      }
    }
    if (!paceStartup && fixedProbe && consecutive >= responseBatch && tick >= due && end - tick > 10 &&
        tick - due <= 100 && pending.size < limit) {
      const turnElapsed = turnStart === null ? 0 : Math.max(0, tick - turnStart);
      if (!boundedCatchup || pending.size >= limit / 4 || consecutive >= catchupMaxBatch || turnElapsed >= catchupMaxRunMs) {
        if (catchup && turnStart !== null) {
          catchup.max_turn_ms = Math.max(catchup.max_turn_ms, milliseconds(turnElapsed));
        }
        await yieldLoop();
        writes.boundary.responseTurns++;
        if (catchup) catchup.yields = writes.boundary.responseTurns;
        if (startupSlot) startup.turns++;
        consecutive = 0;
        turnStart = null;
        tick = now();
      }
    }
    while (tick < due && !stop) {
      if (catchup && turnStart !== null) {
        catchup.max_turn_ms = Math.max(catchup.max_turn_ms, milliseconds(Math.max(0, tick - turnStart)));
      }
      consecutive = 0;
      turnStart = null;
      const remaining = due - tick;
      const trace = timing && end - tick <= 25 ? timing.wait(tick, due) : null;
      if (end - tick <= 10 && remaining < 3) {
        let poll = false;
        if (pacing === 'tick' && available) {
          const left = rate * seconds - index;
          let shortage = available(left) < left;
          if (!shortage && writes.observed < launched) {
            writes.boundary.flushTurns++;
            await new Promise(resolve => process.nextTick(resolve));
            if (stop) {
              if (trace) trace.returned = now();
              break;
            }
            if (writes.observed === launched) writes.boundary.flushed++;
            shortage = available(left) < left;
            if (trace && !shortage && writes.observed === launched) timing.afterFlush();
          }
          poll = shortage || writes.observed < launched;
          writes.boundary.rounds++;
          if (shortage) writes.boundary.shortage++;
          if (poll) writes.boundary.polls++;
        }
        const spin = fixedProbe && !poll && end - tick <= tailSpinMs;
        if (spin) writes.boundary.tailSpins++;
        if (trace) {
          trace.kind = poll ? 'poll' : spin ? 'spin' : 'park';
          trace.ready = now();
        }
        await yieldOnce(due, pacing === 'tick', poll, spin, trace);
      } else {
        await pause(Math.max(1, Math.floor(remaining)));
      }
      const next = now();
      if (trace) trace.returned = next;
      if (firstPace === 'paced' && !stop && next <= tick) throw new Error('pacing_clock_stalled');
      tick = next;
    }
    if (stop) break;
    const blocked = explore && pending.size >= limit && now() < end;
    if (blocked) {
      const waiting = now();
      writes.exploration.capacity_waits++;
      await new Promise(resolve => { resume = resolve; });
      writes.exploration.capacity_wait_ms += now() - waiting;
      if (stop) break;
    }
    const sent = now() - start;
    const lag = sent - index * 1000 / rate;
    delay = Math.max(delay, lag);
    if ((!explore && delay > 100) || pending.size >= limit || sent >= seconds * 1000) {
      stop = !explore && pending.size >= limit ? 'inflight' : 'scheduler';
      stopAt = { reason: stop === 'inflight' ? stop : !explore && delay > 100 ? 'late' : 'window_end',
        due_ms: planned - start, observed_ms: sent, remaining: rate * seconds - index };
      break;
    }
    if (explore && (blocked || lag - shifted > 100)) {
      if (lag - shifted > 100) writes.exploration.late_resets++;
      shifted = Math.max(shifted, lag);
      writes.exploration.offset_ms = shifted;
    }
    const user = first + index;
    sends[index] = sent;
    launched++;
    if (startupSlot) {
      startup.launched++;
      startup.max_launch_lag_us = Math.max(startup.max_launch_lag_us, Math.ceil(lag * 1000));
    }
    if (consecutive === 0) turnStart = start + sent;
    consecutive++;
    const observeWrite = pacing ? reused => observedWrite(index, planned, sent, reused, startupSlot) : undefined;
    const path = paths[Math.floor(index / 2) % paths.length];
    const job = send(user, path, 'issue-' + user, observeWrite).then(receiptId).catch(error => {
      const reason = /^(http_\d{3}_(\d+|invalid)|invalid_receipt|timeout|network|read_error|not_forwarded)$/.test(error.message)
        ? error.message : 'other';
      failures[reason] = (failures[reason] || 0) + 1;
      if (['timeout', 'network', 'read_error'].includes(reason)) {
        const phase = ['response_started', 'flushed', 'no_socket', 'connecting', 'writing'].includes(error.phase)
          ? error.phase : 'unknown';
        const label = [reason, phase, error.reused ? 'reused' : 'not_reused'].join('.');
        transport[label] = (transport[label] || 0) + 1;
      }
      if (firstError === null) {
        const observed = now() - start;
        const recent = sends.subarray(Math.max(0, launched - 512), launched);
        firstError = { reason, observed_ms: Math.round(observed), client_pending: pending.size,
          sent_10ms: recent.filter(s => s > observed - 10).length,
          sent_100ms: recent.filter(s => s > observed - 100).length };
      }
      stop = 'request_failed';
      return null;
    }).then(claim => {
      completions[index] = now() - start;
      receipts[index] = claim;
    }).finally(() => {
      pending.delete(job);
      if (resume) {
        resume();
        resume = undefined;
      }
    });
    pending.add(job);
    peak = Math.max(peak, pending.size);
  }
  if (catchup && turnStart !== null) {
    catchup.max_turn_ms = Math.max(catchup.max_turn_ms, milliseconds(Math.max(0, now() - turnStart)));
  }
  if (stop && timing) timing.close();
  if ((boundedCatchup || catchupPolicy === 'flush') && !stop && writes.observed < launched) {
    const missing = launched - writes.observed;
    const remaining = Math.floor((end - now()) * 1000);
    await new Promise(resolve => process.nextTick(resolve));
    const flush = { missing, outstanding: launched - writes.observed, before_us: remaining,
      after_us: Math.floor((end - now()) * 1000) };
    if (boundedCatchup) catchup.final_flush = flush;
    else writes.boundary.final_flush = flush;
  }
  await Promise.all(pending);
  const cpu = process.cpuUsage(initialCpu);
  const finished = now();
  const elapsedWall = Date.now() - epoch;
  const busy = (cpu.user + cpu.system) / Math.max(1, (finished - start) * 1000);
  if (timing) writes.timing = timing.summary(writes);
  if (diagnostics) {
    writes.client_diagnostics = await diagnostics.finish(start, finished, rate, sends.subarray(0, launched), stopAt);
  }
  const samples = Array.from({ length: launched }, (_, i) => [first + i, sends[i], completions[i], receipts[i]]);
  if (pacing && !stop && (writes.observed !== launched || writes.early)) throw new Error('incomplete_write_timing');
  if (pacing && !stop && writes.past_end) {
    stop = 'scheduler';
    stopAt = { reason: 'late_write', remaining: 0, past_end: writes.past_end };
  }
  const calibration = process.env.WALLET_COMMIT_CLOCK === 'true'
    ? { wall_span_ms: elapsedWall, monotonic_span_ms: finished - start } : {};
  return { epoch, ...calibration, ...(slowWrites ? { slow_writes: Array.from(slowWrites.values()) } : {}),
    samples, writes: pacing ? writes : undefined, client_limit: limit, client_cpu_cores: busy, peak, failures,
    transport, stop_at: stopAt, first_error: firstError, stop, delay_ms: Math.round(delay * 1000) / 1000 };
}

function assignedPool(index) {
  return ((index >> 1) ^ (index >> 2)) & 1;
}

async function connectionTrial() {
  if (port !== 23181 || process.env.CLAIM_BURST !== 'true' || process.env.CLAIM_DIRECT !== 'true'
      || process.env.RUNNER_ENVIRONMENT !== 'github-hosted' || process.env.GITHUB_ACTIONS !== 'true') {
    throw new Error('unexpected_burst_host');
  }
  const http = require('node:http');
  const net = require('node:net');
  const { once } = require('node:events');
  const known = new WeakSet();
  const idle = [];
  const pools = [0, 1].map(() => new http.Agent({ keepAlive: true, maxSockets: 1536, maxFreeSockets: 768 }));
  const dispose = () => {
    for (const socket of idle) socket.destroy();
    for (const pool of pools) pool.destroy();
  };
  const connect = pools[1].createConnection.bind(pools[1]);
  pools[1].createConnection = (...args) => idle.shift() ?? connect(...args);
  const start = performance.now();
  try {
    for (let i = 0; i < 24; i++) {
      await Promise.all(Array.from({ length: 32 }, async () => {
        const socket = net.createConnection({ host: '127.0.0.1', port });
        idle.push(socket);
        known.add(socket);
        socket.on('error', () => socket.destroy());
        await once(socket, 'connect', { signal: AbortSignal.timeout(3000) });
      }));
    }
    if (idle.some(s => !s.writable || s.destroyed)) throw new Error('lost_preconnection');
    const timings = [];
    const result = { connected: idle.length, prepare_ms: performance.now() - start, timings };
    return { dispose, result, trial(index) {
      const assigned = assignedPool(index);
      return { agent: pools[assigned], index: index < 1536 ? index : null, record(socket, reused, micros) {
        if (index < 1536) timings[index] = [assigned, reused ? 2 : Number(known.has(socket)), micros];
      } };
    } };
  } catch (error) {
    dispose();
    throw error;
  }
}

function reserveForStage(first, rate, seconds, env) {
  if (env.CLAIM_PRELOAD_PAIR === 'true' && env.CLAIM_PRELOAD_LADDER === 'true') throw new Error('conflicting_pools');
  if (env.CLAIM_PRELOAD_PAIR === 'true') return preloadCount(first, rate, seconds);
  if (env.CLAIM_PRELOAD_LADDER !== 'true') return null;
  const index = (first - 800000000) / cohortStride;
  if (!Number.isInteger(index) || index < 0 || index >= 16 || ![30, 60].includes(seconds)
    || ![10, 100, 400, 1000, 1600, 2000, 2500, 3000, 4000].includes(rate)) throw new Error('invalid_pool_ladder');
  return rate >= 1000 ? 256 : null;
}

function preloadCount(first, rate, seconds) {
  const index = (first - 800000000) / cohortStride;
  if (!Number.isInteger(index) || index < 0 || index > 5) throw new Error('unexpected_pool_cohort');
  if (index === 0 && rate === 10 && seconds === 60) return null;
  if (index === 1 && rate === 400 && seconds === 30) return null;
  if (index < 2 || rate !== 1600 || seconds !== 30) throw new Error('unexpected_pool_profile');
  return [0, 256, 256, 0][index - 2];
}

function preconnectAllowed(env) {
  return env.WALLET_PRECONNECT === '1536' && env.WALLET_INTAKE_ONLY === 'true'
    && env.WALLET_FIXED_TARGET === '4000' && env.WALLET_COMMIT_CLOCK === 'true'
    && env.WALLET_KAFKA_PAIR === 'true' && env.WALLET_REDIS_PAIR === 'true'
    && env.WALLET_REDIS_SCALE === 'true' && env.WALLET_ARM === 'redis'
    && env.WALLET_SCHEDULE === undefined && env.WALLET_CEILING === undefined
    && env.WALLET_AUTH === undefined && env.WALLET_STEADY === undefined && env.WALLET_BURST_RATE === undefined
    && env.WALLET_CATCHUP === undefined && env.WALLET_LADDER === undefined
    && env.GITHUB_EVENT_NAME === 'workflow_dispatch' && env.RUNNER_OS === 'Linux'
    && env.CLAIM_CAPACITY_RUN === 'true' && env.CHECKOUT_SCALE === 'true'
    && (!env.CHECKOUT_ROUTE || env.CHECKOUT_ROUTE === 'gateway');
}

async function preloadedPool(count, env = process.env, listener = port) {
  const hosted = env.CLAIM_DIRECT === 'true' && env.GITHUB_ACTIONS === 'true'
    && env.RUNNER_ENVIRONMENT === 'github-hosted';
  const firstStack = listener === 23181 && env.CHECKOUT_SECOND_STACK === 'false' && env.WALLET_PRECONNECT === undefined;
  const fixed = firstStack && count === 1536 && env.WALLET_STEADY === 'true' && env.WALLET_ARM === 'direct'
    && env.WALLET_AUTH === 'plain' && env.RUNNER_OS === 'Linux'
    && ['2000', '3000', '4000', '5000', '6000', '8000', '10000'].includes(env.WALLET_BURST_RATE);
  const intakePreconnect = count === 1536 && preconnectAllowed(env)
    && sessionEndpoint(env.CHECKOUT_SECOND_STACK, env.CHECKOUT_GATEWAY_PORT, listener);
  const staged = fixed || intakePreconnect;
  if (!hosted || (!staged && (!firstStack || ![0, 256].includes(count)))) throw new Error('unexpected_pool_host');
  const http = require('node:http');
  const net = require('node:net');
  const { once } = require('node:events');
  const pool = new http.Agent({ keepAlive: true, maxSockets: 1536, maxFreeSockets: 1024 });
  const connect = pool.createConnection.bind(pool);
  const reserve = [];
  const known = new WeakSet();
  const statistics = { requested: count, used: 0, unused: 0, expired: 0, cold: 0, reused: 0 };
  const dispose = () => {
    for (const socket of reserve) socket.destroy();
    pool.destroy();
  };
  pool.createConnection = (...args) => {
    while (reserve.length) {
      const socket = reserve.pop();
      if (socket.writable && !socket.destroyed) return socket;
      statistics.expired++;
      socket.destroy();
    }
    return connect(...args);
  };
  const before = performance.now();
  try {
    for (let i = 0; i < count; i += 16) {
      if (staged && i > 0) await wait(2);
      await Promise.all(Array.from({ length: 16 }, async () => {
        const socket = net.createConnection({ host: '127.0.0.1', port: listener });
        reserve.push(socket);
        known.add(socket);
        socket.on('error', () => socket.destroy());
        await once(socket, 'connect', { signal: AbortSignal.timeout(3000) });
      }));
    }
    statistics.setup_ms = performance.now() - before;
    const ready = socket => !socket.destroyed && socket.writable;
    const idle = () => Object.values(pool.freeSockets).reduce((n, sockets) => n + sockets.filter(ready).length, 0);
    const free = needed => {
      let count = idle();
      if (intakePreconnect) {
        for (let i = reserve.length - 1; i >= 0 && count < needed; i--) {
          if (ready(reserve[i])) count++;
        }
      }
      return count;
    };
    return {
      dispose, free,
      snapshot() {
        const unused = intakePreconnect ? reserve.filter(ready).length : reserve.length;
        return { ...statistics, unused, expired: statistics.expired + reserve.length - unused, free: idle() };
      },
      trial: () => ({ agent: pool, index: null, record(socket, reused) {
        if (reused) statistics.reused++;
        else if (known.has(socket)) statistics.used++;
        else statistics.cold++;
      } }),
    };
  } catch (error) {
    dispose();
    throw error;
  }
}

function connectionTrace(planned) {
  const counts = new WeakMap();
  const stats = { sockets: 0, max_writes_per_socket: 0, missing_socket: 0, replies: 0, close_headers: 0 };
  const times = [new Uint32Array(planned), new Uint32Array(planned)];
  const sizes = [0, 0];
  const p99 = index => {
    const n = sizes[index];
    return n ? times[index].subarray(0, n).sort()[Math.ceil(n * 0.99) - 1] : null;
  };
  return {
    record(socket, reused, micros) {
      const index = Number(reused);
      times[index][sizes[index]++] = micros;
      if (!socket) {
        stats.missing_socket++;
        return;
      }
      const uses = (counts.get(socket) ?? 0) + 1;
      counts.set(socket, uses);
      if (uses === 1) stats.sockets++;
      stats.max_writes_per_socket = Math.max(stats.max_writes_per_socket, uses);
    },
    response(headers) {
      stats.replies++;
      if (/(?:^|,)\s*close\s*(?:,|$)/i.test(headers.connection ?? '')) stats.close_headers++;
    },
    snapshot: () => ({ ...stats, fresh_p99_us: p99(0), reused_p99_us: p99(1) }),
  };
}

async function measure(first, rate, seconds) {
  const wide = process.env.CLAIM_CAPACITY_RUN === 'true';
  if (wide && process.env.CHECKOUT_SCALE !== 'true') throw new Error('socket_budget');
  validate(first, rate, seconds, wide);
  if (process.env.GITHUB_ACTIONS !== 'true' || !['true', 'false'].includes(process.env.CHECKOUT_SECOND_STACK) ||
      process.env.CHECKOUT_GATEWAY_PORT !== (process.env.CHECKOUT_SECOND_STACK === 'true' ? '24180' : '23180') || !process.env.JWT_SECRET) throw new Error('invalid_environment');
  const pacing = process.env.CLAIM_PACING ?? null;
  if (pacing !== null && (process.env.CLAIM_DIRECT !== 'true' || !wide || !['loop', 'tick'].includes(pacing))) {
    throw new Error('invalid_pacing');
  }
  const expectedPort = Number(process.env.CHECKOUT_GATEWAY_PORT) + (process.env.CLAIM_DIRECT === 'true' ? 1 : 0);
  if (port !== expectedPort) throw new Error('unexpected_listener');
  const count = Number(process.env.CLAIM_TEMPLATE_COUNT ?? 1);
  if (![1, 10].includes(count) || (count > 1 && (process.argv[2] !== '--session' || pacing !== 'tick'
      || (process.env.CHECKOUT_SECOND_STACK !== 'true' && process.env.CLAIM_COMBINE_WALLETS !== 'true')
      || rate * seconds % (2 * count) !== 0))) {
    throw new Error('invalid_template_count');
  }
  if (rate === 10000 && (process.argv[2] !== '--session' || pacing !== 'tick' || count !== 1
      || process.env.CLAIM_BURST !== 'true' || process.env.CHECKOUT_SECOND_STACK !== 'false')) {
    throw new Error('invalid_burst');
  }
  const trace = process.env.CLAIM_CONNECTION_TRACE === 'true' ? connectionTrace(rate * seconds) : null;
  const storage = buyerStorage(process.env, rate);
  const reserve = reserveForStage(first, rate, seconds, process.env);
  if (trace && (process.argv[2] !== '--session' || pacing !== 'tick' || rate === 10000 || count !== 1 || reserve !== null)) {
    throw new Error('invalid_connection_trace');
  }
  const templates = [];
  const setupStart = performance.now();
  for (let i = 0; i < count; i++) {
    templates.push((await setup(first - i, rate * seconds / count, seconds, true)).template);
  }
  const setupMs = performance.now() - setupStart;
  const template = templates[0];
  let quotaHeaders = 0;
  const observe = headers => {
    if (Object.hasOwn(headers, 'x-ratelimit-remaining')) quotaHeaders++;
    trace?.response(headers);
  };
  const diagnostics = storage ? clientDiagnostics(storage) : null;
  let trial;
  let result;
  try {
    const preparing = performance.now();
    const identity = pacing ? prepareBuyers(first, rate, seconds, credential, storage ?? 'array') : credential;
    const prepared = performance.now() - preparing;
    diagnostics?.prepared();
    trial = rate === 10000 ? await connectionTrial() : reserve === null ? null : await preloadedPool(reserve);
    const send = (user, path, key, written) => {
      const arm = trial?.trial(user - first);
      const recording = arm ?? trace;
      const record = recording ? (reused, socket) => recording.record(socket, reused, written(reused)) : written;
      return request(identity(user), path, 'POST', key, null, observe, record, arm);
    };
    result = await drive(first, rate, seconds, templates, send, undefined, undefined, undefined,
      wide, pacing, trial?.free ?? (process.argv[2] === '--session' ? idleSockets : null), diagnostics);
    if (trace) result.writes.turnover = trace.snapshot();
    if (trial?.snapshot) result.writes.pool = trial.snapshot();
    if (trial?.result) result.trial = trial.result;
    if (pacing) {
      result.writes.prepared_buyers = rate * seconds;
      result.writes.preparation_ms = milliseconds(prepared);
    }
  } finally {
    diagnostics?.close();
    trial?.dispose();
  }
  return { template, templates, setup_ms: Math.round(setupMs * 1000) / 1000, port, quota_headers: quotaHeaders, ...result };
}

async function cohorts(lines, run, publish, fixedWalletRate = null) {
  let index = 0;
  for await (const line of lines) {
    if (index >= 16 || !/^\d{9} (?:\d{2,4}|10000) \d{2}$/.test(line)) throw new Error('invalid_cohort');
    const [first, rate, seconds] = line.split(' ').map(Number);
    validate(first, rate, seconds, true, fixedWalletRate);
    if (first !== 800000000 + index * cohortStride || rate * seconds >= cohortStride) throw new Error('unexpected_cohort_order');
    if (rate === 10000 && index !== (fixedWalletRate === 10000 ? 2 : 6)) throw new Error('unexpected_burst_order');
    const idle = idleSockets();
    const result = await run(first, rate, seconds);
    result.writes.cohort = index++;
    result.writes.idle_before = result.writes.pool ? 0 : idle;
    result.writes.idle_after = result.writes.pool?.free ?? idleSockets();
    await publish(result);
  }
}

function sessionEndpoint(second, gateway, coupon) {
  return second === 'false' && gateway === '23180' && coupon === 23181 ||
    second === 'true' && gateway === '24180' && coupon === 24181;
}

async function checkRevocations(first, template, sign, send) {
  if (!id(template)) throw new Error('invalid_template');
  const buyers = Array.from({ length: 16 }, (_, i) => ({
    user: first + i, token: sign(first + i), revoked: i % 4 === 1 || i % 4 === 2
  }));
  const logout = b => send(b.token, '/api/auth/logout', 'POST');
  const post = b => send(b.token, '/api/coupon/claim/' + template + '/requests?receiptVersion=2',
    'POST', 'issue-' + b.user);
  const denied = async b => {
    try {
      await post(b);
    } catch (error) {
      if (error.message === 'http_401_401') return;
      throw new Error('unexpected_revocation_response');
    }
    throw new Error('revoked_claim_accepted');
  };
  await Promise.all(buyers.filter(b => b.revoked).map(logout));
  const claims = await Promise.all(buyers.map(b => b.revoked ? denied(b).then(() => null) : post(b).then(receiptId)));
  const allowed = buyers.filter(b => !b.revoked);
  await Promise.all(allowed.map(logout));
  await Promise.all(allowed.map(denied));
  return { template, claims };
}

async function main() {
  if (!['--session', '--check-revocations'].includes(process.argv[2])) {
    const args = process.argv.slice(2, 5).map(Number);
    process.stdout.write(JSON.stringify(await measure(...args)));
    return;
  }
  if (process.argv.length !== 3 || process.env.CLAIM_DIRECT !== 'true' ||
      process.env.RUNNER_ENVIRONMENT !== 'github-hosted' || process.env.GITHUB_ACTIONS !== 'true' ||
      process.env.CLAIM_CAPACITY_RUN !== 'true' || process.env.CHECKOUT_SCALE !== 'true' ||
      process.env.CLAIM_PACING !== 'tick' ||
      !sessionEndpoint(process.env.CHECKOUT_SECOND_STACK, process.env.CHECKOUT_GATEWAY_PORT, port)) {
    throw new Error('invalid_session');
  }
  if (process.argv[2] === '--check-revocations') {
    const first = 809000000;
    const { template } = await setup(first, 16, 30, true);
    process.stdout.write(JSON.stringify(await checkRevocations(first, template, credential, request)));
    return;
  }
  const input = require('node:readline').createInterface({ input: process.stdin, crlfDelay: Infinity });
  try {
    await cohorts(input, measure, async result => {
      if (!process.stdout.write(JSON.stringify(result) + '\n')) {
        await require('node:events').once(process.stdout, 'drain');
      }
    });
  } finally {
    input.close();
  }
}

if (require.main === module) main().catch(error => {
  console.error(/^[a-z0-9_]{1,64}$/.test(error.message) ? error.message : 'driver_failed');
  process.exitCode = 1;
}).finally(close);

module.exports = { reserveForStage, preloadCount, preloadedPool, preconnectAllowed, assignedPool, connectionTrial, connectionTrace, validate, drive, receiptId, prepareBuyers, buyerStorage, clientDiagnostics, clientPhase, worstDelay, parkBeforeDeadline, cohorts, sessionEndpoint, checkRevocations, cohortStride };
