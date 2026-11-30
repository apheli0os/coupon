const http = require('node:http');
const { createHmac } = require('node:crypto');
const { performance } = require('node:perf_hooks');
const { freemem } = require('node:os');
const { setTimeout: delay } = require('node:timers/promises');
const { writeFileSync } = require('node:fs');

const [portText, stageText, rateText, secondsText, resultFile] = process.argv.slice(2);
const [port, stage, rate, seconds] = [portText, stageText, rateText, secondsText].map(Number);
const planned = rate * seconds;
if (![port, stage, rate, seconds].every(Number.isSafeInteger) || planned < 1 || planned > 94500) throw new Error('Invalid stage');
const secret = process.env.MALL_BASELINE_JWT;
const reserve = Number(process.env.BENCH_FREE_GIB || 4.5);
if (!secret || !Number.isFinite(reserve) || reserve < 4.5) throw new Error('Missing isolated settings');
const writes = new http.Agent({ keepAlive: true, maxSockets: 768 });
const reads = new http.Agent({ keepAlive: true, maxSockets: 80 });

function token(user) {
  const encode = value => Buffer.from(JSON.stringify(value)).toString('base64url');
  const now = Math.floor(Date.now() / 1000);
  const head = encode({ alg: 'HS512' });
  const claims = encode({ sub: String(user), userId: user, role: 'USER', iat: now, exp: now + 7200, jti: 'bench-' + user });
  const data = head + '.' + claims;
  return data + '.' + createHmac('sha512', secret).update(data).digest('base64url');
}

function request(method, path, jwt, key) {
  return new Promise((resolve, reject) => {
    const headers = { Authorization: 'Bearer ' + jwt };
    if (key) headers['Idempotency-Key'] = key;
    const req = http.request({ hostname: '127.0.0.1', port, method, path, headers, agent: method === 'POST' ? writes : reads }, res => {
      let body = '';
      res.setEncoding('utf8');
      res.on('data', chunk => { body += chunk; });
      res.on('error', reject);
      res.on('end', () => {
        try { resolve({ http: res.statusCode, json: JSON.parse(body) }); } catch (error) { reject(error); }
      });
    });
    req.on('error', reject);
    req.setTimeout(3000, () => req.destroy(new Error('timeout')));
    req.end();
  });
}

async function visible(id, jwt, sent) {
  while (performance.now() - sent < 6000) {
    try {
      const { json } = await request('GET', '/api/orders/' + id, jwt);
      if (json.code === 0 && String(json.data.orderId) === id) return performance.now() - sent;
    } catch { await delay(100); continue; }
    await delay(80);
  }
  return null;
}

function p99(values) {
  if (!values.length) return null;
  values.sort((a, b) => a - b);
  return +values[Math.ceil(values.length * 0.99) - 1].toFixed(2);
}

async function main() {
  const startUser = 89000000 + stage * 100000;
  const tokens = Array.from({ length: planned }, (_, i) => token(startUser + i));
  const outcomes = {};
  const latencies = [];
  const probes = [];
  const witnesses = {};
  const increment = key => { outcomes[key] = (outcomes[key] || 0) + 1; };
  let active = 0, scheduled = 0, peak = 0, minFree = freemem() / 2 ** 30;
  const start = performance.now();
  const windowStats = delay(seconds * 1000).then(() => request('GET', '/stage/' + stage, token(1)));
  const interval = Math.max(1, Math.floor(rate / 10));
  while (scheduled < planned && minFree >= reserve) {
    const due = Math.min(planned, Math.floor((performance.now() - start) * rate / 1000));
    while (scheduled < due) {
      const index = scheduled++;
      if (active >= 768) { increment('client_skipped'); continue; }
      active++;
      peak = Math.max(peak, active);
      const sent = performance.now();
      const user = startUser + index;
      request('POST', '/api/seckill/' + stage + '/buy', tokens[index]).then(({ http, json }) => {
        if (http !== 200 || json.code !== 0) { increment('http_' + http + '_biz_' + json.code); return; }
        const id = String(json.data);
        increment('accepted');
        latencies.push(performance.now() - sent);
        witnesses[String(user)] = id;
        if (index % interval === 0) {
          probes.push(visible(id, tokens[index], sent).then(ms => ({ window: Math.floor((sent - start) / 5000) * 5, ms })));
        }
      }).catch(error => increment('transport_' + (error.code || error.message))).finally(() => { active--; });
    }
    await delay(5);
    minFree = Math.min(minFree, freemem() / 2 ** 30);
  }
  while (active) await delay(1);
  const elapsed = (performance.now() - start) / 1000;
  const samples = await Promise.all(probes);
  const windows = Array.from({ length: Math.ceil(seconds / 5) }, (_, i) => {
    const values = samples.filter(p => p.window === i * 5).map(p => p.ms);
    return { from_s: i * 5, probes: values.length, missing: values.filter(v => v == null).length,
      p99_ms: p99(values.filter(Number.isFinite)) };
  });
  const stats = await windowStats;
  writeFileSync(resultFile, JSON.stringify({ witnesses, stage, rate, seconds, planned, scheduled, outcomes,
    accepted_rps: +((outcomes.accepted || 0) / elapsed).toFixed(2), memory_stopped: scheduled < planned,
    minimum_free_gib: +minFree.toFixed(2), max_client_inflight: peak, admission_p99_ms: p99(latencies),
    visible_sample: samples.length, visible_missing: samples.filter(s => s.ms == null).length,
    visible_p99_ms: p99(samples.map(s => s.ms).filter(Number.isFinite)), visibility_by_send_window: windows,
    committed_during_window: stats.json.data }));
}

main().catch(error => { console.error(error.message); process.exitCode = 1; }).finally(() => { writes.destroy(); reads.destroy(); });
