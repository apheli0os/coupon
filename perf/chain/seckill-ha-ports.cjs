const assert = require('node:assert/strict');
const { createServer } = require('node:net');
const { randomInt } = require('node:crypto');

function windowsPortRanges(dynamicOutput, exclusionsOutput) {
  const values = [...dynamicOutput.replaceAll('\r', '').matchAll(/^[^:\n]+:[ \t]*(\d+)[ \t]*$/gm)].map(match => Number(match[1]));
  assert.equal(values.length, 2, 'Cannot determine Windows TCP dynamic client ports');
  const [start, count] = values;
  assert.ok(start > 0 && count > 0 && start + count - 1 <= 65535);
  const excluded = [...exclusionsOutput.matchAll(/^[ \t]*(\d+)[ \t]+(\d+)[ \t]*(?:\*)?[ \t\r]*$/gm)]
    .map(match => [Number(match[1]), Number(match[2])]);
  assert.ok(excluded.every(([from, to]) => from > 0 && to >= from && to <= 65535));
  return [[start, start + count - 1], ...excluded];
}

async function unavailablePorts(run) {
  if (process.platform !== 'win32') return [[49152, 65535]];
  const ranges = [];
  for (const family of ['ipv4', 'ipv6']) {
    const dynamic = await run('netsh', ['int', family, 'show', 'dynamicport', 'tcp']);
    const excluded = await run('netsh', ['int', family, 'show', 'excludedportrange', 'protocol=tcp']);
    ranges.push(...windowsPortRanges(dynamic, excluded));
  }
  return ranges;
}

async function bind(port) {
  const server = createServer(socket => socket.destroy());
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', () => {
      server.removeListener('error', reject);
      resolve();
    });
  });
  return server;
}

const close = server => new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve()));

async function reservePorts(ranges, singleCount, { seed = randomInt(0, 28000), bindPort = bind } = {}) {
  const leased = new Map();
  const available = port => !leased.has(port) && !ranges.some(([first, last]) => port >= first && port <= last);
  const dispose = async () => {
    await Promise.all([...leased.keys()].map(release));
  };
  async function release(port) {
    const server = leased.get(port);
    assert.ok(server, 'Not a currently leased drill port: ' + port);
    leased.delete(port);
    await close(server);
  }

  let cursor = 0;
  async function group(size) {
    for (; cursor < 28000; cursor++) {
      const first = 20000 + (seed + cursor) % 28000;
      const widths = Array.from({ length: size }, (_, i) => first + i);
      if (widths.at(-1) >= 48000 || !widths.every(available)) continue;
      const partial = [];
      try {
        for (const port of widths) {
          leased.set(port, await bindPort(port));
          partial.push(port);
        }
        cursor += size;
        return widths;
      } catch (error) {
        await Promise.all(partial.map(release));
        if (!['EADDRINUSE', 'EACCES'].includes(error.code)) throw error;
      }
    }
    throw new Error('No available loopback ports outside the dynamic and reserved TCP ranges');
  }

  try {
    const router = await group(4);
    const ports = [];
    for (let i = 0; i < singleCount; i++) ports.push((await group(1))[0]);
    return { router, ports, release, dispose };
  } catch (error) {
    await dispose();
    throw error;
  }
}

function portConflict(message) {
  return /\bEADDRINUSE\b|\bport\b[^\r\n]*\b(?:already in use|already allocated)\b|bind:[^\r\n]*address already in use|failed to bind host port|only one usage of each socket address|socket in a way forbidden by its access permissions/i.test(message);
}

function windowsListenerPids(output, port) {
  const addresses = new Set([`127.0.0.1:${port}`, `[::ffff:127.0.0.1]:${port}`]);
  return output.split(/\r?\n/).map(line => line.trim().split(/\s+/))
    .filter(row => row[0] === 'TCP' && addresses.has(row[1]) && row[3] === 'LISTENING' && /^[1-9]\d*$/.test(row[4]))
    .map(row => Number(row[4]));
}

module.exports = { reservePorts, unavailablePorts, windowsPortRanges, portConflict, windowsListenerPids };
