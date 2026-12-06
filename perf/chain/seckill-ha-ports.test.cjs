const assert = require('node:assert/strict');
const { createServer } = require('node:net');
const { test } = require('node:test');
const { reservePorts, windowsPortRanges, portConflict, windowsListenerPids } = require('./seckill-ha-ports.cjs');

test('Windows dynamic and reserved TCP ranges reserve both interval ends', () => {
  const dynamic = 'Protocol tcp Dynamic Port Range\r\nStart Port      : 49152\r\nNumber of Ports : 16384\r\n';
  const excluded = 'Start Port    End Port\r\n  5357  5357\r\n  50000  50059     *\r\n';
  assert.deepEqual(windowsPortRanges(dynamic, excluded), [[49152, 65535], [5357, 5357], [50000, 50059]]);
});

test('Router retains a contiguous range and only fixture handoff releases each lease', async () => {
  const held = new Set();
  const released = [];
  const bindPort = async port => {
    if (port === 20004) throw Object.assign(new Error('external listener'), { code: 'EADDRINUSE' });
    assert.ok(!held.has(port));
    held.add(port);
    return { close(callback) {
      assert.ok(held.delete(port));
      released.push(port);
      callback();
    } };
  };
  const allocation = await reservePorts([[20000, 20000], [20010, 20012]], 3, { seed: 0, bindPort });
  assert.deepEqual(allocation.router, [20005, 20006, 20007, 20008]);
  assert.deepEqual(allocation.ports, [20009, 20013, 20014]);
  assert.deepEqual([...new Set(released)], [20001, 20002, 20003]);
  assert.deepEqual([...held], [20005, 20006, 20007, 20008, 20009, 20013, 20014]);
  await allocation.release(20013);
  assert.equal(held.has(20013), false);
  assert.equal(held.has(20009), true);
  assert.equal(held.has(20005), true);
  await allocation.dispose();
  assert.equal(held.size, 0);
});

test('only an observed bind collision qualifies for a fixture retry', () => {
  for (const message of ['Web server failed to start. Port 64580 was already in use.',
    'listen EADDRINUSE: address already in use', 'driver failed to bind host port 127.0.0.1:33980',
    'listen tcp: bind: An attempt was made to access a socket in a way forbidden by its access permissions', 'port 33333 is already allocated']) {
    assert.equal(portConflict(message), true, message);
  }
  assert.equal(portConflict('Creation HTTP 401'), false);
  assert.equal(portConflict('Router recovery timed out'), false);
  assert.equal(portConflict('Access denied for user'), false);
});

test('a real loopback listener excludes a competing listener until explicit handoff', async () => {
  const lease = await reservePorts([[49152, 65535]], 1);
  const [port] = lease.ports;
  const bind = server => new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', resolve);
  });
  const consumer = createServer();
  try {
    await assert.rejects(bind(createServer()), { code: 'EADDRINUSE' });
    await lease.release(port);
    await bind(consumer);
    assert.equal(consumer.address().port, port);
  } finally {
    if (consumer.listening) await new Promise(resolve => consumer.close(resolve));
    await lease.dispose();
  }
});

test('only listening PIDs on the requested Windows loopback port establish ownership', () => {
  const output = 'TCP 127.0.0.1:23456 0.0.0.0:0 LISTENING 912\r\n' +
    'TCP 127.0.0.1:23456 127.0.0.1:51000 ESTABLISHED 482\r\n' +
    'TCP [::ffff:127.0.0.1]:23456 [::]:0 LISTENING 555\r\n' +
    'TCP 127.0.0.1:23457 0.0.0.0:0 LISTENING 223\r\n';
  assert.deepEqual(windowsListenerPids(output, 23456), [912, 555]);
});
