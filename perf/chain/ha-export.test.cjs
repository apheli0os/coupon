const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const test = require('node:test');
const { snapshotFingerprint } = require('./ha-load.cjs');

test('compares every export byte across replicas even when the order crosses a chunk boundary', async () => {
  const content = Buffer.from('order,amount\n987654321,3\n');
  const read = data => offset => ({ http: 200, bytes: data.subarray(offset, offset + 5) });
  const original = await snapshotFingerprint(String(content.length), '987654321', read(content));
  const changed = Buffer.from(content);
  changed[changed.length - 2] = 52;
  const other = await snapshotFingerprint(content.length, '987654321', read(changed));
  assert.equal(original.bytes, content.length);
  assert.equal(original.chunks, Math.ceil(content.length / 5));
  assert.equal(original.sha256, createHash('sha256').update(content).digest('hex'));
  assert.equal(original.firstChunk, other.firstChunk);
  assert.notEqual(original.sha256, other.sha256);
});

test('rejects incomplete bytes, unexpected size and successful fallback responses', async () => {
  for (const response of [{ http: 200, bytes: Buffer.alloc(0) }, { http: 200, bytes: Buffer.alloc(6) }, { http: 200, json: {} }]) {
    await assert.rejects(snapshotFingerprint(5, '123', () => response), /Invalid export content/);
  }
  await assert.rejects(snapshotFingerprint('broken', '123', () => {}), /Invalid export length/);
  await assert.rejects(snapshotFingerprint(2, '123', () => ({ http: 200, bytes: Buffer.from('ab') })), /Missing original order/);
});
