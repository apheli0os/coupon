const assert = require('node:assert/strict');
const { createHmac, randomBytes } = require('node:crypto');
const { test } = require('node:test');
const { fixtureToken } = require('./seckill-ha-fixture.cjs');

test('both fixture identities carry a signed JWT ID for the real gateway blacklist check', () => {
  const key = randomBytes(48).toString('hex');
  const runId = 'mall-mysql-ha-test-run';
  const now = 1780000000;
  const ids = [];
  for (const [user, role] of [[500001, 'ADMIN'], [501101, 'USER']]) {
    const [header, payload, signature] = fixtureToken(key, runId, user, role, now).split('.');
    assert.equal(JSON.parse(Buffer.from(header, 'base64url')).alg, 'HS512');
    assert.equal(signature, createHmac('sha512', key).update(`${header}.${payload}`).digest('base64url'));
    const claims = JSON.parse(Buffer.from(payload, 'base64url'));
    assert.equal(claims.sub, String(user));
    assert.equal(claims.userId, user);
    assert.equal(claims.role, role);
    assert.equal(claims.iat, now);
    assert.equal(claims.exp, now + 3600);
    assert.equal(claims.jti, `${runId}-${user}-${role}`);
    ids.push(claims.jti);
  }
  assert.equal(new Set(ids).size, 2);
});
