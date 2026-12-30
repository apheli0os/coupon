const test = require('node:test');
const assert = require('node:assert/strict');
const { templateDemand } = require('./cloud-issuance-profile.cjs');

test('template assignment keeps a complete set of buyer buckets together', () => {
  assert.deepEqual(templateDemand(150, 1, 1), [150]);
  assert.deepEqual(templateDemand(150, 1, 4), [38, 38, 37, 37]);
  assert.deepEqual(templateDemand(150, 4, 4), [40, 38, 36, 36]);
  assert.deepEqual(templateDemand(48000, 4, 4), [12000, 12000, 12000, 12000]);
});

