import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { createServer } from 'vite'
import { effectScope, ref } from 'vue'

let server, api, request, useCouponOperation, useCouponWallet
const template = '9100000000000000001'
const buyer = '9007199254740993'
const claimPath = '/api/coupon/claim/' + template + '/requests'
const receiptPath = '/api/coupon/claim/' + template + '/receipt'
const increasePath = '/api/coupon/templates/' + template + '/stock-operations'
const pending = { claimId: '9100000000000000011', userCouponId: '9100000000000000022', state: 'PENDING' }
const delivered = { ...pending, state: 'DELIVERED' }
const stock = { operationId: '06e51e7f-5e46-4924-bcd9-e92d22e5a441', total: 177, state: 'PENDING' }
const applied = { ...stock, state: 'APPLIED' }

before(async () => {
  server = await createServer({
    root: fileURLToPath(new URL('..', import.meta.url)), configFile: false, appType: 'custom',
    resolve: { alias: { '@': fileURLToPath(new URL('../src', import.meta.url)) } },
    optimizeDeps: { noDiscovery: true, include: [] },
    server: { middlewareMode: true, hmr: false, watch: null },
  })
  api = await server.ssrLoadModule('/src/api/index.ts')
  request = await server.ssrLoadModule('/src/api/request.ts')
  useCouponOperation = (await server.ssrLoadModule('/src/composables/useCouponOperation.ts')).useCouponOperation
  useCouponWallet = (await server.ssrLoadModule('/src/composables/useCouponWallet.ts')).useCouponWallet
})
after(() => server?.close())

function response(data, code = 0, status = 200) {
  return new Response(JSON.stringify({ code, data }), { status, headers: { 'Content-Type': 'application/json' } })
}

function gate() {
  let release
  const waiting = new Promise(resolve => { release = resolve })
  return { release, waiting }
}

async function settle() {
  for (let i = 0; i < 3; i++) await new Promise(resolve => setImmediate(resolve))
}

function fixture(t, respond) {
  const saved = new Map()
  const calls = []
  const locks = new Map()
  const lifetimes = []
  const storage = {
    getItem: key => saved.get(key) ?? null,
    setItem: (key, value) => saved.set(key, value),
    removeItem: key => saved.delete(key),
  }
  const browser = new EventTarget()
  browser.navigator = { locks: { request(name, { signal }, action) {
    const next = (locks.get(name) ?? Promise.resolve()).then(() => {
      if (signal.aborted) throw new DOMException('Aborted', 'AbortError')
      return action()
    })
    locks.set(name, next.catch(() => {}))
    return next
  } } }
  function storageEvent(key) {
    browser.dispatchEvent(Object.assign(new Event('storage'), { key }))
  }
  function login(userId, token = 'session-' + userId) {
    saved.set('mall_admin_uid', userId)
    saved.set('mall_admin_token', token)
    return { userId, token }
  }
  const owner = ref(login(buyer))
  const globals = { window: browser, localStorage: storage }
  const original = Object.fromEntries(Object.keys(globals).map(key => [key, Object.getOwnPropertyDescriptor(globalThis, key)]))
  for (const [key, value] of Object.entries(globals)) Object.defineProperty(globalThis, key, { value, configurable: true })
  const defaults = request.default.defaults
  const previous = { adapter: defaults.adapter, baseURL: defaults.baseURL, env: defaults.env }
  defaults.adapter = 'fetch'
  defaults.baseURL = 'https://mall.invalid'
  defaults.env = { ...defaults.env, fetch: async req => {
    const url = new URL(req.url)
    const call = {
      method: req.method, path: url.pathname, params: Object.fromEntries(url.searchParams),
      key: req.headers.get('Idempotency-Key'), token: req.headers.get('Authorization'), signal: req.signal,
      body: req.body ? await req.json() : null,
    }
    calls.push(call)
    return respond(call, calls.length)
  } }
  function mounted(create) {
    const lifetime = effectScope()
    lifetimes.push(lifetime)
    return { ...lifetime.run(create), dispose: () => lifetime.stop() }
  }
  function operation(kind = 'claim', id = template, earlyRead, awaitDelivery, quickRecheck) {
    const terminal = []
    const view = mounted(() => useCouponOperation(kind, () => ({ ...owner.value, templateId: id }),
      value => terminal.push(value), earlyRead, awaitDelivery, quickRecheck))
    return { ...view, terminal }
  }
  function wallet() {
    let resets = 0
    const view = mounted(() => useCouponWallet(() => owner.value, () => { resets++ }))
    return { ...view, resets: () => resets }
  }
  t.after(async () => {
    for (const lifetime of lifetimes) lifetime.stop()
    await settle()
    Object.assign(defaults, previous)
    for (const [key, descriptor] of Object.entries(original)) {
      if (descriptor) Object.defineProperty(globalThis, key, descriptor)
      else delete globalThis[key]
    }
  })
  const address = (kind, user = buyer, id = template) => `mall:coupon:v2:${kind}:${user}:${id}`
  const stored = (...args) => JSON.parse(storage.getItem(address(...args)))
  return { calls, operation, wallet, saved, storage, stored, login, owner, address, storageEvent }
}

test('opt-in waits only on the first submission and committed delivery removes the receipt read', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const x = fixture(t, () => response(delivered))
  const view = x.operation('claim', template, true, true)
  await view.submit()
  assert.equal(view.phase.value, 'DELIVERED')
  assert.deepEqual(view.terminal, [delivered])
  assert.deepEqual(x.calls[0].params, { receiptVersion: '2', awaitDelivery: 'true' })
  t.mock.timers.tick(60000)
  await settle()
  assert.equal(x.calls.length, 1)
})

test('a missed local delivery still reads the original claim with the ordinary query', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const x = fixture(t, (_, n) => response(n === 1 ? pending : delivered))
  const view = x.operation('claim', template, true, true)
  await view.submit()
  assert.equal(view.phase.value, 'PENDING')
  t.mock.timers.tick(480)
  await settle()
  assert.equal(view.phase.value, 'DELIVERED')
  assert.deepEqual(x.calls.map(c => c.method), ['POST', 'GET'])
  assert.equal(x.calls[0].key, x.calls[1].key)
  assert.deepEqual(x.calls[1].params, { receiptVersion: '2' })
})

test('lost acknowledgement recovers by the exact key without treating a pending receipt as delivery', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const x = fixture(t, (_call, n) => {
    if (n === 1) throw new TypeError('network lost')
    return response(n === 2 ? pending : delivered)
  })
  const view = x.operation()
  await view.submit()
  const key = x.stored('claim').key
  assert.match(key, /^[0-9a-f]{32}$/)
  assert.equal(view.phase.value, 'UNKNOWN')
  assert.deepEqual(view.terminal, [])
  t.mock.timers.tick(900)
  await settle()
  assert.equal(view.phase.value, 'PENDING')
  assert.deepEqual(view.terminal, [])
  assert.doesNotMatch(view.notice.value, /已到账/)
  t.mock.timers.tick(1800)
  await settle()
  assert.deepEqual(view.terminal, [delivered])
  assert.deepEqual(x.stored('claim').receipt, delivered)
  assert.deepEqual(x.calls.map(({ method, path }) => [method, path]), [
    ['POST', claimPath], ['GET', receiptPath], ['GET', receiptPath],
  ])
  for (const call of x.calls) {
    assert.equal(call.key, key)
    assert.equal(call.token, 'Bearer session-' + buyer)
    assert.deepEqual(call.params, { receiptVersion: '2' })
  }
  assert.ok(!x.saved.get(x.address('claim')).includes('session-'))
  t.mock.timers.tick(60000)
  await settle()
  assert.equal(x.calls.length, 3)
})

test('two entry points and a double click reserve only one key even if the first response is delayed', async t => {
  const first = gate()
  const x = fixture(t, async (_call, n) => {
    if (n === 1) await first.waiting
    return response(delivered)
  })
  const templates = x.operation(), offer = x.operation()
  const actions = [templates.submit(), templates.submit(), offer.submit()]
  await settle()
  const key = x.stored('claim').key
  assert.equal(x.calls.length, 1)
  assert.equal(x.calls[0].key, key)
  first.release()
  await Promise.all(actions)
  x.storageEvent(x.address('claim'))
  assert.equal(offer.phase.value, 'DELIVERED')
  await offer.submit(undefined)
  assert.equal(x.calls.length, 1)
  await offer.submit(offer.intent.value)
  assert.equal(x.calls.length, 2)
  assert.notEqual(x.calls[1].key, key)
})

test('refresh only queries the old key and a stale pending response cannot downgrade a newer terminal receipt', async t => {
  const delayed = gate()
  const x = fixture(t, async (_call, n) => {
    if (n === 2) await delayed.waiting
    return response(n === 3 ? delivered : pending)
  })
  const first = x.operation()
  await first.submit()
  const restored = x.operation()
  await settle()
  assert.equal(x.calls[1].method, 'GET')
  await first.query()
  delayed.release()
  await settle()
  assert.equal(restored.phase.value, 'DELIVERED')
  assert.equal(x.stored('claim').receipt.state, 'DELIVERED')
  assert.deepEqual(x.calls.map(call => call.key), Array(3).fill(x.calls[0].key))
  assert.equal(x.calls.filter(call => call.method === 'POST').length, 1)
})

test('a manual retry queries first and keeps the unresolved key after a second request is refused', async t => {
  const x = fixture(t, (_call, n) => [
    response(null, 503, 503), response(null), response(null, 1005), response(delivered),
  ][n - 1])
  const view = x.operation()
  await view.submit()
  await view.submit(view.intent.value)
  assert.equal(view.phase.value, 'UNKNOWN')
  await view.query()
  assert.deepEqual(view.terminal, [delivered])
  assert.deepEqual(x.calls.map(call => call.method), ['POST', 'GET', 'POST', 'GET'])
  assert.equal(new Set(x.calls.map(call => call.key)).size, 1)
})

test('a failed or malformed lookup never authorizes another POST', async t => {
  const x = fixture(t, (_call, n) => {
    if (n === 1) return response(null)
    if (n === 2) return new Response('<html>proxy</html>')
    return response({ ...pending, claimId: 123 })
  })
  const view = x.operation()
  await view.submit()
  await view.submit(view.intent.value)
  await view.submit(view.intent.value)
  assert.deepEqual(x.calls.map(call => call.method), ['POST', 'GET', 'GET'])
  assert.equal(view.phase.value, 'UNKNOWN')
  assert.equal(new Set(x.calls.map(call => call.key)).size, 1)
})

test('an old service returning 404 cannot trigger either legacy write route', async t => {
  let upgraded = false
  const x = fixture(t, ({ path }) => {
    if (!upgraded) return new Response(null, { status: 404 })
    if (path === receiptPath) return response(null)
    return response(path === claimPath ? delivered : applied)
  })
  const claim = x.operation(), increase = x.operation('increase')
  await claim.submit()
  await increase.submit(undefined, 77)
  const claimKey = x.stored('claim').key, stockKey = x.stored('increase').key
  assert.equal(claim.phase.value, 'UNKNOWN')
  assert.equal(increase.phase.value, 'UNKNOWN')
  await claim.submit(claim.intent.value)
  assert.equal(x.calls.length, 3)
  upgraded = true
  await claim.submit(claim.intent.value)
  await increase.submit(increase.intent.value, 77)
  assert.deepEqual(x.calls.map(call => [call.method, call.path, call.key]), [
    ['POST', claimPath, claimKey], ['POST', increasePath, stockKey], ['GET', receiptPath, claimKey],
    ['GET', receiptPath, claimKey], ['POST', claimPath, claimKey], ['POST', increasePath, stockKey],
  ])
  assert.ok(x.calls.every(call => call.params.receiptVersion === '2'))
  assert.deepEqual(claim.terminal, [delivered])
  assert.deepEqual(increase.terminal, [applied])
})

for (const source of ['gateway', 'service']) {
  test(source + ' throttle keeps the same claim intent and reads the receipt before a manual retry', async t => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    const x = fixture(t, ({ path }, n) => {
      if (n === 1) return source === 'gateway' ? new Response(null, { status: 429 }) : response(null, 429)
      return response(path === receiptPath ? null : delivered)
    })
    const view = x.operation()
    await view.submit()
    const key = x.stored('claim').key
    assert.equal(view.phase.value, 'UNKNOWN')
    assert.match(view.notice.value, /保留本次领取/)
    assert.equal(x.calls.length, 1)
    await view.submit(view.intent.value)
    assert.deepEqual(x.calls.map(call => [call.method, call.path, call.key]), [
      ['POST', claimPath, key], ['GET', receiptPath, key], ['POST', claimPath, key],
    ])
    assert.deepEqual(view.terminal, [delivered])
  })
}

test('automatic recovery has a finite budget and pending manual clicks are read only', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const x = fixture(t, () => response(pending))
  const view = x.operation()
  await view.submit()
  for (let n = 0; n < 12; n++) {
    t.mock.timers.tick(10000)
    await settle()
  }
  assert.equal(x.calls.length, 6)
  assert.match(view.notice.value, /稍后查询/)
  await view.submit(view.intent.value)
  assert.equal(x.calls.length, 7)
  assert.deepEqual(x.calls.slice(1).map(call => call.method), Array(6).fill('GET'))
  assert.deepEqual(view.terminal, [])
})

test('a page of restored operations limits concurrent reads and discards unmounted rows still in the queue', async t => {
  const blocked = gate()
  const x = fixture(t, async () => { await blocked.waiting; return response(delivered) })
  const views = []
  for (let n = 1; n <= 10; n++) {
    const id = String(n)
    x.saved.set(x.address('claim', buyer, id), JSON.stringify({ key: 'prior-' + id, round: 1 }))
    views.push(x.operation('claim', id))
  }
  await settle()
  assert.equal(x.calls.length, 4)
  views.at(-1).dispose()
  blocked.release()
  await settle()
  assert.equal(x.calls.length, 9)
  assert.ok(x.calls.every(call => call.method === 'GET' && call.key !== 'prior-10'))
  assert.ok(views.slice(0, 9).every(view => view.phase.value === 'DELIVERED'))
})

test('only an explicit new request after an initial refusal rotates the key', async t => {
  const x = fixture(t, (_call, n) => n === 1 ? response(null, 1004) : response(delivered))
  const view = x.operation()
  await view.submit()
  assert.equal(view.phase.value, 'REFUSED')
  assert.match(view.notice.value, /抢光/)
  assert.equal(x.calls.length, 1)
  await view.submit(view.intent.value)
  assert.notEqual(x.calls[0].key, x.calls[1].key)
  assert.equal(view.phase.value, 'DELIVERED')
})

test('a mismatching coupon ID never overwrites the pending receipt or reports delivery', async t => {
  const x = fixture(t, (_call, n) => response(n === 1 ? pending : { ...delivered, userCouponId: 'other' }))
  const view = x.operation()
  await view.submit()
  await view.query()
  assert.equal(view.phase.value, 'CONFLICT')
  assert.deepEqual(x.stored('claim').receipt, pending)
  assert.deepEqual(view.terminal, [])
  await view.submit(view.intent.value)
  assert.equal(x.calls.length, 2)
})

test('switching accounts aborts the old response and login with a renewed token only resumes that account', async t => {
  const delayed = gate()
  const x = fixture(t, async (_call, n) => {
    if (n === 1) await delayed.waiting
    return response(delivered)
  })
  const view = x.operation()
  const click = view.submit()
  await settle()
  const original = x.stored('claim')
  const other = x.login('22')
  x.storageEvent('mall_admin_uid')
  assert.ok(x.calls[0].signal.aborted)
  x.owner.value = other
  delayed.release()
  await click
  assert.deepEqual(x.stored('claim'), original)
  assert.deepEqual(view.terminal, [])
  assert.equal(view.phase.value, 'NEW')
  await view.submit()
  assert.notEqual(x.stored('claim', '22').key, original.key)
  x.owner.value = x.login(buyer, 'renewed')
  await settle()
  assert.equal(view.phase.value, 'DELIVERED')
  assert.deepEqual(x.calls.map(c => [c.method, c.token]), [
    ['POST', 'Bearer session-' + buyer], ['POST', 'Bearer session-22'], ['GET', 'Bearer renewed'],
  ])
  assert.equal(x.calls[2].key, original.key)
})

test('a session change during dispatch prevents a stock write under the next account', async t => {
  const x = fixture(t, () => response(applied))
  const view = x.operation('increase')
  const interceptor = request.default.interceptors.request.use(config => { x.login('22'); return config })
  t.after(() => request.default.interceptors.request.eject(interceptor))
  await view.submit(undefined, 20)
  assert.equal(x.calls.length, 0)
  assert.equal(x.stored('increase').delta, 20)
  assert.equal(x.stored('increase', '22'), null)
  assert.equal(view.blocked.value, true)
})

test('stock retry reuses the original amount and key through a lost reply, refresh, pending and applied states', async t => {
  const x = fixture(t, (_call, n) => {
    if (n === 1) throw new TypeError('acknowledgement lost')
    return response(n === 2 ? stock : applied)
  })
  const first = x.operation('increase')
  await first.submit(undefined, 77)
  assert.equal(first.phase.value, 'UNKNOWN')
  first.dispose()
  const resumed = x.operation('increase')
  await settle()
  assert.equal(x.calls.length, 1)
  await resumed.submit(resumed.intent.value, 78)
  assert.equal(x.calls.length, 1)
  assert.match(resumed.notice.value, /77/)
  await resumed.submit(resumed.intent.value, 77)
  assert.equal(resumed.phase.value, 'PENDING')
  assert.deepEqual(resumed.terminal, [])
  await resumed.submit(resumed.intent.value, 77)
  assert.equal(resumed.phase.value, 'APPLIED')
  assert.deepEqual(resumed.terminal, [applied])
  assert.equal(x.calls.length, 3)
  for (const call of x.calls) {
    assert.equal(call.token, 'Bearer session-' + buyer)
    assert.equal(call.method, 'POST')
    assert.equal(call.path, increasePath)
    assert.deepEqual(call.params, { receiptVersion: '2' })
    assert.deepEqual(call.body, { delta: 77 })
    assert.equal(call.key, x.calls[0].key)
  }
})

test('stock conflict and duplicate clicks preserve the first request without allocating a second key', async t => {
  const x = fixture(t, () => response(null, 409))
  const a = x.operation('increase'), b = x.operation('increase')
  await Promise.all([a.submit(undefined, 77), b.submit(undefined, 78)])
  x.storageEvent(x.address('increase'))
  assert.equal(x.calls.length, 1)
  assert.equal(b.phase.value, 'CONFLICT')
  assert.match(b.notice.value, /冲突/)
  await b.submit(b.intent.value, 78)
  assert.equal(x.calls.length, 1)
  assert.equal(x.stored('increase').delta, 77)
})

test('ambiguous and permission errors keep separate keys for each template and action', async t => {
  const x = fixture(t, () => response(null, 403, 403))
  const views = [x.operation(), x.operation('increase'), x.operation('claim', '123')]
  await Promise.all([views[0].submit(), views[1].submit(undefined, 5), views[2].submit()])
  assert.equal(x.calls.length, 3)
  assert.equal(new Set(x.calls.map(call => call.key)).size, 3)
  for (const view of views) {
    assert.equal(view.phase.value, 'UNKNOWN')
    assert.match(view.notice.value, /重新登录/)
  }
})

test('missing durable storage or corrupt state cannot authorize writes', async t => {
  const x = fixture(t, () => response(delivered))
  x.saved.set(x.address('claim'), '{')
  const claim = x.operation()
  await claim.submit()
  assert.equal(claim.blocked.value, true)
  x.storage.setItem = () => { throw new Error('quota') }
  const increase = x.operation('increase')
  await increase.submit(undefined, 10)
  assert.equal(increase.blocked.value, true)
  assert.deepEqual(x.calls, [])
})

function page(query, total, id) {
  return response({ total: String(total), current: query.pageNum, size: query.pageSize,
    pages: String(Math.ceil(total / Number(query.pageSize))), records: id ? [{ id, userId: buyer, status: 0 }] : [] })
}

test('wallet filter preserves status zero, discards stale pages and resets the page on size changes', async t => {
  const delayed = gate()
  const x = fixture(t, async ({ params }, n) => {
    if (n === 1) await delayed.waiting
    return page(params, 101, n === 1 ? 'stale' : '9100000000000000015')
  })
  const wallet = x.wallet()
  const old = wallet.changePage(3)
  await settle()
  await wallet.filter(0)
  delayed.release()
  await old
  assert.equal(wallet.coupons.value[0].id, '9100000000000000015')
  assert.equal(wallet.total.value, 101)
  assert.equal(wallet.pageNum.value, 1)
  await wallet.changeSize(50)
  await wallet.filter(undefined)
  assert.deepEqual(x.calls.map(call => call.params), [
    { pageNum: '3', pageSize: '20' }, { pageNum: '1', pageSize: '20', status: '0' },
    { pageNum: '1', pageSize: '50', status: '0' }, { pageNum: '1', pageSize: '50' },
  ])
  assert.ok(x.calls.every(call => call.method === 'GET' && call.path === '/api/coupon/my/page'))
})

test('wallet recovers an emptied last page once and clears rows on account replacement', async t => {
  const x = fixture(t, ({ params }) => page(params, 21, params.pageNum === '2' ? 'last' : undefined))
  const wallet = x.wallet()
  await wallet.changePage(3)
  assert.deepEqual(x.calls.map(call => call.params.pageNum), ['3', '2'])
  assert.equal(wallet.pageNum.value, 2)
  assert.equal(wallet.coupons.value[0].id, 'last')
  x.login('22')
  x.storageEvent('mall_admin_token')
  assert.deepEqual(wallet.coupons.value, [])
  assert.equal(wallet.resets(), 1)
  await wallet.load()
  assert.equal(x.calls.length, 2)
})

test('blocked fallback drops a late success without running the write callback', async t => {
  const previousWindow = globalThis.window
  const previousStore = globalThis.indexedDB
  const handle = {}
  Object.assign(globalThis, { window: { navigator: {} }, indexedDB: { open: () => handle } })
  t.after(() => {
    if (previousWindow === undefined) delete globalThis.window
    else globalThis.window = previousWindow
    if (previousStore === undefined) delete globalThis.indexedDB
    else globalThis.indexedDB = previousStore
  })
  const { serializedUpdate } = await server.ssrLoadModule('/src/composables/couponIntent.ts')
  let writes = 0
  let closed = 0
  const saving = serializedUpdate('operation', new AbortController().signal, () => { writes++ })
  handle.onblocked()
  await assert.rejects(saving, error => error.name === 'AbortError')
  handle.result = { close: () => { closed++ }, transaction: () => { writes++; throw new Error() } }
  handle.onsuccess()
  assert.equal(writes, 0)
  assert.equal(closed, 1)
})

test('wallet recovery only enumerates outstanding claims for the active user, including delisted templates', async t => {
  const x = fixture(t, async () => response(null))
  const data = x.saved
  Object.defineProperties(globalThis.localStorage, {
    length: { get: () => data.size },
    key: { value: i => [...data.keys()][i] ?? null },
  })
  const { pendingClaims } = await server.ssrLoadModule('/src/composables/couponIntent.ts')
  const entry = (user, id, args) => data.set('mall:coupon:v2:claim:' + user + ':' + id,
    JSON.stringify({ key: 'active', round: 1, ...args }))
  entry(buyer, '1', {})
  entry(buyer, '2', { receipt: pending })
  entry(buyer, '3', { receipt: delivered })
  entry(buyer, '4', { conflict: true })
  entry(buyer, '5', { refused: 1004 })
  entry('13', '6', {})
  assert.deepEqual(Array.from(pendingClaims(buyer)), ['1', '2', '4'])
  assert.equal(x.calls.length, 0)
})

test('couponPollDelay applies bounded backoff and deterministic jitter range across attempts', async () => {
  const { couponPollDelay } = await server.ssrLoadModule('/src/composables/useCouponOperation.ts')
  assert.equal(couponPollDelay(0, 0), 800)
  assert.equal(couponPollDelay(0, 0.9999), 879)
  assert.equal(couponPollDelay(1, 0), 1600)
  assert.equal(couponPollDelay(1, 0.9999), 1759)
  assert.equal(couponPollDelay(4, 0), 9000)
  assert.equal(couponPollDelay(4, 0.9999), 9249)
  assert.equal(couponPollDelay(99, 0.5), 9125)
  for (const random of [0, 0.27, 0.9999, Number.NaN]) {
    assert.equal(couponPollDelay(0, random, true), couponPollDelay(0, random) - 400)
    assert.equal(couponPollDelay(1, random, true), couponPollDelay(1, random) + 400)
    assert.equal(couponPollDelay(2, random, true), couponPollDelay(2, random))
  }
})

for (const early of [false, true]) {
  test('claim read pacing keeps the same key and second deadline with early=' + early, async t => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    t.mock.method(Math, 'random', () => 0)
    const x = fixture(t, (_call, n) => response(n < 3 ? pending : delivered))
    const view = x.operation('claim', template, early)
    await view.submit()
    const key = x.stored('claim').key
    const first = early ? 400 : 800
    t.mock.timers.tick(first - 1)
    await settle()
    assert.equal(x.calls.length, 1)
    t.mock.timers.tick(1)
    await settle()
    assert.equal(view.phase.value, 'PENDING')
    assert.deepEqual(view.terminal, [])
    assert.equal(x.calls.length, 2)
    t.mock.timers.tick(2399 - first)
    await settle()
    assert.equal(x.calls.length, 2)
    t.mock.timers.tick(1)
    await settle()
    assert.deepEqual(view.terminal, [delivered])
    assert.deepEqual(x.calls.map(c => [c.method, c.key]), [['POST', key], ['GET', key], ['GET', key]])
  })
}

test('only a second matching pending receipt advances a bounded automatic read', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  t.mock.method(Math, 'random', () => 0)
  const x = fixture(t, (_call, n) => response(n < 4 ? pending : delivered))
  const view = x.operation('claim', template, true, true, true)
  await view.submit()
  const key = x.stored('claim').key
  for (const [index, delay] of [400, 800, 4400].entries()) {
    t.mock.timers.tick(delay - 1)
    await settle()
    assert.equal(x.calls.length, index + 1)
    t.mock.timers.tick(1)
    await settle()
    assert.equal(x.calls.length, index + 2)
  }
  assert.deepEqual(view.terminal, [delivered])
  assert.deepEqual(x.calls.map(c => [c.method, c.key]), [['POST', key], ['GET', key], ['GET', key], ['GET', key]])
})

for (const reason of ['throttled', 'unknown', 'lost']) {
  test('first ' + reason + ' lookup never earns an earlier retry', async t => {
    t.mock.timers.enable({ apis: ['setTimeout'] })
    t.mock.method(Math, 'random', () => 0)
    const x = fixture(t, (_call, n) => {
      if (n === 1) return response(pending)
      if (n > 2) return response(delivered)
      if (reason === 'lost') throw new TypeError('unavailable')
      return reason === 'unknown' ? response(null) : response(null, 429, 429)
    })
    const view = x.operation('claim', template, true, true, true)
    await view.submit()
    t.mock.timers.tick(400)
    await settle()
    t.mock.timers.tick(1999)
    await settle()
    assert.equal(x.calls.length, 2)
    t.mock.timers.tick(1)
    await settle()
    assert.deepEqual(view.terminal, [delivered])
    assert.deepEqual(x.calls.map(c => c.method), ['POST', 'GET', 'GET'])
  })
}

test('a conflicting first lookup cannot trigger a faster read', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  t.mock.method(Math, 'random', () => 0)
  const x = fixture(t, (_call, n) => response(n === 1 ? pending : { ...pending, claimId: '9', userCouponId: '9' }))
  const view = x.operation('claim', template, true, true, true)
  await view.submit()
  t.mock.timers.tick(400)
  await settle()
  t.mock.timers.tick(30000)
  await settle()
  assert.equal(x.calls.length, 2)
  assert.equal(x.stored('claim').conflict, true)
  assert.deepEqual(view.terminal, [])
})

test('redistributing an early retry preserves jitter and total delay for each five-read sequence', async () => {
  const { couponPollDelay } = await server.ssrLoadModule('/src/composables/useCouponOperation.ts')
  for (const random of [0, 0.37, 0.999, Number.NaN]) {
    const plan = (early, quick) => Array.from({ length: 5 }, (_, i) => couponPollDelay(i, random, early, quick))
    const standard = plan(true, false)
    const quick = plan(true, true)
    assert.deepEqual(plan(false, true), plan(false, false))
    assert.deepEqual(quick.map((ms, i) => ms - standard[i]), [0, -1200, 1200, 0, 0])
    assert.equal(quick.reduce((a, b) => a + b), standard.reduce((a, b) => a + b))
  }
})

test('early reads never accelerate an unknown acknowledgement or its recovery', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  t.mock.method(Math, 'random', () => 0)
  const x = fixture(t, (_call, n) => {
    if (n === 1) throw new TypeError('lost receipt')
    return response(n === 2 ? pending : delivered)
  })
  const view = x.operation('claim', template, true)
  await view.submit()
  t.mock.timers.tick(799)
  await settle()
  assert.equal(x.calls.length, 1)
  t.mock.timers.tick(1)
  await settle()
  assert.equal(view.phase.value, 'PENDING')
  t.mock.timers.tick(1600)
  await settle()
  assert.deepEqual(view.terminal, [delivered])
  assert.deepEqual(x.calls.map(c => c.method), ['POST', 'GET', 'GET'])
})

test('early claim read is cancelled if the buyer session changes and stays capped on a slow wallet', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const x = fixture(t, () => response(pending))
  const view = x.operation('claim', template, true)
  await view.submit()
  for (let n = 0; n < 8; n++) {
    t.mock.timers.tick(10000)
    await settle()
  }
  assert.equal(x.calls.length, 6)
  assert.equal(new Set(x.calls.map(c => c.key)).size, 1)
  const second = x.operation('claim', '200', true)
  await second.submit()
  x.login('another-buyer')
  t.mock.timers.tick(10000)
  await settle()
  assert.equal(x.calls.length, 7)
  assert.deepEqual(second.terminal, [])
})
