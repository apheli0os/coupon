import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { after, before, test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { createPinia } from 'pinia'
import { createServer, transformWithEsbuild } from 'vite'
import { createRenderer } from 'vue'
import { compileScript, parse } from 'vue/compiler-sfc'

let server, Offer, http, useAuth
const messages = []
const root = fileURLToPath(new URL('..', import.meta.url))

async function component(name) {
  const filename = fileURLToPath(new URL('../src/views/' + name + '.vue', import.meta.url))
  const file = readFileSync(filename, 'utf8')
  const script = compileScript(parse(file, { filename }).descriptor, { id: name, inlineTemplate: true })
  return (await transformWithEsbuild(script.content, filename + '.ts', { loader: 'ts' })).code
}

before(async () => {
  const render = await component('CouponExperimentOffer')
  const claimAction = await component('CouponClaimAction')
  server = await createServer({ root, configFile: false, appType: 'custom',
    plugins: [{ name: 'offer-test', enforce: 'pre',
      resolveId(id) {
        if (id === 'virtual:offer' || id === 'element-plus') return '\0' + id
        if (id.endsWith('/CouponClaimAction.vue')) return '\0virtual:claim-action'
      },
      load(id) {
        if (id === '\0virtual:offer') return render
        if (id === '\0virtual:claim-action') return claimAction
        if (id === '\0element-plus') return [
          "import { defineComponent, h } from 'vue'",
          "export const ElButton = defineComponent({ setup(_, { slots }) { return () => h('button', slots.default?.()) } })",
          'export const ElMessageBox = { confirm: async () => true }',
          'export const ElMessage = { success: text => globalThis.offerTestMessages.push(text), error() {}, warning() {} }',
        ].join('\n')
      } }],
    resolve: { alias: { '@': fileURLToPath(new URL('../src', import.meta.url)) } },
    ssr: { noExternal: ['element-plus'] }, optimizeDeps: { noDiscovery: true, include: [] },
    server: { middlewareMode: true, hmr: false, watch: null },
  })
  Offer = (await server.ssrLoadModule('virtual:offer')).default
  http = (await server.ssrLoadModule('/src/api/request.ts')).default
  useAuth = (await server.ssrLoadModule('/src/stores/auth.ts')).useAuthStore
})
after(() => server?.close())

const element = type => ({ type, props: {}, children: [], parent: null })
function remove(node) {
  if (node.parent) node.parent.children.splice(node.parent.children.indexOf(node), 1)
  node.parent = null
}
const renderer = createRenderer({
  createElement: element, createText: element, createComment: element, setText: (node, text) => { node.text = text },
  setElementText: (node, text) => { node.text = text },
  patchProp: (node, key, _, value) => { node.props[key] = value },
  insert(node, parent, anchor) {
    remove(node)
    const where = anchor ? parent.children.indexOf(anchor) : -1
    parent.children.splice(where < 0 ? parent.children.length : where, 0, node)
    node.parent = parent
  },
  remove, parentNode: node => node.parent, nextSibling: node => node.parent?.children[node.parent.children.indexOf(node) + 1],
})
function button(node) {
  if (node.type === 'button') return node
  return node.children.map(button).find(Boolean)
}
const settle = async () => { for (let i = 0; i < 3; i++) await new Promise(resolve => setImmediate(resolve)) }
const assignment = '/api/orders/experiments/assignment', exposure = '/api/orders/experiments/trial/exposure'
const template = '/api/coupon/templates/123', claim = '/api/coupon/claim/123/requests'

async function fixture(t, blocked, initial = 'A') {
  const observations = [], calls = []
  let release
  const waiting = new Promise(done => { release = done })
  const shared = new Map()
  const storage = { getItem: key => shared.get(key) ?? null, setItem: (key, value) => shared.set(key, value) }
  function change(user) {
    shared.set('mall_admin_uid', user)
    shared.set('mall_admin_token', user + '-token')
    shared.set('mall_admin_role', 'USER')
  }
  change(initial)
  const browser = Object.assign(new EventTarget(), { navigator: { locks: { request: async (_, options, operation) => {
    assert.equal(options.signal.aborted, false)
    return operation()
  } } } })
  const page = Object.assign(new EventTarget(), { visibilityState: 'visible' })
  class Observer {
    constructor(fn) { this.show = () => fn([{ isIntersecting: true }]); observations.push(this) }
    observe() {}
    disconnect() { this.disconnected = true }
  }
  messages.length = 0
  const globals = { window: browser, document: page, localStorage: storage, IntersectionObserver: Observer, offerTestMessages: messages }
  const previous = Object.fromEntries(Object.keys(globals).map(key => [key, Object.getOwnPropertyDescriptor(globalThis, key)]))
  for (const [key, value] of Object.entries(globals)) Object.defineProperty(globalThis, key, { configurable: true, value })
  const previousAdapter = http.defaults.adapter
  http.defaults.adapter = async config => {
    const authorization = config.headers.get('Authorization')
    const user = config.purchaseSession?.userId
    assert.equal(authorization, 'Bearer ' + user + '-token')
    assert.equal(config.purchaseSession.token, user + '-token')
    assert.ok(config.signal)
    calls.push([config.url, user])
    if (config.url === blocked && user === 'A') await waiting
    if (config.url === claim) {
      assert.equal(config.params.receiptVersion, 2)
      assert.match(config.headers.get('Idempotency-Key'), /^[a-f0-9]{32}$/)
    }
    const data = config.url === assignment ? { experimentId: 'trial', treatment: user === 'A', templateId: user === 'A' ? '123' : null }
      : config.url === template ? { id: '123', name: 'Offer', status: 1 }
        : config.url === claim ? { claimId: '1', userCouponId: '9007199254740993', state: 'DELIVERED' } : null
    return { status: 200, statusText: 'OK', headers: {}, config, data: { code: 0, data } }
  }
  const host = element('surface'), pinia = createPinia(), app = renderer.createApp(Offer)
  app.use(pinia)
  app.mount(host)
  let mounted = true
  function unmount() { if (mounted) { app.unmount(); mounted = false } }
  t.after(async () => {
    unmount(); release(); await settle()
    http.defaults.adapter = previousAdapter
    for (const [key, descriptor] of Object.entries(previous)) {
      if (descriptor) Object.defineProperty(globalThis, key, descriptor)
      else delete globalThis[key]
    }
  })
  await settle()
  return { host, calls, observations, browser, page, change, release, unmount, auth: useAuth(pinia) }
}

test('treatment uses its bound session for all four endpoints and observers record a single exposure', async t => {
  const x = await fixture(t, exposure)
  const observer = x.observations[0]
  observer.show(); observer.show(); x.page.dispatchEvent(new Event('visibilitychange'))
  await settle(); x.release(); await settle()
  observer.show(); await settle()
  await button(x.host).props.onClick()
  assert.deepEqual(x.calls, [[assignment, 'A'], [template, 'A'], [exposure, 'A'], [claim, 'A']])
  assert.deepEqual(messages, ['优惠券已到账'])
})

for (const delayed of [assignment, template, exposure, claim]) {
  test('account switch discards the prior ' + delayed + ' and the control arm has no claim action', async t => {
    const x = await fixture(t, delayed)
    if (delayed === exposure) x.observations[0].show()
    if (delayed === claim) void button(x.host).props.onClick()
    await settle()
    assert.ok(x.calls.some(([path, user]) => path === delayed && user === 'A'))
    x.change('B')
    x.browser.dispatchEvent(Object.assign(new Event('storage'), { key: 'mall_admin_uid' }))
    await settle()
    assert.equal(button(x.host), undefined)
    x.auth.userId = 'B'; x.auth.token = 'B-token'
    await settle()
    x.release(); await settle()
    assert.equal(button(x.host), undefined)
    x.observations.at(-1).show(); await settle()
    assert.deepEqual(x.calls.filter(([, u]) => u === 'B'), [[assignment, 'B'], [exposure, 'B']])
    assert.deepEqual(messages, [])
  })
}

test('switch just before Axios dispatch prevents stale click and exposure reaching the adapter', async t => {
  const x = await fixture(t)
  const stale = button(x.host)
  void stale.props.onClick()
  x.observations[0].show()
  x.change('B')
  await settle()
  assert.equal(button(x.host), undefined)
  assert.deepEqual(x.calls, [[assignment, 'A'], [template, 'A']])
  assert.deepEqual(messages, [])
})

test('unmount aborts a pending claim and ignores a queued observer callback', async t => {
  const x = await fixture(t, claim)
  const observer = x.observations[0]
  void button(x.host).props.onClick()
  await settle(); x.unmount(); observer.show(); x.release(); await settle()
  assert.deepEqual(x.calls, [[assignment, 'A'], [template, 'A'], [claim, 'A']])
  assert.deepEqual(messages, [])
})

test('a role change disables a stale offer before the parent renders again', async t => {
  const x = await fixture(t)
  const stale = button(x.host)
  x.auth.role = 'ADMIN'
  await stale.props.onClick()
  await settle()
  assert.equal(button(x.host), undefined)
  assert.deepEqual(x.calls, [[assignment, 'A'], [template, 'A']])
  assert.deepEqual(messages, [])
})
