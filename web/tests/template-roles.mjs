import assert from 'node:assert/strict'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { createServer } from 'vite'
import vue from '@vitejs/plugin-vue'
import { createSSRApp } from 'vue'
import { createPinia } from 'pinia'
import { renderToString } from 'vue/server-renderer'
import ElementPlus, { ID_INJECTION_KEY, ZINDEX_INJECTION_KEY } from 'element-plus'

test('the template toolbar exposes the actions for each signed-in role', async () => {
  const root = fileURLToPath(new URL('..', import.meta.url))
  const server = await createServer({
    root, configFile: false, plugins: [vue()], appType: 'custom',
    optimizeDeps: { noDiscovery: true, include: [] },
    resolve: { alias: { '@': fileURLToPath(new URL('../src', import.meta.url)) } },
    server: { middlewareMode: true, hmr: false, watch: null },
  })
  const saved = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  try {
    const { default: view } = await server.ssrLoadModule('/src/views/TemplatesView.vue')
    for (const role of ['USER', 'MERCHANT', 'ADMIN']) {
      Object.defineProperty(globalThis, 'localStorage', { configurable: true,
        value: { getItem: key => key === 'mall_admin_role' ? role : null } })
      const app = createSSRApp(view)
      app.provide(ID_INJECTION_KEY, { prefix: 10, current: 0 })
      app.provide(ZINDEX_INJECTION_KEY, { current: 0 })
      app.use(createPinia())
      app.use(ElementPlus)
      const page = await renderToString(app)
      const buttons = [...page.matchAll(/<button\b[^>]*>[\s\S]*?<\/button>/g)]
        .map(([html]) => html.replace(/<[^>]+>/g, '').trim())
      assert.equal(buttons.includes('绑定商家账号'), role === 'ADMIN', role)
      assert.equal(buttons.includes('新建模板'), role !== 'USER', role)
    }
  } finally {
    if (saved) Object.defineProperty(globalThis, 'localStorage', saved)
    else delete globalThis.localStorage
    await server.close()
  }
})
