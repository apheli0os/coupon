<template>
  <template v-if="!snapshot">
    <el-date-picker v-model="range" type="datetimerange" value-format="YYYY-MM-DDTHH:mm:ss" :disabled="busy"
      start-placeholder="导出起始时间（可选）" end-placeholder="截止时间（不含）" />
    <el-button :loading="busy" @click="start">导出当前筛选</el-button>
  </template>
  <template v-else>
    <span role="status">{{ description }}</span>
    <el-button v-if="snapshot.state === 'READY'" :loading="busy" @click="download">下载 JSONL</el-button>
    <el-button v-if="snapshot.state === 'RUNNING'" :disabled="busy" @click="refresh">检查进度</el-button>
    <el-button v-else :disabled="busy" @click="discard">清除导出</el-button>
  </template>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { ElButton, ElDatePicker, ElMessage } from 'element-plus'
import { PurchaseSessionChanged, request } from '@/api/request'
import type { OrderSession } from '@/composables/useOrderSession'

type Snapshot = { id: string; state: 'RUNNING' | 'READY' | 'FAILED'; bytes: string | number; scope: string }
type SavePicker = (options: { suggestedName: string }) => Promise<FileSystemFileHandle>
const props = defineProps<{ session: OrderSession; status?: number }>()
const base = '/api/orders/admin/exports'
const config = props.session.config
const key = 'order-export:' + config.purchaseSession.userId + ':' + (props.status ?? 'all')
const snapshot = ref<Snapshot>()
const range = ref<[string, string] | null>(null)
const busy = ref(false)
const progress = ref('')
const description = computed(() => {
  if (progress.value) return progress.value
  if (snapshot.value?.state === 'FAILED') return '生成失败，可清除后重新生成'
  if (snapshot.value?.state === 'RUNNING') return '正在生成订单快照'
  const scope = snapshot.value?.scope === 'PER_DATABASE' ? '各库独立快照' : '单库一致快照'
  return scope + ' · ' + (Number(snapshot.value?.bytes) / 1024).toFixed(1) + ' KiB · 保留 30 分钟'
})
let poll: number | undefined
let active = true

onMounted(() => { if (sessionStorage.getItem(key)) void refresh() })
onUnmounted(() => { active = false; window.clearTimeout(poll) })

function current() {
  return active && props.session.current()
}

function checkDownload() {
  if (!current()) throw new PurchaseSessionChanged()
}

async function start() {
  if (busy.value || !current()) return
  busy.value = true
  try {
    const result = await request<Snapshot>({ ...config, url: base, method: 'POST',
      params: { status: props.status, fromTime: range.value?.[0], untilTime: range.value?.[1] } })
    if (!props.session.current()) return
    sessionStorage.setItem(key, result.id)
    if (active) { snapshot.value = result; await refresh() }
  } catch { } finally { busy.value = false }
}

async function refresh() {
  window.clearTimeout(poll)
  if (!current()) return
  const id = sessionStorage.getItem(key)
  if (!id) return
  try {
    const result = await request<Snapshot>({ ...config, url: base + '/' + id })
    if (!current()) return
    snapshot.value = result
    if (result.state === 'RUNNING') poll = window.setTimeout(refresh, 1500)
  } catch (error) {
    if (current() && error instanceof Error && error.message.includes('已过期')) {
      sessionStorage.removeItem(key)
      snapshot.value = undefined
    }
  }
}

async function discard() {
  if (busy.value || !snapshot.value || !current()) return
  busy.value = true
  try {
    await request({ ...config, url: base + '/' + snapshot.value.id, method: 'DELETE' })
    if (!current()) return
    sessionStorage.removeItem(key)
    snapshot.value = undefined
  } catch { await refresh() } finally { busy.value = false }
}

async function readChunk(id: string, offset: number, remaining: number): Promise<ArrayBuffer> {
  const url = base + '/' + id + '/content?offset=' + offset
  for (let attempt = 0; attempt < 3; attempt++) {
    checkDownload()
    try {
      const res = await fetch(url, { headers: { Authorization: 'Bearer ' + config.purchaseSession.token },
        signal: config.signal, cache: 'no-store' })
      if (!res.ok || !res.headers.get('Content-Type')?.startsWith('application/octet-stream')) throw new Error('快照下载失败')
      const bytes = await res.arrayBuffer()
      if (bytes.byteLength !== Math.min(remaining, 512 * 1024)) throw new Error('收到的文件分片长度不符')
      return bytes
    } catch (error) {
      if (!current() || attempt === 2) throw error
      await new Promise(resolve => window.setTimeout(resolve, 500 * (attempt + 1)))
    }
  }
  throw new Error('快照下载失败')
}

async function download() {
  const item = snapshot.value
  if (busy.value || !item || !current()) return
  const name = 'orders-' + item.id + '.jsonl'
  const size = Number(item.bytes)
  const picker = (window as Window & { showSaveFilePicker?: SavePicker }).showSaveFilePicker
  if (!picker && size > 8 * 1024 * 1024) { ElMessage.warning('请在支持文件写入的浏览器中使用 HTTPS 或 localhost 下载大文件'); return }
  let stream: FileSystemWritableFileStream | undefined
  busy.value = true
  try {
    if (picker) {
      const handle = await picker.call(window, { suggestedName: name })
      checkDownload()
      stream = await handle.createWritable()
    }
    const parts: ArrayBuffer[] = []
    let offset = 0
    while (offset < size) {
      const bytes = await readChunk(item.id, offset, size - offset)
      checkDownload()
      if (stream) await stream.write(bytes)
      else parts.push(bytes)
      offset += bytes.byteLength
      progress.value = '已下载 ' + Math.floor(offset * 100 / size) + '%'
    }
    checkDownload()
    if (stream) await stream.close()
    else {
      const url = URL.createObjectURL(new Blob(parts, { type: 'application/x-ndjson' }))
      const link = document.createElement('a')
      link.href = url
      link.download = name
      link.click()
      window.setTimeout(() => URL.revokeObjectURL(url), 30000)
    }
  } catch (error) {
    if (stream) await stream.abort().catch(() => {})
    if (current() && !(error instanceof DOMException && error.name === 'AbortError')) ElMessage.error('下载中断，可重新下载同一个快照')
  } finally { busy.value = false; progress.value = '' }
}
</script>
