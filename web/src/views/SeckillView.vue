<template>
  <div class="page">
    <div class="page-header">
      <div><h1 class="page-title">秒杀抢购</h1><div class="page-subtitle">下单返回订单号，轮询 /api/seckill/result 获取异步落单结果</div></div>
    </div>
    <el-row :gutter="16">
      <el-col :xs="24" :md="12">
        <div class="card">
          <h3 style="margin-top:0">发起抢购</h3>
          <el-form label-width="90px">
            <el-form-item label="活动">
              <el-select v-model="activityId" placeholder="选择进行中的活动" style="width:100%" :disabled="buying" @change="resetResult">
                <el-option v-for="a in activities.filter(x => x.status === 1)" :key="a.id" :label="`${a.name} (${a.productName}) ¥${a.seckillPrice}`" :value="a.id" />
              </el-select>
              <el-button v-if="nextActivity" link :loading="loadingActivities" @click="loadMoreActivities">加载更多活动</el-button>
            </el-form-item>
            <el-form-item>
              <el-button type="danger" size="large" style="width:100%" :loading="buying" :disabled="!activityId" @click="buy">{{ buyLabel }}</el-button>
            </el-form-item>
          </el-form>
          <el-alert v-if="!activities.some(x => x.status === 1)" type="warning" :closable="false" show-icon
            title="暂无进行中的活动" description="请先到「秒杀活动」创建并发布活动，发布后状态为「进行中」。" />
        </div>
      </el-col>
      <el-col :xs="24" :md="12">
        <div class="card">
          <div class="page-header"><h3 style="margin:0">抢购结果</h3><el-button v-if="activityId && (!attempt || receipt)" size="small" :loading="checking" :disabled="buying" @click="poll()">重新查询</el-button></div>
          <p v-if="receipt && !result?.orderId">受理订单号 <span class="code">{{ receipt }}</span></p>
          <p v-if="notice" role="status">{{ notice }}</p>
          <div v-else-if="!result?.orderId" class="text-muted">{{ receipt ? '请求已受理，等待确认订单。' : '选择活动后可抢购或查询结果。' }}</div>
          <template v-if="result?.orderId">
            <el-descriptions :column="1" border>
              <el-descriptions-item label="订单号"><span class="code">{{ result.orderId || '-' }}</span></el-descriptions-item>
              <el-descriptions-item label="状态"><el-tag :type="result.orderStatus === 1 ? 'success' : 'warning'">{{ result.statusDesc }}</el-tag></el-descriptions-item>
              <el-descriptions-item label="商品">{{ result.productName }}</el-descriptions-item>
              <el-descriptions-item label="秒杀价">¥{{ result.seckillPrice }}</el-descriptions-item>
              <el-descriptions-item label="应付总额"><b style="color:#e11d48">¥{{ result.totalAmount }}</b></el-descriptions-item>
              <el-descriptions-item label="说明">{{ result.message }}</el-descriptions-item>
            </el-descriptions>
            <el-button v-if="result.orderId" type="primary" style="width:100%;margin-top:14px" @click="$router.push({ path:'/orders', query:{ orderId: result!.orderId } })">查看/处理订单 →</el-button>
          </template>
        </div>
      </el-col>
    </el-row>
  </div>
</template>

<script setup lang="ts">
import { computed, ref, onMounted, onUnmounted } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage } from 'element-plus'
import { getActivity, getActivityPage, seckillBuy, seckillReceipt, seckillResult } from '@/api'
import { useAuthStore } from '@/stores/auth'
import type { SeckillActivity, SeckillResult } from '@/types'

const route = useRoute()
const auth = useAuthStore()
const activities = ref<SeckillActivity[]>([])
const nextActivity = ref<string | null>(null)
const loadingActivities = ref(false)
const activityId = ref<string>('')
const buying = ref(false)
const result = ref<SeckillResult | null>(null)
type BuyAttempt = { requestId: string; orderId?: string }
const attempts = ref(new Map<string, BuyAttempt>())
const receiptKey = computed(() => `mall:seckill:receipt:${auth.userId}:${activityId.value}`)
const attemptKey = computed(() => `mall:seckill:attempt:${auth.userId}:${activityId.value}`)
const attempt = computed<BuyAttempt | undefined>(() => {
  const current = attempts.value.get(attemptKey.value)
  if (current) return current
  try {
    const stored = JSON.parse(window.sessionStorage.getItem(attemptKey.value) ?? 'null')
    if (typeof stored?.requestId === 'string' && (stored.orderId === undefined || typeof stored.orderId === 'string')) return stored
  } catch { }
  return undefined
})
const receipt = computed(() => {
  if (attempt.value) return attempt.value.orderId
  try { return window.sessionStorage.getItem(receiptKey.value) ?? undefined }
  catch { return undefined }
})
const canRebuy = computed(() => result.value?.orderStatus === 2 || !!result.value?.releaseReason)
const buyLabel = computed(() => {
  if (canRebuy.value) return '重新抢购'
  if (receipt.value) return '查询本次抢购'
  return attempt.value ? '重试本次抢购' : '立即抢购'
})
const checking = ref(false)
const notice = ref('')
const maxAutoQueries = 14
let timer: number | undefined
let generation = 0

async function load() {
  const current = generation
  const page = await getActivityPage(true)
  if (current !== generation) return
  activities.value = page.records
  nextActivity.value = page.nextCursor
  const qid = route.query.activityId
  if (typeof qid === 'string' && qid) {
    if (!activities.value.some(row => row.id === qid)) {
      const linked = await getActivity(qid)
      if (current !== generation) return
      if (linked) activities.value = [...activities.value, linked]
    }
    activityId.value = qid
  }
  else if (!activityId.value) {
    const active = activities.value.find(a => a.status === 1)
    if (active) activityId.value = active.id
  }
  if (activityId.value && receipt.value) void poll(1)
}
async function loadMoreActivities() {
  if (!nextActivity.value || loadingActivities.value) return
  loadingActivities.value = true
  try {
    const page = await getActivityPage(true, nextActivity.value)
    const present = new Set(activities.value.map(row => row.id))
    activities.value.push(...page.records.filter(row => !present.has(row.id)))
    nextActivity.value = page.nextCursor
  } finally {
    loadingActivities.value = false
  }
}
function resetResult() {
  generation++
  window.clearTimeout(timer)
  result.value = null
  notice.value = ''
  checking.value = false
}

function saveAttempt(key: string, value: BuyAttempt) {
  attempts.value.set(key, value)
  try { window.sessionStorage.setItem(key, JSON.stringify(value)) }
  catch { }
}

async function poll(autoAttempt = 0) {
  if (!activityId.value || checking.value) return
  window.clearTimeout(timer)
  const current = generation
  const expected = receipt.value
  if (attempt.value && !expected) return
  checking.value = true
  try {
    const found = await seckillResult(activityId.value, expected)
    if (current !== generation) return
    if (found?.orderId && (!expected || found.orderId === expected)) {
      result.value = found
      notice.value = ''
      return
    }
    result.value = null
    if (expected && found?.receiptOrderId === expected && found.releaseReason) {
      result.value = found
      notice.value = found.message
      return
    }
    if (autoAttempt > 0 && autoAttempt < maxAutoQueries) {
      notice.value = '等待订单生成…'
      const delayMs = Math.min(1000 * 2 ** (autoAttempt - 1), 5000) + Math.floor(Math.random() * 500)
      timer = window.setTimeout(() => void poll(autoAttempt + 1), delayMs)
    } else {
      notice.value = expected ? '暂未查到本次订单，可以稍后重新查询。' : '暂未查到此活动的订单。'
    }
  } catch {
    if (current === generation) notice.value = '暂时无法确认订单状态，请稍后重新查询。'
  } finally {
    if (current === generation) checking.value = false
  }
}

async function buy() {
  if (!activityId.value || buying.value) return
  if (receipt.value && !canRebuy.value) {
    await poll()
    return
  }
  const existing = canRebuy.value ? undefined : attempt.value?.requestId
  const requestId = existing ?? Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2, '0')).join('')
  const key = attemptKey.value
  saveAttempt(key, { requestId })
  resetResult()
  const current = generation
  buying.value = true
  try {
    const id = activityId.value
    const original = existing ? await seckillReceipt(id, requestId) : null
    if (current !== generation || key !== attemptKey.value) return
    const orderId = original ?? await seckillBuy(id, requestId)
    if (current !== generation || key !== attemptKey.value) return
    saveAttempt(key, { requestId, orderId })
    ElMessage.success('已取得抢购回执')
    void poll(1)
  } catch {
    if (current === generation && key === attemptKey.value) notice.value = '本次未取得回执，可用原请求重试。'
  } finally { buying.value = false }
}

onMounted(load)
onUnmounted(resetResult)
</script>
