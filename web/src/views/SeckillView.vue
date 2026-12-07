<template>
  <div class="page">
    <div class="page-header">
      <div><h1 class="page-title">秒杀抢购</h1></div>
    </div>
    <el-row :gutter="16">
      <el-col :xs="24" :md="12">
        <div class="card">
          <h3 style="margin-top:0">发起抢购</h3>
          <el-form label-width="90px">
            <el-form-item label="活动">
              <el-select v-model="activityId" placeholder="选择进行中的活动" style="width:100%" :disabled="buying" @change="rememberActivity">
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
          <div class="page-header"><h3 style="margin:0">抢购结果</h3><el-button v-if="activityId" size="small" :loading="checking" :disabled="buying" @click="query">重新查询</el-button></div>
          <p v-if="receipt && !result?.orderId">{{ receiptLabel }} <span class="code">{{ receipt }}</span></p>
          <p v-if="notice" role="status">{{ notice }}</p>
          <div v-else-if="!result?.orderId && !receipt" class="text-muted">选择活动后可抢购或查询结果。</div>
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
import { computed, ref, onMounted, onUnmounted, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { getActivity, getActivityPage } from '@/api'
import { useSeckillAttempt } from '@/composables/useSeckillAttempt'
import { useAuthStore } from '@/stores/auth'
import type { SeckillActivity } from '@/types'

const route = useRoute()
const router = useRouter()
const auth = useAuthStore()
const activities = ref<SeckillActivity[]>([])
const nextActivity = ref<string | null>(null)
const loadingActivities = ref(false)
const routeActivity = computed(() => typeof route.query.activityId === 'string' ? route.query.activityId : '')
const activityId = ref(routeActivity.value)
const { attempt, receipt, receiptState, result, notice, buying, checking, canRebuy, query, buy } = useSeckillAttempt(() => ({
  userId: auth.userId, token: auth.token, activityId: activityId.value,
}))
const receiptLabel = computed(() => {
  if (receiptState.value === 'DURABLY_ACCEPTED') return '已持久受理 · 回执号'
  if (receiptState.value === 'PROVISIONAL' && !result.value?.releaseReason) return '库存暂扣 · 回执号'
  return '抢购回执号'
})
const buyLabel = computed(() => {
  if (canRebuy.value) return result.value?.orderStatus === 2 && result.value.stockRestored == null ? '尝试重新抢购' : '重新抢购'
  if (result.value?.orderStatus === 2 && result.value.stockRestored === 0) return '查询库存归还状态'
  if (receipt.value) return '查询本次抢购'
  return attempt.value ? '重试本次抢购' : '立即抢购'
})
let disposed = false

function rememberActivity() {
  if (activityId.value && activityId.value !== routeActivity.value) {
    void router.replace({ query: { ...route.query, activityId: activityId.value } })
  }
}

async function loadLinkedActivity(id: string) {
  if (!id || activities.value.some(row => row.id === id)) return
  const linked = await getActivity(id)
  if (!disposed && activityId.value === id && linked && !activities.value.some(row => row.id === id)) {
    activities.value.push(linked)
  }
}

async function load() {
  const page = await getActivityPage(true)
  if (disposed) return
  activities.value = page.records
  nextActivity.value = page.nextCursor
  if (!activityId.value) {
    const active = activities.value.find(a => a.status === 1)
    if (active) activityId.value = active.id
  }
  rememberActivity()
  await loadLinkedActivity(activityId.value)
}
async function loadMoreActivities() {
  if (!nextActivity.value || loadingActivities.value) return
  loadingActivities.value = true
  try {
    const page = await getActivityPage(true, nextActivity.value)
    if (disposed) return
    const present = new Set(activities.value.map(row => row.id))
    activities.value.push(...page.records.filter(row => !present.has(row.id)))
    nextActivity.value = page.nextCursor
  } finally {
    loadingActivities.value = false
  }
}

watch(routeActivity, async id => {
  if (id === activityId.value) return
  activityId.value = id
  await loadLinkedActivity(id)
}, { flush: 'sync' })
onMounted(load)
onUnmounted(() => { disposed = true })
</script>
