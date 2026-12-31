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
            <el-form-item label="可选领券">
              <el-select v-model="selectedTemplateId" clearable filterable remote placeholder="不选券，直接抢购"
                style="width:100%" :disabled="buying || couponBusy" :loading="loadingTemplates"
                :remote-method="searchCouponTemplates" @visible-change="onTemplateDropdownVisible">
                <el-option v-for="tpl in couponTemplates" :key="tpl.id" :label="templateOptionLabel(tpl)" :value="tpl.id" />
              </el-select>
              <div class="coupon-selector-meta">
                <span class="text-muted">{{ templateHint }}</span>
                <span class="coupon-selector-actions">
                  <el-button v-if="hasMoreTemplates" link size="small" :loading="loadingTemplates" @click="loadMoreCouponTemplates">加载更多</el-button>
                  <el-button link size="small" :loading="loadingTemplates" @click="refreshCouponTemplates">刷新券模板</el-button>
                </span>
              </div>
            </el-form-item>
            <el-form-item>
              <el-button v-if="showParallelAction" type="danger" size="large" style="width:100%" :loading="buying" :disabled="!activityId" @click="buyWithCoupon">领券并抢购</el-button>
              <el-button v-else type="danger" size="large" style="width:100%" :loading="buying" :disabled="!activityId" @click="buy">{{ buyLabel }}</el-button>
              <div v-if="showParallelAction" class="secondary-buy-row">
                <el-button link type="info" :disabled="!activityId || buying" @click="buy">仅抢购（不领券）</el-button>
              </div>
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
          <div v-if="selectedTemplateId" class="coupon-status-card" role="status">
            <div class="coupon-status-head">
              <b>领券状态</b>
              <el-tag size="small" :type="couponTagType">{{ couponPhaseLabel }}</el-tag>
            </div>
            <p v-if="couponNotice" class="coupon-status-text">{{ couponNotice }}</p>
            <p v-if="deliveredCouponId" class="coupon-status-text">已到账券号 <span class="code">{{ deliveredCouponId }}</span></p>
            <p v-if="couponExtraHint" class="coupon-status-hint text-muted">{{ couponExtraHint }}</p>
            <div v-if="couponPhase === 'PENDING' || couponPhase === 'UNKNOWN'" class="coupon-status-actions">
              <el-button link type="primary" :loading="couponBusy" :disabled="couponBlocked" @click="queryCoupon">查询领券状态</el-button>
            </div>
          </div>
        </div>
      </el-col>
    </el-row>
  </div>
</template>

<script setup lang="ts">
import {
  ElAlert, ElButton, ElCol, ElDescriptions, ElDescriptionsItem, ElForm, ElFormItem, ElOption, ElRow,
  ElSelect, ElTag,
} from 'element-plus'
import { computed, ref, onMounted, onUnmounted, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { getActivity, getActivityPage, pageTemplates } from '@/api'
import { matchesPurchaseSession } from '@/api/request'
import { useCouponOperation } from '@/composables/useCouponOperation'
import { formatCouponTemplateRule, runParallelSeckill } from '@/composables/useParallelSeckill'
import { useSeckillAttempt } from '@/composables/useSeckillAttempt'
import { useAuthStore } from '@/stores/auth'
import { COUPON_TARGET, type CouponTemplate, type SeckillActivity } from '@/types'

const route = useRoute()
const router = useRouter()
const auth = useAuthStore()
const activities = ref<SeckillActivity[]>([])
const nextActivity = ref<string | null>(null)
const loadingActivities = ref(false)
const couponTemplates = ref<CouponTemplate[]>([])
const loadingTemplates = ref(false)
const templateLoadFailed = ref(false)
const templatesLoaded = ref(false)
const templatePage = ref(1)
const templatePageSize = 20
const templateTotal = ref(0)
const templateQuery = ref('')
const selectedTemplateId = ref('')
const parallelNote = ref('')
const hasMoreTemplates = computed(() => templatesLoaded.value && templatePage.value * templatePageSize < templateTotal.value)
const routeActivity = computed(() => typeof route.query.activityId === 'string' ? route.query.activityId : '')
const activityId = ref(routeActivity.value)
const { attempt, receipt, receiptState, result, notice, buying, checking, canRebuy, query, buy } = useSeckillAttempt(() => ({
  userId: auth.userId, token: auth.token, activityId: activityId.value,
}))
const {
  intent: couponIntent,
  phase: couponPhase,
  busy: couponBusy,
  blocked: couponBlocked,
  notice: couponNotice,
  submit: submitCoupon,
  query: queryCoupon,
} = useCouponOperation(
  'claim',
  () => ({ userId: auth.userId, token: auth.token, templateId: selectedTemplateId.value }),
  () => { parallelNote.value = '' },
  import.meta.env.VITE_COUPON_EARLY_RECEIPT !== 'false',
)
const awaitingStock = computed(() => result.value?.orderStatus === 2 && result.value.stockRestored === 0)
const showParallelAction = computed(() => !!selectedTemplateId.value && !awaitingStock.value && (!receipt.value || canRebuy.value))
const deliveredCouponId = computed(() => {
  const saved = couponIntent.value?.receipt
  return saved && 'userCouponId' in saved && saved.state === 'DELIVERED' ? saved.userCouponId : ''
})
const couponPhaseLabel = computed(() => {
  if (couponPhase.value === 'DELIVERED') return '已到账'
  if (couponPhase.value === 'PENDING') return '等待到账'
  if (couponPhase.value === 'UNKNOWN') return '结果待确认'
  if (couponPhase.value === 'REFUSED') return '未受理'
  if (couponPhase.value === 'EXPIRED_UNDELIVERED') return '过期未到账'
  if (couponPhase.value === 'CONFLICT') return '记录冲突'
  return '待发起'
})
const couponTagType = computed<'success' | 'warning' | 'danger' | 'info'>(() => {
  if (couponPhase.value === 'DELIVERED') return 'success'
  if (couponPhase.value === 'PENDING' || couponPhase.value === 'UNKNOWN') return 'warning'
  if (couponPhase.value === 'CONFLICT' || couponPhase.value === 'REFUSED' || couponPhase.value === 'EXPIRED_UNDELIVERED') return 'danger'
  return 'info'
})
const templateHint = computed(() => {
  if (templateLoadFailed.value) return '券模板加载失败，不影响直接抢购。'
  if (!templatesLoaded.value) return '展开下拉时按需加载券模板；不选券不会发券。'
  if (!couponTemplates.value.length && !loadingTemplates.value) return '暂无匹配的可用券模板，可直接抢购。'
  return '领券与抢购并行发起，互不阻塞。'
})
const couponExtraHint = computed(() => {
  if (parallelNote.value) return parallelNote.value
  if (couponPhase.value === 'REFUSED' || couponPhase.value === 'CONFLICT' || couponBlocked.value) {
    return '领券未完成不影响本次商品抢购，可继续无券购买。'
  }
  if (couponPhase.value === 'DELIVERED' || couponPhase.value === 'PENDING') {
    return '即使抢购未成功，已受理或已到账的优惠券仍会保留。'
  }
  return ''
})
const receiptLabel = computed(() => {
  if (receiptState.value === 'DURABLY_ACCEPTED' || receiptState.value === 'KAFKA_DURABLE_ACCEPTED') return '已持久受理 · 回执号'
  if (receiptState.value === 'PENDING_CONFIRMATION') return '排队确认中 · 受理号'
  if (receiptState.value === 'RELEASED') return '已取消释放 · 原订单号'
  if (receiptState.value === 'PROVISIONAL' && !result.value?.releaseReason) return '库存暂扣 · 回执号'
  return '抢购回执号'
})
const buyLabel = computed(() => {
  if (canRebuy.value) return result.value?.orderStatus === 2 && result.value.stockRestored == null ? '尝试重新抢购' : '重新抢购'
  if (awaitingStock.value) return '查询库存归还状态'
  if (receipt.value) return '查询本次抢购'
  return attempt.value ? '重试本次抢购' : '立即抢购'
})
let disposed = false
let templateController: AbortController | undefined
let buyCallSeq = 0

function resetTemplateState() {
  templateController?.abort()
  templateController = undefined
  loadingTemplates.value = false
  templateLoadFailed.value = false
  templatesLoaded.value = false
  templatePage.value = 1
  templateTotal.value = 0
  templateQuery.value = ''
  couponTemplates.value = []
  selectedTemplateId.value = ''
  parallelNote.value = ''
}

function templateOptionLabel(template: CouponTemplate) {
  const scope = COUPON_TARGET[template.target ?? 0] || '全场通用'
  const sku = template.target === 1 && template.productCode ? ` ${template.productCode}` : ''
  return `${template.name} · ${formatCouponTemplateRule(template)} · ${scope}${sku}`
}

async function buyWithCoupon() {
  if (!activityId.value) return
  const callSeq = ++buyCallSeq
  const sessionUserId = auth.userId
  const sessionToken = auth.token
  const targetActivityId = activityId.value
  const targetTemplateId = selectedTemplateId.value
  parallelNote.value = ''
  const outcome = await runParallelSeckill({
    selectedTemplateId: targetTemplateId,
    seckill: { buy },
    coupon: {
      phase: couponPhase,
      intent: couponIntent,
      busy: couponBusy,
      blocked: couponBlocked,
      submit: expected => submitCoupon(expected),
      query: queryCoupon,
    },
  })
  if (disposed || callSeq !== buyCallSeq || auth.userId !== sessionUserId || auth.token !== sessionToken
    || activityId.value !== targetActivityId || selectedTemplateId.value !== targetTemplateId) {
    return
  }
  if (outcome.couponAction === 'SKIPPED_DELIVERED') {
    parallelNote.value = '该模板优惠券已到账，本次未重复领券。'
  } else if (outcome.couponAction === 'SKIPPED_BLOCKED') {
    parallelNote.value = '领券状态需先核对，本次仅发起商品抢购。'
  }
}

function rememberActivity() {
  buyCallSeq++
  selectedTemplateId.value = ''
  parallelNote.value = ''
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

async function loadCouponTemplates(append = false) {
  if (append && (!hasMoreTemplates.value || loadingTemplates.value)) return
  templateController?.abort()
  const session = { userId: auth.userId, token: auth.token }
  if (!matchesPurchaseSession(session)) {
    resetTemplateState()
    return
  }
  const nextPage = append ? templatePage.value + 1 : 1
  const keyword = templateQuery.value.trim()
  const controller = templateController = new AbortController()
  loadingTemplates.value = true
  templateLoadFailed.value = false
  try {
    const page = await pageTemplates(
      { pageNum: nextPage, pageSize: templatePageSize, status: 1, name: keyword || undefined },
      controller.signal,
      session,
    )
    if (disposed || templateController !== controller || !matchesPurchaseSession(session)) return
    const incoming = Array.isArray(page?.records) ? page.records.filter(row => row.status === 1) : []
    if (append) {
      const seen = new Set(couponTemplates.value.map(row => row.id))
      couponTemplates.value = [...couponTemplates.value, ...incoming.filter(row => !seen.has(row.id))]
    } else {
      couponTemplates.value = incoming
    }
    templatePage.value = nextPage
    const parsedTotal = Number(page?.total ?? couponTemplates.value.length)
    templateTotal.value = Number.isFinite(parsedTotal) && parsedTotal >= 0 ? parsedTotal : couponTemplates.value.length
    templatesLoaded.value = true
  } catch {
    if (disposed || templateController !== controller) return
    if (!append) couponTemplates.value = []
    templateLoadFailed.value = true
  } finally {
    if (templateController === controller) {
      templateController = undefined
      loadingTemplates.value = false
    }
  }
}

function onTemplateDropdownVisible(visible: boolean) {
  if (visible && !templatesLoaded.value && !loadingTemplates.value) {
    void loadCouponTemplates(false)
  }
}

function searchCouponTemplates(query: string) {
  templateQuery.value = query
  void loadCouponTemplates(false)
}

function loadMoreCouponTemplates() {
  void loadCouponTemplates(true)
}

function refreshCouponTemplates() {
  void loadCouponTemplates(false)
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
  buyCallSeq++
  selectedTemplateId.value = ''
  parallelNote.value = ''
  activityId.value = id
  await loadLinkedActivity(id)
}, { flush: 'sync' })
watch([() => auth.userId, () => auth.token], () => {
  buyCallSeq++
  resetTemplateState()
}, { flush: 'sync' })
watch(selectedTemplateId, () => { parallelNote.value = '' }, { flush: 'sync' })
onMounted(() => {
  void load()
})
onUnmounted(() => {
  disposed = true
  buyCallSeq++
  templateController?.abort()
})
</script>

<style scoped>
.coupon-selector-meta {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
  width: 100%;
  font-size: 12px;
  line-height: 1.4;
  margin-top: 4px;
}
.coupon-selector-actions {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  flex-shrink: 0;
}
.secondary-buy-row {
  width: 100%;
  display: flex;
  justify-content: flex-end;
  margin-top: 4px;
}
.coupon-status-card {
  margin-top: 14px;
  padding: 10px 12px;
  border-radius: 6px;
  border: 1px solid var(--el-border-color-lighter);
  background: var(--el-fill-color-lighter);
}
.coupon-status-head {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 6px;
}
.coupon-status-text {
  margin: 4px 0;
  font-size: 13px;
}
.coupon-status-hint {
  margin: 4px 0;
  font-size: 12px;
}
.coupon-status-actions {
  margin-top: 4px;
}
</style>
