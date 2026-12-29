<template>
  <div v-if="expired" class="page" role="alert">
    登录状态已变更，请刷新页面后核对订单。
    <el-button @click="reload">刷新页面</el-button>
  </div>
  <div v-else class="page">
    <div class="page-header">
      <h1 class="page-title">订单</h1>
    </div>
    <section class="card order-list" aria-label="订单列表">
      <div class="toolbar order-list-controls">
        <el-radio-group v-if="auth.isAdmin" v-model="scope" aria-label="订单范围" @change="refreshList">
          <el-radio-button value="mine">我的订单</el-radio-button>
          <el-radio-button value="all">全站订单</el-radio-button>
        </el-radio-group>
        <h2 v-else class="order-list-heading">我的订单</h2>
        <el-select v-model="statusFilter" aria-label="订单状态" class="status-filter" @change="refreshList">
          <el-option label="全部状态" value="all" />
          <el-option v-for="(label, value) in ORDER_STATUS" :key="value" :label="label" :value="Number(value)" />
        </el-select>
        <el-button @click="refreshList">刷新列表</el-button>
        <OrderExportButton v-if="auth.isAdmin && scope === 'all'" :key="auth.userId + ':' + statusFilter"
          :session="session" :status="statusFilter === 'all' ? undefined : statusFilter" />
      </div>
      <el-table :data="orders" v-loading="listLoading" row-key="orderId" empty-text="暂无订单">
        <el-table-column label="订单号" prop="orderId" min-width="185" />
        <el-table-column label="商品" prop="productName" min-width="130" />
        <el-table-column v-if="scope === 'all'" label="用户" prop="userId" min-width="110" />
        <el-table-column label="实付金额" min-width="100">
          <template #default="{ row }">¥{{ row.payAmount }}</template>
        </el-table-column>
        <el-table-column label="状态" min-width="95">
          <template #default="{ row }">
            <el-tag :type="statusTag(row.status)">{{ orderLabel(row) }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column label="创建时间" min-width="165">
          <template #default="{ row }">{{ fmt(row.createTime) }}</template>
        </el-table-column>
        <el-table-column label="操作" min-width="95">
          <template #default="{ row }">
            <el-button link type="primary" @click="openOrder(row.orderId)">查看详情</el-button>
          </template>
        </el-table-column>
      </el-table>
      <div class="toolbar order-list-footer" v-if="nextCursor || listError">
        <span v-if="listError" role="alert">订单列表加载失败</span>
        <el-button :loading="listLoading" @click="loadMore">
          {{ listError ? '重试' : '加载更多' }}
        </el-button>
      </div>
    </section>
    <el-row :gutter="16">
      <el-col :xs="24" :md="10">
        <div class="card">
          <h3 style="margin-top:0">查询订单</h3>
          <el-input v-model="orderId" placeholder="输入订单号" clearable @keyup.enter="search">
            <template #append><el-button @click="search" :loading="loading">查询</el-button></template>
          </el-input>
          <el-button v-if="loading || order || missingPaymentOrderId" link @click="cancelDetail">{{ loading ? '取消查询' : '关闭详情' }}</el-button>
        </div>
      </el-col>
      <el-col :xs="24" :md="14">
        <div class="card" v-loading="loading">
          <div class="page-header"><h3 style="margin:0">订单详情</h3></div>
          <div v-if="showRecovery" class="payment-recovery" role="status">
            <span v-if="!order">订单 {{ missingPaymentOrderId }} 的详情暂时不可用。</span>
            <p>{{ paymentHint }}</p>
            <div class="toolbar">
              <el-button :loading="paymentChecking" :disabled="loading" @click="queryPaymentReceipt">查询支付回执</el-button>
              <el-button v-if="canRetryPayment" @click="requestPaymentRetry">我已核对，重新确认付款</el-button>
            </div>
          </div>
          <div v-if="!order && !showRecovery" class="text-muted" style="padding:32px 0;text-align:center">选择列表中的订单或按订单号查询</div>
          <template v-else-if="order">
            <el-descriptions :column="2" border>
              <el-descriptions-item label="订单号" :span="2"><span class="code">{{ order.orderId }}</span></el-descriptions-item>
              <el-descriptions-item label="商品">{{ order.productName }}</el-descriptions-item>
              <el-descriptions-item label="商品编码">{{ order.productCode || '-' }}</el-descriptions-item>
              <el-descriptions-item label="活动 ID">{{ order.activityId }}</el-descriptions-item>
              <el-descriptions-item label="秒杀价">¥{{ order.seckillPrice }} × {{ order.quantity ?? 1 }}</el-descriptions-item>
              <el-descriptions-item label="订单总额">¥{{ order.totalAmount }}</el-descriptions-item>
              <el-descriptions-item label="优惠券">{{ order.couponId || '未使用' }}</el-descriptions-item>
              <el-descriptions-item label="优惠立减">-¥{{ order.discountAmount ?? 0 }}</el-descriptions-item>
              <el-descriptions-item label="实付金额" :span="2">
                <span class="payable">{{ order.payAmount != null ? '¥' + order.payAmount : (order.couponId ? '待刷新核对' : '¥' + order.totalAmount) }}</span>
              </el-descriptions-item>
              <el-descriptions-item label="状态"><el-tag :type="statusTag(order.status)">{{ orderLabel(order) }}</el-tag></el-descriptions-item>
              <el-descriptions-item label="用户">{{ order.userId }}</el-descriptions-item>
              <el-descriptions-item label="创建时间">{{ fmt(order.createTime) }}</el-descriptions-item>
              <el-descriptions-item label="支付时间">{{ fmt(order.payTime) }}</el-descriptions-item>
              <el-descriptions-item v-if="order.status === 2" label="库存归还">
                {{ order.stockRestored === 1 ? '已归还' : '待确认' }}
              </el-descriptions-item>
            </el-descriptions>
            <LocalPaymentStatus v-if="!loading && !paying && !showRecovery && order.userId === auth.userId && order.status !== 0 && order.status !== 3"
              :key="order.orderId" :order="order" :session="session" @observed="observePosting" />
            <p v-if="!showRecovery && order.status === 3" class="pay-confirm-hint text-muted" role="status">
              已扣款，商户确认中，请勿重复支付。
            </p>
            <div v-if="ownPendingOrder && !order.couponId && (pendingItems.length > 0 || storageError || greenNotice)"
              class="green-channel-panel" role="status">
              <div class="green-channel-head">
                <b>已受理待到账优惠券</b>
                <el-tag size="small" :type="greenTagType">{{ greenStatusLabel }}</el-tag>
              </div>
              <p v-if="storageError" class="green-channel-text">{{ storageError }}</p>
              <div v-for="item in pendingItems" :key="item.templateId" class="green-pending-row">
                <div class="green-pending-info">
                  <span>模板 {{ item.templateId }}</span>
                  <span class="code">券号 {{ item.userCouponId }}</span>
                </div>
                <div class="green-pending-actions">
                  <el-button type="primary" size="small"
                    :loading="greenBusy && activeTemplateId === item.templateId"
                    :disabled="greenBusy || greenBinding || paying || bindingId !== ''"
                    @click="startExpedite(item.templateId)">立即使用</el-button>
                  <el-button size="small" link
                    :disabled="greenBusy || greenBinding || paying || bindingId !== ''"
                    @click="startRefreshReceipt(item.templateId)">刷新回执</el-button>
                </div>
              </div>
              <p v-if="greenNotice" class="green-channel-text">{{ greenNotice }}</p>
              <div v-if="greenStatus === 'ready' && readyQuote" class="coupon-item coupon-available">
                <div class="coupon-main">
                  <el-tag type="success" size="small" effect="dark">已到账可确认</el-tag>
                  <span class="coupon-name">{{ readyQuote.couponName }}</span>
                  <span class="text-muted">{{ ruleText(readyQuote) }}</span>
                </div>
                <div class="coupon-amount">
                  <div>立减 <b class="discount">-¥{{ readyQuote.discountAmount }}</b></div>
                  <div>折后实付 <b class="payable">¥{{ readyQuote.payAmount }}</b></div>
                </div>
                <el-button type="primary" size="small" :loading="greenBinding" :disabled="paying || bindingId !== ''"
                  @click="confirmBind">确认用券并锁价</el-button>
              </div>
              <div v-if="showSkipCouponAction" class="green-channel-skip">
                <el-button size="small" :disabled="greenBinding || paying || bindingId !== ''" @click="skipAndPay">
                  暂不使用券，继续付款
                </el-button>
              </div>
            </div>
            <div class="toolbar" style="margin-top:16px">
              <el-button v-if="ownPendingOrder && !order.couponId" type="primary" :disabled="paying || greenBinding || bindingId !== ''" @click="openQuoteSafe">选择优惠券</el-button>
              <el-button v-if="ownPendingOrder" type="primary" :loading="paying" :disabled="greenBinding || bindUncertain || bindingId !== ''" @click="requestPayConfirm">支付订单</el-button>
              <el-button v-if="order.status === 0 && !paymentBlocked && (ownPendingOrder || auth.isAdmin)"
                :loading="acting" :disabled="paying || greenBinding || bindingId !== ''" @click="act('cancel')">取消订单</el-button>
              <el-button @click="openOrder(order.orderId)">刷新</el-button>
            </div>
          </template>
        </div>
      </el-col>
    </el-row>

    <el-dialog v-model="confirmVisible" title="确认支付" width="min(460px, 92vw)" :close-on-click-modal="!paying"
      :close-on-press-escape="!paying" :show-close="!paying" @close="closePayConfirm">
      <div v-if="paySnapshot">
        <el-descriptions :column="1" border>
          <el-descriptions-item label="订单号"><span class="code">{{ paySnapshot.orderId }}</span></el-descriptions-item>
          <el-descriptions-item label="商品">{{ paySnapshot.productName }}</el-descriptions-item>
          <el-descriptions-item label="优惠券">
            {{ paySnapshot.expectedCouponId === 'NONE' ? '不使用优惠券' : paySnapshot.expectedCouponId }}
          </el-descriptions-item>
          <el-descriptions-item label="确认实付">
            <span class="payable">¥{{ paySnapshot.expectedPayAmount }}</span>
          </el-descriptions-item>
        </el-descriptions>
        <p v-if="paySnapshot.retry" role="alert">上次付款仍可能成功。请确认已核对支付流水，继续将按原订单、原金额和原优惠券再次提交付款。</p>
        <p class="pay-confirm-hint text-muted">提交时会再次核对上述实付金额和优惠券。若发生变动，将暂停支付并为您刷新订单。</p>
      </div>
      <template #footer>
        <el-button :disabled="paying" @click="closePayConfirm">取消</el-button>
        <el-button type="primary" :loading="paying || paymentChecking" @click="confirmPay">
          {{ paySnapshot?.retry ? '确认再次支付' : '确认支付' }}{{ paySnapshot ? ' ¥' + paySnapshot.expectedPayAmount : '' }}
        </el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="quoteVisible" title="收银台 · 选择优惠券" width="820px">
      <div v-loading="quoting">
        <div v-if="quote && order">
          <div class="quote-summary">
            <span>订单金额 <b>¥{{ order.totalAmount }}</b></span>
            <span>商品编码 <b>{{ order.productCode || '-' }}</b></span>
          </div>
          <h4>可用优惠券（已按最优推荐排序）</h4>
          <div v-if="quote.availableCoupons.length === 0" class="text-muted">当前订单暂无可用优惠券</div>
          <div v-for="(item, index) in quote.availableCoupons" :key="item.userCouponId" class="coupon-item coupon-available">
            <div class="coupon-main">
              <el-tag v-if="index === 0" type="success" size="small" effect="dark">推荐最优</el-tag>
              <span class="coupon-name">{{ item.couponName }}</span>
              <el-tag size="small" :type="item.target === 1 ? 'warning' : 'info'">{{ COUPON_TARGET[item.target] || '全场通用' }}</el-tag>
              <span v-if="item.productCode" class="code">{{ item.productCode }}</span>
              <span class="text-muted">{{ ruleText(item) }}</span>
              <span class="text-muted">有效期至 {{ fmt(item.expireTime) }}</span>
            </div>
            <div class="coupon-amount">
              <div>立减 <b class="discount">-¥{{ item.discountAmount }}</b></div>
              <div>折后实付 <b class="payable">¥{{ item.payAmount }}</b></div>
            </div>
            <el-button type="primary" size="small" :loading="bindingId === item.userCouponId"
              :disabled="greenBinding || paying || (bindingId !== '' && bindingId !== item.userCouponId)" @click="bind(item)">使用此券</el-button>
          </div>
          <h4>不可用优惠券</h4>
          <div v-if="quote.unavailableCoupons.length === 0" class="text-muted">无</div>
          <div v-for="item in quote.unavailableCoupons" :key="item.userCouponId" class="coupon-item coupon-unavailable">
            <div class="coupon-main">
              <span class="coupon-name">{{ item.couponName }}</span>
              <span class="text-muted">{{ ruleText(item) }}</span>
            </div>
            <span class="unavailable-reason">{{ item.unavailableReason || '不可用' }}</span>
          </div>
        </div>
      </div>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import {
  ElButton, ElCol, ElDescriptions, ElDescriptionsItem, ElDialog, ElInput, ElMessage, ElOption,
  ElRadioButton, ElRadioGroup, ElRow, ElSelect, ElTable, ElTableColumn as TableColumn, ElTag,
} from 'element-plus'
import { listOrders, cancelOrder } from '@/api'
import { useOrderDetail } from '@/composables/useOrderDetail'
import { useOrderGreenChannel } from '@/composables/useOrderGreenChannel'
import { useOrderPayConfirm } from '@/composables/useOrderPayConfirm'
import { findPaymentAttempt } from '@/composables/paymentAttempt'
import { useOrderSession } from '@/composables/useOrderSession'
import { useAuthStore } from '@/stores/auth'
import OrderExportButton from './OrderExportButton.vue'
import LocalPaymentStatus from './LocalPaymentStatus.vue'
import { ORDER_STATUS, COUPON_TARGET } from '@/types'
import type { CouponQuoteItem, OrderListItem } from '@/types'

const ElTableColumn = TableColumn<OrderListItem>

const route = useRoute()
const auth = useAuthStore()
const { session, expired } = useOrderSession(auth)
const acting = ref(false)
const orderId = ref(typeof route.query.orderId === 'string' ? route.query.orderId.trim() : '')
const { order, loading, missingPaymentOrderId, openOrder, cancelDetail, quoteVisible, quote, quoting, bindingId, openQuote, closeQuote, bind } =
  useOrderDetail(auth, orderId, refreshList)
function notify(kind: 'success' | 'warning' | 'error', text: string) {
  if (kind === 'success') ElMessage.success(text)
  else if (kind === 'warning') ElMessage.warning(text)
  else ElMessage.error(text)
}
const {
  pendingItems,
  storageError,
  activeTemplateId,
  status: greenStatus,
  notice: greenNotice,
  busy: greenBusy,
  binding: greenBinding,
  bindUncertain,
  readyQuote,
  refreshReceipt,
  expedite,
  confirmBind,
  skipCoupon,
  cancel: cancelGreenChannel,
} = useOrderGreenChannel(auth, order, loading, refreshList, notify, openOrder)
const {
  confirmVisible,
  paying,
  snapshot: paySnapshot,
  requestPayConfirm,
  paymentBlocked,
  paymentChecking,
  paymentState,
  paymentHint,
  canRetryPayment,
  requestPaymentRetry,
  queryPaymentReceipt,
  observePosting,
  closePayConfirm,
  confirmPay,
} = useOrderPayConfirm(session, order, loading, {
  refreshOrder: openOrder,
  refreshList,
  missingPaymentOrderId,
  blocked: () => acting.value || greenBinding.value || bindUncertain.value || bindingId.value !== '',
  onBeforeConfirm: () => {
    closeQuote()
    if (greenStatus.value === 'expediting' || greenStatus.value === 'polling' || greenStatus.value === 'requoting') {
      cancelGreenChannel()
    }
  },
  onNotify: notify,
})
const ownPendingOrder = computed(() => !paymentBlocked.value && order.value?.status === 0 && order.value.userId === auth.userId)
const showRecovery = computed(() => paymentBlocked.value && !paying.value
  && !(order.value?.status === 1 && (paymentState.value === 'PAID' || paymentState.value === 'CAPTURED')))
const greenStatusLabel = computed(() => {
  if (greenStatus.value === 'expediting') return '加速中'
  if (greenStatus.value === 'polling') return '等待到账'
  if (greenStatus.value === 'requoting') return '重新试算'
  if (greenStatus.value === 'ready') return '待确认绑定'
  if (greenStatus.value === 'unavailable') return '暂不可用'
  if (greenStatus.value === 'conflict') return '记录冲突'
  if (greenStatus.value === 'error') return '核对失败'
  if (greenStatus.value === 'skipped') return '已暂不使用'
  if (greenStatus.value === 'waiting') return '待到账'
  return '可加速'
})
const greenTagType = computed<'success' | 'warning' | 'danger' | 'info'>(() => {
  if (greenStatus.value === 'ready') return 'success'
  if (greenStatus.value === 'expediting' || greenStatus.value === 'polling' || greenStatus.value === 'requoting' || greenStatus.value === 'waiting') return 'warning'
  if (greenStatus.value === 'conflict' || greenStatus.value === 'error') return 'danger'
  return 'info'
})
const showSkipCouponAction = computed(() =>
  greenStatus.value === 'expediting'
  || greenStatus.value === 'polling'
  || greenStatus.value === 'requoting'
  || greenStatus.value === 'waiting'
  || greenStatus.value === 'unavailable'
  || greenStatus.value === 'conflict'
  || greenStatus.value === 'error')
const scope = ref<'mine' | 'all'>('mine')
const statusFilter = ref<number | 'all'>('all')
const orders = ref<OrderListItem[]>([])
const nextCursor = ref<string | null>(null)
const listLoading = ref(false)
const listError = ref(false)
let listRequest = 0

function reload() { window.location.reload() }
watch(expired, () => {
  listRequest++
  orders.value = []
  nextCursor.value = null
  cancelDetail()
}, { flush: 'sync' })

function fmt(v?: string) { return v ? v.replace('T', ' ').slice(0, 19) : '-' }
function statusTag(status: number) { return status === 1 ? 'success' : status === 0 || status === 3 ? 'warning' : 'info' }
function orderLabel(item: Pick<OrderListItem, 'status' | 'orderId' | 'userId'>) {
  if (item.userId === auth.userId && (item.status === 0 || item.orderId === order.value?.orderId)) {
    const attempt = findPaymentAttempt(item.userId, item.orderId)
    if (attempt && (item.status === 0 || showRecovery.value)) {
      if (item.orderId === order.value?.orderId && paying.value) return '支付提交中'
      if (attempt.proof === 'CAPTURED') return ORDER_STATUS[3]
      if (attempt.proof === 'PAID') return ORDER_STATUS[1]
      if (attempt.proof === 'REFUND_PENDING') return '退款中'
      if (attempt.proof === 'REFUNDED') return '已退款'
      if (attempt.proof === 'CLOSED') return '已关闭'
      return '支付待核对'
    }
  }
  return ORDER_STATUS[item.status] ?? item.status
}
async function fetchPage(cursor?: string) {
  if (!session.current()) return
  const request = ++listRequest
  listError.value = false
  listLoading.value = true
  try {
    const status = statusFilter.value === 'all' ? undefined : statusFilter.value
    const page = await listOrders({ status, cursor }, scope.value === 'all', session)
    if (!session.current() || request !== listRequest) return
    orders.value = cursor ? [...orders.value, ...page.records] : page.records
    nextCursor.value = page.nextCursor
  } catch {
    if (session.current() && request === listRequest) listError.value = true
  } finally {
    if (request === listRequest) listLoading.value = false
  }
}
function refreshList() {
  orders.value = []
  nextCursor.value = null
  return fetchPage()
}
function loadMore() {
  if (!listLoading.value) return fetchPage(nextCursor.value ?? undefined)
}
function ruleText(item: CouponQuoteItem): string {
  if (item.type === 2) {
    const fold = Number((Number(item.discountValue) * 10).toFixed(1))
    const cap = item.maxDiscountAmount ? `，封顶¥${item.maxDiscountAmount}` : ''
    return `${fold}折${cap}${item.threshold ? `，满${item.threshold}可用` : ''}`
  }
  return `满${item.threshold ?? 0}减${item.discountValue ?? 0}`
}
async function search() {
  const id = orderId.value.trim()
  if (!id) { ElMessage.warning('请输入订单号'); return }
  await openOrder(id)
}
function openQuoteSafe() {
  if (!ownPendingOrder.value || paying.value || greenBinding.value || bindingId.value !== '') return
  closePayConfirm()
  cancelGreenChannel()
  void openQuote()
}
function startExpedite(templateId: string) {
  if (!ownPendingOrder.value || paying.value || greenBinding.value || bindingId.value !== '') return
  closePayConfirm()
  closeQuote()
  void expedite(templateId)
}
function startRefreshReceipt(templateId: string) {
  if (!ownPendingOrder.value || paying.value || greenBinding.value || bindingId.value !== '') return
  closePayConfirm()
  closeQuote()
  void refreshReceipt(templateId)
}
function skipAndPay() {
  if (!ownPendingOrder.value || paying.value || greenBinding.value || bindingId.value !== '') return
  closeQuote()
  skipCoupon()
  requestPayConfirm()
}
async function act(op: 'cancel') {
  const id = order.value?.orderId
  if (!id || order.value?.status !== 0 || (!ownPendingOrder.value && !auth.isAdmin) || findPaymentAttempt(order.value.userId, id)
    || loading.value || acting.value || paying.value || greenBinding.value || bindingId.value !== '' || !session.current()) return
  acting.value = true
  try {
    await cancelOrder(id, session)
    if (!session.current()) return
    closeQuote()
    closePayConfirm()
    cancelGreenChannel()
    ElMessage.success('订单已取消')
    await Promise.all([refreshList(), order.value?.orderId === id ? openOrder(id) : undefined])
  } catch {
    session.current()
  } finally { acting.value = false }
}
onMounted(() => {
  if (!session.current()) return
  void refreshList()
  if (orderId.value) void search()
})
watch(() => route.query.orderId, (nextOrderId) => {
  if (!session.current()) return
  const nextId = typeof nextOrderId === 'string' ? nextOrderId.trim() : ''
  if (nextId) void openOrder(nextId)
  else cancelDetail()
}, { flush: 'sync' })
</script>

<style scoped>
.order-list { margin-bottom: 16px; }
.order-list-controls { flex-wrap: wrap; margin-bottom: 12px; }
.order-list-heading { margin: 0; font-size: 16px; }
.status-filter { width: 132px; }
.order-list-footer { justify-content: flex-end; margin-top: 12px; }
.payable { color: var(--el-color-danger); font-size: 18px; font-weight: 700; }
.discount { color: var(--el-color-success); }
.quote-summary { display: flex; gap: 24px; padding: 10px 0 16px; font-size: 14px; }
.coupon-item { display: flex; align-items: center; gap: 16px; padding: 12px; margin-bottom: 8px; border-radius: 6px; border: 1px solid var(--el-border-color-lighter); }
.coupon-available { border-left: 3px solid var(--el-color-success); }
.coupon-unavailable { border-left: 3px solid var(--el-color-info); opacity: 0.75; }
.coupon-main { flex: 1; display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.coupon-name { font-weight: 600; }
.coupon-amount { text-align: right; font-size: 13px; line-height: 1.7; }
.unavailable-reason { color: var(--el-color-danger); font-size: 13px; }
.green-channel-panel { margin-top: 14px; padding: 12px; border-radius: 6px; border: 1px solid var(--el-border-color-lighter); background: var(--el-fill-color-lighter); }
.green-channel-head { display: flex; align-items: center; gap: 8px; margin-bottom: 8px; }
.green-pending-row { display: flex; align-items: center; justify-content: space-between; gap: 12px; padding: 6px 0; flex-wrap: wrap; }
.green-pending-info { display: flex; align-items: center; gap: 10px; font-size: 13px; flex-wrap: wrap; }
.green-pending-actions { display: flex; align-items: center; gap: 6px; }
.green-channel-text { margin: 6px 0; font-size: 13px; color: var(--el-text-color-secondary); }
.green-channel-skip { margin-top: 8px; display: flex; justify-content: flex-end; }
.pay-confirm-hint { margin: 12px 0 0; font-size: 12px; }
.payment-recovery { margin: 14px 0; padding: 12px; background: var(--el-fill-color-lighter); border-radius: 6px; }
.payment-recovery p { margin: 0 0 10px; }
.payment-recovery .toolbar { flex-wrap: wrap; }
</style>
