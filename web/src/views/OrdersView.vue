<template>
  <div class="page">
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
          :user-id="auth.userId" :status="statusFilter === 'all' ? undefined : statusFilter" />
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
            <el-tag :type="statusTag(row.status)">{{ ORDER_STATUS[row.status] ?? row.status }}</el-tag>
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
        </div>
      </el-col>
      <el-col :xs="24" :md="14">
        <div class="card" v-loading="loading">
          <div class="page-header"><h3 style="margin:0">订单详情</h3></div>
          <div v-if="!order" class="text-muted" style="padding:32px 0;text-align:center">选择列表中的订单或按订单号查询</div>
          <template v-else>
            <el-descriptions :column="2" border>
              <el-descriptions-item label="订单号" :span="2"><span class="code">{{ order.orderId }}</span></el-descriptions-item>
              <el-descriptions-item label="商品">{{ order.productName }}</el-descriptions-item>
              <el-descriptions-item label="商品编码">{{ order.productCode || '-' }}</el-descriptions-item>
              <el-descriptions-item label="活动 ID">{{ order.activityId }}</el-descriptions-item>
              <el-descriptions-item label="秒杀价">¥{{ order.seckillPrice }} × {{ order.quantity ?? 1 }}</el-descriptions-item>
              <el-descriptions-item label="订单总额">¥{{ order.totalAmount }}</el-descriptions-item>
              <el-descriptions-item label="优惠券">{{ order.couponId || '未使用' }}</el-descriptions-item>
              <el-descriptions-item label="优惠立减">-¥{{ order.discountAmount ?? 0 }}</el-descriptions-item>
              <el-descriptions-item label="实付金额" :span="2"><span class="payable">¥{{ order.payAmount ?? order.totalAmount }}</span></el-descriptions-item>
              <el-descriptions-item label="状态"><el-tag :type="statusTag(order.status)">{{ ORDER_STATUS[order.status] ?? order.status }}</el-tag></el-descriptions-item>
              <el-descriptions-item label="用户">{{ order.userId }}</el-descriptions-item>
              <el-descriptions-item label="创建时间">{{ fmt(order.createTime) }}</el-descriptions-item>
              <el-descriptions-item label="支付时间">{{ fmt(order.payTime) }}</el-descriptions-item>
              <el-descriptions-item v-if="order.status === 2" label="库存归还">
                {{ order.stockRestored === 1 ? '已归还' : '待确认' }}
              </el-descriptions-item>
            </el-descriptions>
            <LocalPaymentStatus v-if="order.userId === auth.userId && order.status !== 0"
              :key="order.orderId" :order="order" />
            <div class="toolbar" style="margin-top:16px">
              <el-button v-if="ownPendingOrder && !order.couponId" type="primary" @click="openQuote">选择优惠券</el-button>
              <el-button v-if="ownPendingOrder" type="primary" :loading="acting" @click="act('pay')">支付订单</el-button>
              <el-button v-if="order.status === 0 && (ownPendingOrder || auth.isAdmin)"
                :loading="acting" @click="act('cancel')">取消订单</el-button>
              <el-button @click="openOrder(order.orderId)">刷新</el-button>
            </div>
          </template>
        </div>
      </el-col>
    </el-row>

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
              :disabled="bindingId !== '' && bindingId !== item.userCouponId" @click="bind(item.userCouponId)">使用此券</el-button>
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
import { ElMessage } from 'element-plus'
import { getOrder, listOrders, payOrder, cancelOrder, quoteCoupons, applyOrderCoupon } from '@/api'
import { useAuthStore } from '@/stores/auth'
import OrderExportButton from './OrderExportButton.vue'
import LocalPaymentStatus from './LocalPaymentStatus.vue'
import { ORDER_STATUS, COUPON_TARGET } from '@/types'
import type { SeckillOrder, CouponQuoteResponse, CouponQuoteItem, OrderListItem } from '@/types'

const route = useRoute()
const auth = useAuthStore()
const orderId = ref(typeof route.query.orderId === 'string' ? route.query.orderId.trim() : '')
const order = ref<SeckillOrder | null>(null)
const ownPendingOrder = computed(() => order.value?.status === 0 && order.value.userId === auth.userId)
const scope = ref<'mine' | 'all'>('mine')
const statusFilter = ref<number | 'all'>('all')
const orders = ref<OrderListItem[]>([])
const nextCursor = ref<string | null>(null)
const listLoading = ref(false)
const listError = ref(false)
let listRequest = 0
let detailRequest = 0
let quoteRequest = 0
const loading = ref(false)
const acting = ref(false)
const quoteVisible = ref(false)
const quoting = ref(false)
const quote = ref<CouponQuoteResponse | null>(null)
const bindingId = ref('')

function fmt(v?: string) { return v ? v.replace('T', ' ').slice(0, 19) : '-' }
function statusTag(status: number) { return status === 1 ? 'success' : status === 0 ? 'warning' : 'info' }
async function fetchPage(cursor?: string) {
  const request = ++listRequest
  listError.value = false
  listLoading.value = true
  try {
    const status = statusFilter.value === 'all' ? undefined : statusFilter.value
    const page = await listOrders({ status, cursor }, scope.value === 'all')
    if (request !== listRequest) return
    orders.value = cursor ? [...orders.value, ...page.records] : page.records
    nextCursor.value = page.nextCursor
  } catch {
    if (request === listRequest) listError.value = true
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
async function openOrder(id: string) {
  const request = ++detailRequest
  orderId.value = id
  if (order.value?.orderId !== id) order.value = null
  loading.value = true
  try {
    const detail = await getOrder(id)
    if (request === detailRequest) order.value = detail
  } catch {
    if (request === detailRequest) order.value = null
  } finally {
    if (request === detailRequest) loading.value = false
  }
}
async function act(op: 'pay' | 'cancel') {
  const id = order.value?.orderId
  if (!id) return
  acting.value = true
  try {
    if (op === 'pay') await payOrder(id)
    else await cancelOrder(id)
    ElMessage.success(op === 'pay' ? '支付成功' : '订单已取消')
    await Promise.all([refreshList(), order.value?.orderId === id ? openOrder(id) : undefined])
  } finally { acting.value = false }
}
async function openQuote() {
  if (!order.value) return
  const request = ++quoteRequest
  quoteVisible.value = true
  quoting.value = true
  quote.value = null
  try {
    const result = await quoteCoupons({ orderId: order.value.orderId })
    if (request === quoteRequest) quote.value = result
  } finally {
    if (request === quoteRequest) quoting.value = false
  }
}
async function bind(userCouponId: string) {
  const id = order.value?.orderId
  if (!id) return
  bindingId.value = userCouponId
  try {
    const updated = await applyOrderCoupon(id, userCouponId)
    if (order.value?.orderId === id) order.value = updated
    quoteVisible.value = false
    ElMessage.success('优惠券已锁定到订单，请按实付金额支付')
    await refreshList()
  } finally { bindingId.value = '' }
}
onMounted(() => {
  void refreshList()
  if (orderId.value) void search()
})
watch(() => route.query.orderId, (nextOrderId) => {
  const nextId = typeof nextOrderId === 'string' ? nextOrderId.trim() : ''
  if (nextId && nextId !== orderId.value) {
    void openOrder(nextId)
  }
})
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
</style>
