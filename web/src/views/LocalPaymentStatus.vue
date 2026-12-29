<template>
  <div v-if="payment || error || (order.status === 1 && loaded)" class="toolbar payment-state" aria-live="polite">
    <template v-if="error">
      <span>支付记录加载失败</span>
      <el-button link @click="load">重试</el-button>
    </template>
    <template v-else-if="payment">
      <span>{{ labels[payment.state] }}</span>
      <span v-if="payment.state === 'REFUNDED'">退款 ¥{{ payment.refundedAmount }}</span>
      <el-button v-if="payment.state === 'PAID'" :loading="busy" @click="confirming = true">申请全额退款</el-button>
      <el-dialog v-model="confirming" title="全额退款" width="min(420px, 90vw)">
        向模拟渠道申请退款 ¥{{ payment.capturedAmount }}？
        <template #footer>
          <el-button @click="confirming = false">取消</el-button>
          <el-button type="primary" @click="refund">确定</el-button>
        </template>
      </el-dialog>
      <el-button v-if="payment.state === 'REFUND_PENDING'" link @click="load">刷新退款进度</el-button>
    </template>
    <span v-else>历史支付记录，未关联模拟渠道流水</span>
  </div>
</template>

<script setup lang="ts">
import { onScopeDispose, ref, watch } from 'vue'
import { ElButton, ElDialog } from 'element-plus'
import { request } from '@/api/request'
import { verifiedCheckoutPosting, validMerchantPayment } from '@/composables/payConfirm'
import type { OrderSession } from '@/composables/useOrderSession'
import type { MerchantPayment as Payment, SeckillOrder } from '@/types'

const props = defineProps<{ order: SeckillOrder; session: OrderSession }>()
const emit = defineEmits<{ observed: [entry: Payment] }>()
const labels = { PAID: '模拟渠道已扣款', REFUND_PENDING: '全额退款处理中', REFUNDED: '模拟渠道已全额退款' }
const payment = ref<Payment | null>(null)
const error = ref(false)
const loaded = ref(false)
const busy = ref(false)
const confirming = ref(false)
const base = '/api/orders/' + encodeURIComponent(props.order.orderId)
let sequence = 0
let active = true

function current() {
  return active && props.session.current() && props.order.userId === props.session.config.purchaseSession.userId
}

async function load() {
  if (!current()) return
  const version = ++sequence
  confirming.value = false
  payment.value = null
  try {
    const fresh = await request<Payment | null>({ ...props.session.config, url: base + '/payment', method: 'get' })
    if (!current() || version !== sequence) return
    if (fresh != null && !validMerchantPayment(props.order, props.session.config.purchaseSession.userId, fresh)) {
      error.value = true
      return
    }
    payment.value = fresh ?? null
    if (fresh) emit('observed', fresh)
    error.value = false
  } catch {
    if (current() && version === sequence) error.value = true
  } finally {
    if (current() && version === sequence) loaded.value = true
  }
}

async function refund() {
  if (!confirming.value || busy.value || error.value || payment.value?.state !== 'PAID' || !current()
      || !validMerchantPayment(props.order, props.session.config.purchaseSession.userId, payment.value)) return
  confirming.value = false
  busy.value = true
  try {
    const latest = await request<Payment>({ ...props.session.config, url: base + '/refund', method: 'post' })
    if (!current()) return
    sequence++
    if (!validMerchantPayment(props.order, props.session.config.purchaseSession.userId, latest) || latest.state === 'PAID') {
      payment.value = null
      error.value = true
      return
    }
    payment.value = latest
    emit('observed', latest)
    error.value = false
  } catch {
    await load()
  } finally {
    busy.value = false
  }
}

const firstPosting = current() ? verifiedCheckoutPosting(props.order, props.session.config.purchaseSession.userId) : null
if (firstPosting) {
  payment.value = firstPosting
  loaded.value = true
} else {
  void load()
}
watch(() => props.order, load)
onScopeDispose(() => { active = false })
</script>

<style scoped>
.payment-state { margin-top: 12px; flex-wrap: wrap; }
</style>
