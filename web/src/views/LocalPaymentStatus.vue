<template>
  <div v-if="payment || error || (order.status === 1 && loaded)" class="toolbar payment-state" aria-live="polite">
    <template v-if="error">
      <span>支付记录加载失败</span>
      <el-button link @click="load">重试</el-button>
    </template>
    <template v-else-if="payment">
      <span>{{ labels[payment.state] }}</span>
      <span v-if="payment.state === 'REFUNDED'">退款 ¥{{ payment.refundedAmount }}</span>
      <el-button v-if="payment.state === 'PAID'" :loading="busy" @click="refund">申请全额退款</el-button>
      <el-button v-if="payment.state === 'REFUND_PENDING'" link @click="load">刷新退款进度</el-button>
    </template>
    <span v-else>历史支付记录，未关联模拟渠道流水</span>
  </div>
</template>

<script setup lang="ts">
import { ref, watch } from 'vue'
import { ElMessageBox } from 'element-plus'
import { request } from '@/api/request'
import type { SeckillOrder } from '@/types'

type Payment = { state: 'PAID' | 'REFUND_PENDING' | 'REFUNDED'; refundedAmount: number; capturedAmount: number }
const props = defineProps<{ order: SeckillOrder }>()
const labels = { PAID: '模拟渠道已扣款', REFUND_PENDING: '全额退款处理中', REFUNDED: '模拟渠道已全额退款' }
const payment = ref<Payment | null>(null)
const error = ref(false)
const loaded = ref(false)
const busy = ref(false)
const base = '/api/orders/' + encodeURIComponent(props.order.orderId)
let sequence = 0

async function load() {
  const current = ++sequence
  try {
    const fresh = await request<Payment | null>({ url: base + '/payment', method: 'get' })
    if (current !== sequence) return
    payment.value = fresh
    error.value = false
  } catch {
    if (current === sequence) error.value = true
  } finally {
    if (current === sequence) loaded.value = true
  }
}

async function refund() {
  if (busy.value || !payment.value) return
  try {
    await ElMessageBox.confirm(`向模拟渠道申请退款 ¥${payment.value.capturedAmount}？`, '全额退款', { type: 'warning' })
  } catch { return }
  busy.value = true
  try {
    const latest = await request<Payment>({ url: base + '/refund', method: 'post' })
    sequence++
    payment.value = latest
    error.value = false
  } catch {
    await load()
  } finally {
    busy.value = false
  }
}

watch(() => props.order, load, { immediate: true })
</script>

<style scoped>
.payment-state { margin-top: 12px; flex-wrap: wrap; }
</style>
