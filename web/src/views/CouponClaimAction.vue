<template>
  <span class="claim-action">
    <el-button v-if="phase !== 'EXPIRED_UNDELIVERED' && (!recoveryOnly || phase === 'PENDING' || phase === 'UNKNOWN')"
      link type="primary" :loading="busy" :disabled="blocked || confirming || phase === 'CONFLICT'"
      @click="claim">{{ label }}</el-button>
    <el-button v-if="phase === 'UNKNOWN'" link :disabled="busy || blocked" @click="retry">重试本次领取</el-button>
    <span v-if="notice" class="claim-notice" role="status">{{ notice }}
      <span class="code" v-if="couponId">券号 {{ couponId }}</span>
      <span class="code" v-else-if="phase === 'CONFLICT' || phase === 'EXPIRED_UNDELIVERED'">标识 {{ intent?.key }}</span>
    </span>
  </span>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { ElButton, ElMessage, ElMessageBox } from 'element-plus'
import { useCouponOperation } from '@/composables/useCouponOperation'
import type { PurchaseSession } from '@/api/request'

const props = defineProps<{
  templateId: string; session: PurchaseSession; offerName?: string; eligible?: () => boolean; recoveryOnly?: boolean
}>()
const emit = defineEmits<{ delivered: [] }>()
const confirming = ref(false)
const { intent, phase, busy, blocked, notice, submit, query } = useCouponOperation(
  'claim', () => ({ ...props.session, templateId: props.eligible?.() === false ? '' : props.templateId }),
  receipt => {
    if (receipt.state === 'DELIVERED') {
      ElMessage.success('优惠券已到账')
      emit('delivered')
    }
  },
)

const label = computed(() => {
  if (phase.value === 'DELIVERED') return '再领一张'
  if (phase.value === 'REFUSED') return '重新领取'
  if (phase.value === 'CONFLICT') return '领取记录冲突'
  if (phase.value === 'UNKNOWN' || phase.value === 'PENDING') return '查询本次领取'
  return props.offerName ? '领取推荐券 · ' + props.offerName : '领一张'
})
const couponId = computed(() => {
  const receipt = intent.value?.receipt
  return receipt?.state === 'DELIVERED' ? receipt.userCouponId : undefined
})

async function claim() {
  if (busy.value || blocked.value || confirming.value || phase.value === 'CONFLICT') return
  if (phase.value === 'PENDING' || phase.value === 'UNKNOWN') return query()
  if (props.recoveryOnly) return
  const expected = intent.value
  if (phase.value === 'DELIVERED') {
    confirming.value = true
    try {
      await ElMessageBox.confirm('上一张优惠券已到账。是否再申请一张？', '确认再次领取', {
        confirmButtonText: '再领一张', cancelButtonText: '取消',
      })
    } catch { return } finally { confirming.value = false }
  }
  return submit(expected)
}

function retry() {
  if (phase.value === 'UNKNOWN') return submit(intent.value)
}
</script>

<style scoped>
.claim-action { display: inline; }
.claim-notice { display: block; font-size: 12px; color: var(--el-text-color-secondary); overflow-wrap: anywhere; }
.claim-notice .code { display: inline-block; }
</style>
