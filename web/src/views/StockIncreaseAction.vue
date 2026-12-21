<template>
  <el-button v-if="!ended || continuing || phase === 'CONFLICT'" link type="warning"
    @click="open">{{ continuing ? '核对增发' : phase === 'CONFLICT' ? '增发冲突' : '增发库存' }}</el-button>
  <el-dialog v-if="visible" v-model="visible" title="增发库存" width="420px" append-to-body>
    <p>模板 <span class="code">{{ templateId }}</span></p>
    <p v-if="notice" role="status">{{ notice }}</p>
    <p v-if="intent && (continuing || phase === 'CONFLICT')" class="operation-id">
      操作标识 <span class="code">{{ operationId || intent.key }}</span>
    </p>
    <el-form v-if="phase !== 'CONFLICT'" label-width="100px" @submit.prevent>
      <el-form-item label="增发数量">
        <el-input-number v-model="delta" :min="1" :max="2147483647" :step="10" :disabled="continuing || busy || blocked" />
      </el-form-item>
    </el-form>
    <template #footer>
      <el-button @click="visible = false">关闭</el-button>
      <el-button v-if="phase !== 'CONFLICT'" type="primary" :disabled="blocked || (ended && !continuing)"
        :loading="busy" @click="confirm">{{ continuing ? '按原数量重试' : '确认增发' }}</el-button>
    </template>
  </el-dialog>
</template>

<script setup lang="ts">
import { computed, ref, shallowRef, watch } from 'vue'
import { ElButton, ElDialog, ElForm, ElFormItem, ElInputNumber, ElMessage } from 'element-plus'
import { describesSameIntent, unresolved, validDelta, type CouponIntent } from '@/composables/couponIntent'
import { useCouponOperation } from '@/composables/useCouponOperation'
import type { PurchaseSession } from '@/api/request'

const props = defineProps<{ templateId: string; session: PurchaseSession; ended: boolean }>()
const emit = defineEmits<{ applied: [] }>()
const visible = ref(false)
const delta = ref(10)
const opened = shallowRef<CouponIntent>()
const { intent, phase, busy, blocked, notice, submit } = useCouponOperation(
  'increase', () => ({ ...props.session, templateId: props.templateId }),
  receipt => {
    if (receipt.state !== 'APPLIED') return
    ElMessage.success(`增发已生效，操作后总量 ${receipt.total} 张`)
    visible.value = false
    emit('applied')
  },
)
const continuing = computed(() => unresolved(intent.value))
const operationId = computed(() => {
  const receipt = intent.value?.receipt
  return receipt && 'operationId' in receipt ? receipt.operationId : undefined
})

function open() {
  opened.value = intent.value
  delta.value = continuing.value ? (intent.value?.delta ?? 10) : 10
  visible.value = true
}

async function confirm() {
  if (busy.value || blocked.value || !visible.value || phase.value === 'CONFLICT') return
  if (!describesSameIntent(opened.value, intent.value)) {
    ElMessage.warning('增发记录已更新，请重新打开并核对数量。')
    visible.value = false
    return
  }
  if (!validDelta(delta.value)) { ElMessage.warning('增发数量必须是有效的正整数'); return }
  await submit(opened.value, delta.value)
  if (!visible.value) return
  opened.value = intent.value
  if (continuing.value && intent.value?.delta != null) delta.value = intent.value.delta
}

watch(() => [props.templateId, props.session.userId, props.session.token], () => { visible.value = false })
</script>

<style scoped>
.operation-id { overflow-wrap: anywhere; }
</style>
