<template>
  <el-button @click="open">核对未完成领取</el-button>
  <el-dialog v-if="visible" v-model="visible" width="min(500px, 92vw)" title="未完成的领取" append-to-body>
    <p v-if="problem" role="alert">{{ problem }}</p>
    <p v-else-if="!ids.length">本浏览器没有待核对的领取记录。</p>
    <template v-else>
      <p>这里可以查询当前账号此前提交的领取，即使模板已经下架。</p>
      <div v-for="id in rows" :key="id" class="attempt">
        <span>模板 {{ id }}</span>
        <CouponClaimAction :template-id="id" :session="session" recovery-only @delivered="received" />
      </div>
      <el-pagination v-if="ids.length > size" v-model:current-page="page" :page-size="size"
        layout="prev, pager, next" :total="ids.length" />
    </template>
    <template #footer>
      <el-button @click="visible = false">关闭</el-button>
    </template>
  </el-dialog>
</template>

<script setup lang="ts">
import { computed, onScopeDispose, ref, watch } from 'vue'
import { ElButton, ElDialog, ElPagination } from 'element-plus'
import { matchesPurchaseSession, isPurchaseSessionStorageKey } from '@/api/request'
import { pendingClaims } from '@/composables/couponIntent'
import CouponClaimAction from './CouponClaimAction.vue'

const props = defineProps<{ userId: string; token: string }>()
const emit = defineEmits<{ delivered: [] }>()
const session = computed(() => ({ userId: props.userId, token: props.token }))
const visible = ref(false)
const problem = ref('')
const ids = ref<string[]>([])
const page = ref(1)
const size = 6
const rows = computed(() => ids.value.slice((page.value - 1) * size, page.value * size))

function clear() {
  ids.value = []
  page.value = 1
  problem.value = ''
  visible.value = false
}

function open() {
  clear()
  try {
    if (!matchesPurchaseSession(session.value)) throw new Error()
    ids.value = pendingClaims(props.userId)
  } catch {
    problem.value = '暂时无法安全读取当前账号的记录，请核对登录状态和本地存储。'
  }
  visible.value = true
}

function received() {
  if (matchesPurchaseSession(session.value)) emit('delivered')
}

function changed(event: StorageEvent) {
  if (isPurchaseSessionStorageKey(event.key)) clear()
}

watch(session, clear, { flush: 'sync' })
if (typeof window !== 'undefined') window.addEventListener('storage', changed)
onScopeDispose(() => {
  if (typeof window !== 'undefined') window.removeEventListener('storage', changed)
})
</script>

<style scoped>
.attempt {
  display: grid;
  gap: 4px;
  margin-bottom: 12px;
  overflow-wrap: anywhere;
}
</style>
