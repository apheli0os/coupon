<template>
  <div class="page">
    <div class="page-header">
      <CouponExperimentOffer @delivered="changePage(1)">
        <h1 class="page-title">我的优惠券</h1><div class="page-subtitle">按领取时间从新到旧排列，可按状态筛选</div>
      </CouponExperimentOffer>
      <div class="toolbar" style="margin:0">
        <CouponPendingClaims :user-id="auth.userId" :token="auth.token" @delivered="changePage(1)" />
        <el-select :model-value="status" aria-label="优惠券状态" placeholder="全部状态" clearable style="width:140px" @change="filter">
          <el-option v-for="(label, k) in USER_COUPON_STATUS" :key="k" :label="label" :value="Number(k)" />
        </el-select>
        <el-button :loading="loading" @click="load()">刷新</el-button>
      </div>
    </div>
    <div class="card">
      <el-table :data="coupons" v-loading="loading" row-key="id"
        :empty-text="error || (status === undefined ? '暂无优惠券，去「券模板管理」领一张' : '暂无该状态的优惠券')">
        <el-table-column prop="id" label="券 ID" width="160" show-overflow-tooltip />
        <el-table-column prop="couponName" label="优惠券名称" min-width="150" show-overflow-tooltip />
        <el-table-column label="发行方" min-width="110">
          <template #default="{ row }">{{ row.merchantId ? '商家 ' + row.merchantId : '平台' }}</template>
        </el-table-column>
        <el-table-column label="优惠规则" min-width="190">
          <template #default="{ row }">{{ formatRule(row) }}</template>
        </el-table-column>
        <el-table-column label="适用范围" min-width="150">
          <template #default="{ row }">
            <el-tag size="small" :type="row.target === 1 ? 'warning' : 'info'">{{ COUPON_TARGET[row.target ?? 0] || '全场通用' }}</el-tag>
            <span v-if="row.target === 1" class="code" style="margin-left:6px">{{ row.productCode }}</span>
          </template>
        </el-table-column>
        <el-table-column label="状态" width="90">
          <template #default="{ row }">
            <el-tag size="small" :type="statusTagType(row.status)">{{ USER_COUPON_STATUS[row.status] || '未知' }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column label="关联订单" min-width="160">
          <template #default="{ row }">
            <a v-if="row.orderId" class="link" :href="`#/orders?orderId=${row.orderId}`">{{ row.orderId }}</a>
            <span v-else class="text-muted">-</span>
          </template>
        </el-table-column>
        <el-table-column label="过期时间" min-width="160"><template #default="{ row }">{{ fmt(row.expireTime) }}</template></el-table-column>
        <el-table-column label="使用时间" min-width="160"><template #default="{ row }">{{ fmt(row.useTime) }}</template></el-table-column>
        <el-table-column label="操作" width="120" fixed="right">
          <template #default="{ row }">
            <el-button v-if="row.status === 0" link type="primary" @click="openUse(row)">去订单使用 / 核销</el-button>
          </template>
        </el-table-column>
      </el-table>
      <div class="pagination">
        <el-button v-if="error" link type="primary" @click="load()">重试本页</el-button>
        <el-pagination :current-page="pageNum" :page-size="pageSize" :total="total"
          :page-sizes="[10, 20, 50, 100]" layout="total, sizes, prev, pager, next"
          @update:current-page="changePage" @update:page-size="changeSize" />
      </div>
    </div>

    <el-dialog v-model="useVisible" title="绑定优惠券到待支付订单" width="480px">
      <el-form label-width="90px" v-if="current">
        <el-form-item label="券 ID"><span class="code">{{ current.id }}</span></el-form-item>
        <el-form-item label="优惠券">{{ current.couponName || current.templateId }}</el-form-item>
        <el-form-item label="订单号">
          <el-input v-model="orderId" placeholder="请输入本人待支付的真实秒杀订单号" clearable />
          <span v-if="paymentBlocked" role="alert">该订单已提交支付，请先到订单页核对回执。</span>
        </el-form-item>
        <el-alert type="info" :closable="false" show-icon
          title="两阶段锁券" description="绑定后本券进入「锁定中」，订单按折后实付金额成交；支付则券变为已使用，取消订单则自动释放。" />
      </el-form>
      <template #footer>
        <el-button @click="useVisible=false">取消</el-button>
        <el-button type="primary" :loading="submitting" :disabled="paymentBlocked" @click="submitUse">绑定并锁价</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, ref, onMounted, onBeforeUnmount } from 'vue'
import {
  ElAlert, ElButton, ElDialog, ElForm, ElFormItem, ElInput, ElMessage, ElOption, ElPagination, ElSelect, ElTable,
  ElTableColumn as TableColumn, ElTag,
} from 'element-plus'
import CouponExperimentOffer from './CouponExperimentOffer.vue'
import CouponPendingClaims from './CouponPendingClaims.vue'
import { applyOrderCoupon, validOrderId } from '@/api'
import { matchesPurchaseSession, RequestFailure } from '@/api/request'
import { classifyCheckoutFailure, isVerifiedBoundOrder } from '@/composables/payConfirm'
import { findPaymentAttempt } from '@/composables/paymentAttempt'
import { useCouponWallet } from '@/composables/useCouponWallet'
import { useAuthStore } from '@/stores/auth'
import { USER_COUPON_STATUS, COUPON_TARGET } from '@/types'
import type { UserCoupon } from '@/types'

const ElTableColumn = TableColumn<UserCoupon>

const auth = useAuthStore()
const session = () => ({ userId: auth.userId, token: auth.token })
const submitting = ref(false)
const useVisible = ref(false)
const current = ref<UserCoupon | null>(null)
const orderId = ref('')
const paymentBlocked = computed(() => validOrderId(orderId.value.trim())
  && !!findPaymentAttempt(auth.userId, orderId.value.trim()))
let binding: AbortController | undefined
const { pageNum, pageSize, total, coupons, status, loading, error, filter, changePage, changeSize, load } =
  useCouponWallet(session, () => {
    binding?.abort()
    useVisible.value = false
    current.value = null
    orderId.value = ''
  })

function fmt(v?: string) { return v ? v.replace('T', ' ').slice(0, 19) : '-' }
function statusTagType(s: number): 'success' | 'warning' | 'info' {
  if (s === 0) return 'success'
  if (s === 3) return 'warning'
  return 'info'
}
function formatRule(row: UserCoupon): string {
  if (row.type === 2) {
    const fold = Number((Number(row.discountValue) * 10).toFixed(1))
    const cap = row.maxDiscountAmount ? `，封顶¥${row.maxDiscountAmount}` : ''
    return `${fold}折${cap}${row.threshold ? `，满${row.threshold}可用` : ''}`
  }
  return `满${row.threshold ?? 0}减${row.discountValue ?? 0}`
}
function openUse(row: UserCoupon) { current.value = row; orderId.value = ''; useVisible.value = true }
async function submitUse() {
  const owner = session()
  if (!current.value || submitting.value || current.value.userId !== owner.userId || !matchesPurchaseSession(owner)) return
  const oid = orderId.value.trim()
  if (!validOrderId(oid)) { ElMessage.warning('请输入真实待支付订单号'); return }
  if (findPaymentAttempt(owner.userId, oid)) return
  const userCouponId = current.value.id
  submitting.value = true
  const controller = binding = new AbortController()
  try {
    const updated = await applyOrderCoupon(oid, userCouponId, controller.signal, owner)
    if (controller.signal.aborted || !matchesPurchaseSession(owner)) return
    if (isVerifiedBoundOrder(updated, { orderId: oid, userId: owner.userId, userCouponId })) {
      ElMessage.success('已锁定到订单，请前往订单页完成支付')
    } else {
      ElMessage.warning('锁券返回信息与预期不一致，请在原订单核实后再支付。')
    }
  } catch (error) {
    if (controller.signal.aborted) return
    if (!matchesPurchaseSession(owner)) { useVisible.value = false; return }
    const kind = classifyCheckoutFailure(error)
    if (kind === 'auth' || kind === 'business') {
      ElMessage.error(error instanceof RequestFailure ? error.message : '请核对登录状态。')
      return
    }
    ElMessage.warning('请在原订单核实锁券结果，暂勿重复提交。')
  } finally {
    if (binding === controller) submitting.value = false
  }
  useVisible.value = false
  window.location.hash = `#/orders?orderId=${encodeURIComponent(oid)}`
}
onMounted(() => { void load() })
onBeforeUnmount(() => binding?.abort())
</script>

<style scoped>
.link { color: var(--el-color-primary); text-decoration: none; }
.pagination { display: flex; justify-content: flex-end; flex-wrap: wrap; gap: 12px; margin-top: 16px; overflow-x: auto; }
</style>
