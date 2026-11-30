<template>
  <div ref="surface">
    <slot />
    <div v-if="offer" ref="promotion">
      <el-button link type="primary" :loading="claiming" @click="claim">领取推荐券 · {{ offer.name }}</el-button>
    </div>
  </div>
</template>

<script setup lang="ts">
import { nextTick, onMounted, onUnmounted, ref } from 'vue'
import { ElMessage } from 'element-plus'
import { claimCoupon, getTemplate } from '@/api'
import { request } from '@/api/request'
import { useAuthStore } from '@/stores/auth'
import type { CouponTemplate } from '@/types'

interface Assignment {
  experimentId: string
  treatment: boolean
  templateId?: string
}

const auth = useAuthStore()
const surface = ref<HTMLElement | null>(null)
const promotion = ref<HTMLElement | null>(null)
const offer = ref<CouponTemplate | null>(null)
const claiming = ref(false)
let assignment: Assignment | undefined
let observer: IntersectionObserver | undefined
let inView = false
let pending = false
let recorded = false
let disposed = false

async function exposure() {
  if (!assignment || !inView || document.visibilityState !== 'visible' || pending || recorded || disposed) return
  pending = true
  try {
    await request({ url: `/api/orders/experiments/${assignment.experimentId}/exposure`, method: 'put' })
    recorded = true
    observer?.disconnect()
  } catch {
    recorded = false
  } finally {
    pending = false
  }
}

async function claim() {
  if (!offer.value || claiming.value) return
  claiming.value = true
  try {
    await claimCoupon(offer.value.id)
    ElMessage.success('领券申请已提交，可刷新查看到账情况')
  } finally {
    claiming.value = false
  }
}

onMounted(async () => {
  if (auth.role !== 'USER') return
  try {
    assignment = await request<Assignment | undefined>({ url: '/api/orders/experiments/assignment', method: 'post' })
    if (!assignment || disposed) return
    if (assignment.treatment) {
      if (!assignment.templateId) return
      const template = await getTemplate(assignment.templateId)
      if (!template || disposed || template.status !== 1) return
      offer.value = template
    }
    await nextTick()
    const target = assignment.treatment ? promotion.value : surface.value
    if (!target || disposed) return
    observer = new IntersectionObserver(entries => {
      inView = entries.some(entry => entry.isIntersecting)
      void exposure()
    })
    observer.observe(target)
    document.addEventListener('visibilitychange', exposure)
  } catch {
    offer.value = null
  }
})

onUnmounted(() => {
  disposed = true
  observer?.disconnect()
  document.removeEventListener('visibilitychange', exposure)
})
</script>
