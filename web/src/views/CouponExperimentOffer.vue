<template>
  <div ref="surface">
    <slot />
    <div v-if="offer" ref="promotion">
      <CouponClaimAction :template-id="offer.template.id" :offer-name="offer.template.name"
        :session="offer.session" :eligible="offer.eligible" @delivered="emit('delivered')" />
    </div>
  </div>
</template>

<script setup lang="ts">
import { nextTick, onBeforeUnmount, onMounted, ref, shallowRef, watch } from 'vue'
import { getTemplate } from '@/api'
import CouponClaimAction from './CouponClaimAction.vue'
import { isPurchaseSessionStorageKey, matchesPurchaseSession, request, type PurchaseSession } from '@/api/request'
import { useAuthStore } from '@/stores/auth'
import type { CouponTemplate } from '@/types'

interface Assignment {
  experimentId: string
  treatment: boolean
  templateId?: string
}

const auth = useAuthStore()
const emit = defineEmits<{ delivered: [] }>()
const surface = ref<HTMLElement | null>(null)
const promotion = ref<HTMLElement | null>(null)
const offer = shallowRef<{ template: CouponTemplate; session: PurchaseSession; eligible: () => boolean } | null>(null)

interface Visit {
  session: PurchaseSession
  controller: AbortController
  assignment?: Assignment
  observer?: IntersectionObserver
  inView: boolean
  pending: boolean
  recorded: boolean
}

let active: Visit | undefined
let stopWatching: (() => void) | undefined

function clearVisit() {
  const old = active
  active = undefined
  old?.controller.abort()
  old?.observer?.disconnect()
  offer.value = null
}

function current(visit: Visit) {
  if (active !== visit) return false
  if (auth.role === 'USER' && auth.userId === visit.session.userId && auth.token === visit.session.token
    && matchesPurchaseSession(visit.session)) return true
  clearVisit()
  return false
}

async function exposure() {
  const visit = active
  if (!visit || !current(visit) || !visit.assignment || !visit.inView || document.visibilityState !== 'visible'
    || visit.pending || visit.recorded) return
  visit.pending = true
  try {
    await request({ url: `/api/orders/experiments/${visit.assignment.experimentId}/exposure`, method: 'put',
      signal: visit.controller.signal, purchaseSession: visit.session })
    if (current(visit)) {
      visit.recorded = true
      visit.observer?.disconnect()
    }
  } catch {
    current(visit)
  } finally {
    visit.pending = false
  }
}

async function load() {
  clearVisit()
  const session = { userId: auth.userId, token: auth.token }
  if (auth.role !== 'USER' || !matchesPurchaseSession(session)) return
  const visit: Visit = { session, controller: new AbortController(), inView: false, pending: false, recorded: false }
  active = visit
  try {
    const assignment = await request<Assignment | undefined>({ url: '/api/orders/experiments/assignment', method: 'post',
      signal: visit.controller.signal, purchaseSession: session })
    if (!current(visit) || !assignment) return
    visit.assignment = assignment
    if (assignment.treatment) {
      if (!assignment.templateId) return
      const template = await getTemplate(assignment.templateId, visit.controller.signal, session)
      if (!current(visit) || !template || template.id !== assignment.templateId || template.status !== 1) return
      const eligible = () => active === visit && visit.assignment?.treatment === true
        && auth.role === 'USER' && auth.userId === session.userId && auth.token === session.token
      offer.value = { template, session, eligible }
    }
    await nextTick()
    const target = assignment.treatment ? promotion.value : surface.value
    if (!target || !current(visit)) return
    visit.observer = new IntersectionObserver(entries => {
      if (!current(visit)) return
      visit.inView = entries.some(entry => entry.isIntersecting)
      void exposure()
    })
    visit.observer.observe(target)
  } catch {
    if (active === visit) clearVisit()
  }
}

function sessionChanged(event: StorageEvent) {
  if (active && isPurchaseSessionStorageKey(event.key)) current(active)
}

onMounted(() => {
  window.addEventListener('storage', sessionChanged)
  document.addEventListener('visibilitychange', exposure)
  stopWatching = watch(() => [auth.userId, auth.token, auth.role], load, { immediate: true })
})

onBeforeUnmount(() => {
  stopWatching?.()
  clearVisit()
  window.removeEventListener('storage', sessionChanged)
  document.removeEventListener('visibilitychange', exposure)
})
</script>
