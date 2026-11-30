import axios, { type AxiosInstance, type AxiosResponse } from 'axios'
import { ElMessage } from 'element-plus'
import type { R } from '@/types'

export type PurchaseSession = { userId: string; token: string }
type RequestConfig = Parameters<AxiosInstance['request']>[0] & { suppressErrorToast?: boolean; purchaseSession?: PurchaseSession }

export class RequestFailure extends Error {
  constructor(message: string, readonly status?: number, readonly code?: number, readonly retryAfter?: string,
    readonly hasFallbackService = false, readonly rateLimitRemaining?: string) {
    super(message)
    this.name = 'RequestFailure'
  }
}

const TOKEN_KEY = 'mall_admin_token'
const USER_KEY = 'mall_admin_uid'

export class PurchaseSessionChanged extends Error {
  constructor() { super('登录状态已变更，请刷新页面后继续。') }
}

export function matchesPurchaseSession(session: PurchaseSession) {
  try {
    return !!session.userId && !!session.token && getToken() === session.token && localStorage.getItem(USER_KEY) === session.userId
  } catch { return false }
}

export function isPurchaseSessionStorageKey(key: string | null) {
  return key === null || key === TOKEN_KEY || key === USER_KEY
}

function checkedPurchaseSession(config?: RequestConfig) {
  const session = config?.purchaseSession
  if (session && !matchesPurchaseSession(session)) throw new PurchaseSessionChanged()
  return session
}

export function getToken(): string {
  return localStorage.getItem(TOKEN_KEY) || ''
}
export function setToken(token: string): void {
  localStorage.setItem(TOKEN_KEY, token)
}
export function clearToken(): void {
  localStorage.removeItem(TOKEN_KEY)
}

const http: AxiosInstance = axios.create({
  baseURL: '',
  timeout: 15000,
})

http.interceptors.request.use((config) => {
  const token = checkedPurchaseSession(config)?.token ?? getToken()
  if (token) config.headers.Authorization = `Bearer ${token}`
  return config
})

http.interceptors.response.use(
  (response: AxiosResponse<R<unknown>>) => {
    checkedPurchaseSession(response.config)
    const body = response.data
    // 网关/服务错误通常是非 2xx，走 error 分支；业务码非 0 在这里统一提示
    if (body && typeof body === 'object' && 'code' in body && body.code !== 0) {
      const message = body.message || '请求失败'
      if (!(response.config as RequestConfig).suppressErrorToast && !response.config.signal?.aborted) ElMessage.error(message)
      return Promise.reject(new RequestFailure(message, response.status, body.code))
    }
    return response
  },
  (error) => {
    if (error instanceof PurchaseSessionChanged) return Promise.reject(error)
    if (axios.isCancel(error) || error?.config?.signal?.aborted) return Promise.reject(error)
    checkedPurchaseSession(error?.config)
    const status = error?.response?.status
    const body = error?.response?.data
    const msg = body?.message || error?.message || '网络异常'
    const headers = error?.response?.headers
    const hasFallbackService = body != null && typeof body === 'object' && 'service' in body
    if (status === 401) {
      const token = getToken()
      const sent = error?.config?.headers?.Authorization
      if (sent === (token ? 'Bearer ' + token : undefined)) {
        clearToken()
        ElMessage.warning('登录已失效，请重新登录')
        setTimeout(() => { if (!getToken()) window.location.hash = '#/login' }, 400)
      }
    } else if (!error?.config?.suppressErrorToast) {
      ElMessage.error(msg)
    }
    return Promise.reject(new RequestFailure(msg, status, body?.code, headers?.['retry-after'], hasFallbackService,
      headers?.['x-ratelimit-remaining']))
  },
)

/** 取出业务 data */
export async function request<T>(config: RequestConfig): Promise<T> {
  const res = await http.request<R<T>>(config)
  return res.data.data
}

export default http
