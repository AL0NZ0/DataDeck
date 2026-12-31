import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react'
import { api, type Source } from './model'
import { formatTime } from './sync'

type Snapshot = { serverTime: string }
type Options<T> = {
  sources: Source[]
  interval: number | ((data: T) => number)
  onData?: (data: T) => void
}
type Status<T> = {
  data?: T
  stale: boolean
  error: string
}

export function usePolling<T extends Snapshot>(path: string, options: Options<T>) {
  const [status, setStatus] = useState<Status<T>>({ stale: false, error: '' })
  const config = useRef(options)
  useLayoutEffect(() => {
    config.current = options
  })
  const run = useRef<(invalidate: boolean) => Promise<T | undefined>>()
  const manual = useCallback(() => void run.current?.(false), [])
  const latest = useCallback(async () => run.current?.(true), [])
  const reload = useCallback(async () => {
    await latest()
  }, [latest])

  useEffect(() => {
    let stopped = false
    let queued = false
    let retry = 4000
    let next: number | undefined
    let expiry: number | undefined
    let controller: AbortController | undefined
    let flight: Promise<T | undefined> | undefined

    async function read(): Promise<T | undefined> {
      try {
        do {
          queued = false
          const ctrl = (controller = new AbortController())
          const deadline = window.setTimeout(() => ctrl.abort(), 30000)
          try {
            const data = await api<T>(path, undefined, ctrl.signal)
            // A write or connection change during this request invalidates
            // its snapshot, including any completion side effects.
            if (stopped || document.hidden || queued) continue
            ctrl.signal.throwIfAborted()
            if (!data?.serverTime) throw new Error('未返回有效的更新时间')
            const { interval, onData } = config.current
            const delay = typeof interval === 'number' ? interval : interval(data)
            onData?.(data)
            setStatus({ data, stale: false, error: '' })
            retry = 4000
            clearTimeout(expiry)
            expiry = window.setTimeout(() => setStatus((s) => ({ ...s, stale: true })), 15000)
            next = window.setTimeout(refresh, delay)
            return data
          } catch (e) {
            if (stopped || document.hidden || queued) continue
            const reason = ctrl.signal.aborted ? '刷新超时' : (e as Error).message
            retry = Math.min(30000, retry * 2)
            const error = reason + ' · ' + retry / 1000 + ' 秒后自动重试'
            setStatus((s) => ({ ...s, stale: true, error }))
            next = window.setTimeout(refresh, retry)
          } finally {
            clearTimeout(deadline)
            controller = undefined
          }
        } while (queued && !stopped && !document.hidden)
      } finally {
        flight = undefined
      }
    }

    // A manual refresh can reuse a pending read. Mutations and source
    // changes need a newer snapshot and coalesce into one trailing read.
    function refresh(invalidate = false) {
      clearTimeout(next)
      if (stopped || document.hidden) return Promise.resolve(undefined)
      if (flight && invalidate) queued = true
      return (flight ??= read())
    }
    function visibility() {
      if (document.hidden) {
        clearTimeout(next)
        controller?.abort()
      } else void refresh(true)
    }
    run.current = refresh
    document.addEventListener('visibilitychange', visibility)
    return () => {
      stopped = true
      run.current = undefined
      clearTimeout(next)
      clearTimeout(expiry)
      controller?.abort()
      document.removeEventListener('visibilitychange', visibility)
    }
  }, [path])

  useEffect(() => {
    void reload()
  }, [path, options.sources, reload])
  return { ...status, reload, latest, manual }
}

export function PollTime({ data, stale }: Status<Snapshot>) {
  if (!data) return null
  return (
    <time dateTime={data.serverTime} className={stale ? 'error' : undefined} title="服务端时间">
      {stale ? '数据已过期' : '自动刷新'} · 最近更新 {formatTime(data.serverTime)}
    </time>
  )
}
