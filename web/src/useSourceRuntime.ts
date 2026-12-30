import { useEffect, useRef, useState } from 'react'
import { api, type Source } from './model'

// A connection id belongs to one live connection, even when the same profile
// is reconnected. Never move an open draft to a replacement id automatically.
export function useSourceRuntime(page: string, onLost: (removed: Map<string, Source>) => void) {
  const [sources, setSources] = useState<Source[]>([])
  const online = useRef(sources)
  const isOnline = (id: string) => online.current.some((s) => s.id === id)
  function publish(next: Source[]) {
    const prev = online.current
    if (JSON.stringify(prev) === JSON.stringify(next)) return
    const remaining = new Set(next.map((s) => s.id))
    const removed = new Map(prev.filter((s) => !remaining.has(s.id)).map((s) => [s.id, s]))
    online.current = next
    if (removed.size) onLost(removed)
    setSources(next)
  }
  function appendSource(s: Source) {
    if (!isOnline(s.id)) publish([...online.current, s])
  }
  function forgetSource(id: string) {
    publish(online.current.filter((s) => s.id !== id))
  }

  useEffect(() => {
    if (!sources.length) return
    let timer: number | undefined
    let request: AbortController | undefined
    async function syncRuntime() {
      clearTimeout(timer)
      request?.abort()
      const ctrl = new AbortController()
      request = ctrl
      let delay = 15000
      try {
        const state = await api<{ pending: boolean; sources: Source[] }>(
          'profiles/runtime',
          undefined,
          ctrl.signal,
        )
        // A local connect/disconnect invalidates an earlier response before
        // React has even run the effect cleanup.
        if (ctrl.signal.aborted || online.current !== sources) return
        if (state.pending) delay = 1200
        publish(state.sources)
      } catch {
        // Keep the last authoritative snapshot through transient failures.
      } finally {
        if (!ctrl.signal.aborted && !document.hidden && online.current === sources)
          timer = window.setTimeout(syncRuntime, delay)
      }
    }
    const resume = () => {
      if (!document.hidden) void syncRuntime()
      else clearTimeout(timer)
    }
    void syncRuntime()
    window.addEventListener('focus', resume)
    document.addEventListener('visibilitychange', resume)
    return () => {
      request?.abort()
      clearTimeout(timer)
      window.removeEventListener('focus', resume)
      document.removeEventListener('visibilitychange', resume)
    }
  }, [page, sources])
  return { sources, publish, isOnline, appendSource, forgetSource }
}
