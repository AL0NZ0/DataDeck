import { useEffect, useState } from 'react'
import { ChevronDown, Network } from 'lucide-react'
import { api, duration, engines, type Kind } from './model'
import './ConnectionPools.css'

type Pool = {
  name: string
  kind: Kind
  role: 'main' | 'writer'
  supported: boolean
  open: number
  idle: number
  inUse: number
  limit: number
  base: number
  waitCount: number
  waitMs: number
  closed: number
  pressure: boolean
  pressureSeconds: number
  sustained: boolean
}
type Snapshot = { sampledAt: string; pools: Pool[] }

export function ConnectionPools() {
  const [panel, setPanel] = useState<HTMLDetailsElement | null>(null)
  return (
    <details
      className="platform-health connection-pools"
      onToggle={(e) => setPanel(e.currentTarget.open ? e.currentTarget : null)}
    >
      <summary>
        <Network size={16} />
        <strong>连接池</strong>
        <span>客户端统计 · 展开后每 5 秒刷新</span>
        <span className="platform-toggle">
          占用与等待 <ChevronDown size={14} />
        </span>
      </summary>
      {panel && <PoolSamples panel={panel} />}
    </details>
  )
}

function PoolSamples({ panel }: { panel: HTMLDetailsElement }) {
  const [sample, setSample] = useState<Snapshot | null>()
  useEffect(() => {
    let active: AbortController | undefined
    let timer: number | undefined
    async function refresh() {
      // Native details changes state before the queued toggle event fires.
      if (!panel.isConnected || !panel.open || document.hidden) return
      // Retire a stalled sample before the next tick. Never render a late response.
      if (active) {
        active.abort()
        setSample(null)
      }
      const request = new AbortController()
      active = request
      try {
        const data = await api<Snapshot>('platform/pools', undefined, request.signal)
        if (!request.signal.aborted)
          setSample(Array.isArray(data.pools) && Number.isFinite(Date.parse(data.sampledAt)) ? data : null)
      } catch {
        if (!request.signal.aborted) setSample(null)
      } finally {
        if (active === request) active = undefined
      }
    }
    function stop() {
      window.clearInterval(timer)
      active?.abort()
      active = undefined
    }
    function visibility() {
      stop()
      setSample(undefined)
      if (!document.hidden) {
        void refresh()
        timer = window.setInterval(refresh, 5000)
      }
    }
    visibility()
    document.addEventListener('visibilitychange', visibility)
    return () => {
      stop()
      document.removeEventListener('visibilitychange', visibility)
    }
  }, [panel])
  if (!sample)
    return (
      <p role="status" className={sample === null ? 'warn' : ''}>
        {sample === null ? '连接池统计读取失败，5 秒后自动重试' : '正在读取连接池统计…'}
      </p>
    )
  if (!sample.pools.length) return <p role="status">暂无连接池样本</p>
  return (
    <>
      <p>
        采样于 {new Date(sample.sampledAt).toLocaleTimeString('zh-CN', { hour12: false })}
        。在用连接达到上限或 Redis 基准的 80% 时提示高占用。连续采样满 60
        秒提示持续高占用，不能据此判定连接泄漏。
      </p>
      <ul className="pool-list">
        {sample.pools.map((pool, i) => (
          <li key={i}>
            <div className="pool-source">
              <b>{pool.name}</b>
              <span>
                {engines[pool.kind] ?? pool.kind} · {pool.role === 'writer' ? '写入池' : '主池'}
              </span>
            </div>
            {pool.supported ? <PoolMetrics pool={pool} /> : <span>此驱动暂不提供连接池统计</span>}
          </li>
        ))}
      </ul>
      <p>等待与回收按本次连接累计。回收包括 SQL 空闲及生命周期到期的连接，Redis 统计失效连接。</p>
    </>
  )
}

function PoolMetrics({ pool }: { pool: Pool }) {
  const capacity = pool.limit || pool.base
  const percent = capacity ? Math.floor((pool.inUse * 1000) / capacity) / 10 : null
  return (
    <>
      <div>
        <b>在用 {pool.inUse}</b>
        <span>
          已打开 {pool.open} · 空闲 {pool.idle}
        </span>
      </div>
      <div>
        <b>{pool.limit ? '上限 ' + pool.limit : '无硬上限'}</b>
        {pool.base > 0 && <span>基准 {pool.base}</span>}
      </div>
      <div className={pool.sustained ? 'warn' : pool.pressure ? 'pool-pressure' : ''}>
        {percent === null ? (
          '无占用率参考值'
        ) : (
          <>
            <b>占用 {percent}%</b>
            <div className="pool-meter" aria-hidden="true">
              <i style={{ width: Math.min(100, percent) + '%' }} />
            </div>
            {pool.pressure && (
              <span>
                {pool.sustained ? '持续高占用' : '高占用'} · {pool.pressureSeconds} 秒
              </span>
            )}
          </>
        )}
      </div>
      <div>
        <b>累计等待 {pool.waitCount} 次</b>
        <span>共 {duration(pool.waitMs)}</span>
      </div>
      <div>累计回收 {pool.closed}</div>
    </>
  )
}
