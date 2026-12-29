import { DeliveryHealth, type NoticeStats } from './DeliveryHealth'
import { useEffect, useState } from 'react'
import { Activity, ChevronDown } from 'lucide-react'
import { api } from './model'
import './PlatformHealth.css'
import { ConnectionPools } from './ConnectionPools'

type Health = {
  load: { queries: number; queryLimit: number; exports: number; exportLimit: number; rejected: number }
  ready: boolean
  issues: string[]
  checked: string
  uptimeSeconds: number
  queue?: NoticeStats
  pending: number | null
  retrying: number | null
  tasks: { name: string; enabled: number; active: number; unavailable?: boolean }[]
}
export function PlatformHealth() {
  return (
    <>
      <PlatformStatus />
      <ConnectionPools />
    </>
  )
}

function PlatformStatus() {
  const [data, set] = useState<Health | null>()
  useEffect(() => {
    const ctrl = new AbortController()
    api<Health>('platform/status', undefined, ctrl.signal)
      .then((v) => {
        if (!ctrl.signal.aborted) set(v)
      })
      .catch(() => {
        if (!ctrl.signal.aborted) set(null)
      })
    return () => ctrl.abort()
  }, [])
  if (!data)
    return (
      <p className="platform-health" role="status">
        {data === null ? '平台状态读取失败，请刷新重试' : '正在检查平台状态…'}
      </p>
    )
  const issue = !data.ready || !!data.issues.length
  const minutes = Math.floor(data.uptimeSeconds / 60)
  return (
    <details className="platform-health" open={issue}>
      <summary>
        <Activity size={16} />
        <strong className={issue ? 'warn' : ''}>
          {!data.ready ? '平台未就绪' : issue ? '平台就绪，有运行提示' : '平台就绪'}
        </strong>
        <span>
          已运行{' '}
          {minutes < 1
            ? '不足 1 分钟'
            : minutes < 60
              ? minutes + ' 分钟'
              : Math.floor(minutes / 60) + ' 小时 ' + (minutes % 60) + ' 分钟'}
        </span>
        <span>
          待投递 {data.pending ?? '—'} · 其中待补发 {data.retrying ?? '—'}
        </span>
        <span className="platform-toggle">
          后台任务 <ChevronDown size={14} />
        </span>
      </summary>
      {data.issues.map((i) => (
        <p key={i} className="warn">
          {i}
        </p>
      ))}
      <p>
        查询并发 {data.load.queries}/{data.load.queryLimit} · 导出并发 {data.load.exports}/
        {data.load.exportLimit} · 启动后累计限流 {data.load.rejected} 次
      </p>
      {data.queue && (
        <p className={data.queue.rejected ? 'warn' : ''}>
          通知队列 {data.pending}/{data.queue.capacity} · 在途 {data.queue.inFlight} · 启动后累计拒绝{' '}
          {data.queue.rejected} 条
        </p>
      )}
      {data.queue && <DeliveryHealth queue={data.queue} />}
      <div className="platform-tasks">
        {data.tasks.map((t) => (
          <div key={t.name}>
            <b>{t.name}</b>
            {t.unavailable ? (
              '状态读取繁忙'
            ) : (
              <span>
                运行 {t.active} · 启用 {t.enabled}
              </span>
            )}
          </div>
        ))}
      </div>
      <p>
        本地存储检查于 {new Date(data.checked).toLocaleTimeString('zh-CN', { hour12: false })}
        。运行数含手动任务，启用数按计划或规则统计。告警采样按连接合并。
      </p>
    </details>
  )
}
