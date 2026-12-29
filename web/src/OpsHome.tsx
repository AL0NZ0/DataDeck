import { useEffect, useState } from 'react'
import {
  Archive,
  ArrowRightLeft,
  ArrowUpRight,
  Bell,
  ChevronRight,
  ClipboardCheck,
  RefreshCw,
  Timer,
} from 'lucide-react'
import { api, type Source } from './model'
import type { Alerts } from './AlertForm'
import type { Snapshot } from './sync'
import type { BackupState } from './BackupPage'
import type { Order } from './Changes'
import {
  alertSummary,
  backupSummary,
  changeSummary,
  slowSummary,
  syncSummary,
  type Summary,
} from './OpsHome.data'
import { PlatformHealth } from './PlatformHealth'
import './OpsHome.css'

const panels = [
  {
    page: 'alerts',
    title: '异常实例',
    unit: '个实例',
    icon: Bell,
    hint: '按连接去重，逐条列出正在触发的规则',
  },
  {
    page: 'live',
    title: '慢查询',
    unit: '个指纹',
    icon: Timer,
    hint: '近 24 小时按实例统计，指纹平均耗时 ≥ 1 秒',
  },
  { page: 'sync', title: '同步失败', unit: '个任务', icon: ArrowRightLeft, hint: '最近一次执行失败或中断' },
  {
    page: 'backup',
    title: '备份过期',
    unit: '个计划',
    icon: Archive,
    hint: '每日计划的最新已核验归档超过 24 小时',
  },
  {
    page: 'changes',
    title: '待处理工单',
    unit: '张工单',
    icon: ClipboardCheck,
    hint: '待审批、待执行或结果待核实',
  },
] as const
type Destination = (typeof panels)[number]['page']
type Props = { sources: Source[]; open: (page: Destination, id?: string) => void }
type Readings = Partial<Record<Destination, Summary | null>>

export function OpsHome({ sources, open }: Props) {
  const [readings, setReadings] = useState<Readings>({})
  const [stamp, refresh] = useState(0)
  const [at, setAt] = useState('')
  useEffect(() => {
    const ctrl = new AbortController()
    const read = async (page: Destination, request: Promise<Summary>) => {
      const result = await request.catch(() => null)
      if (!ctrl.signal.aborted) setReadings((old) => ({ ...old, [page]: result }))
    }
    setReadings({})
    setAt(new Date().toLocaleTimeString('zh-CN', { hour12: false }))
    void read('alerts', api<Alerts>('alerts', undefined, ctrl.signal).then(alertSummary))
    void read('sync', api<Snapshot>('sync', undefined, ctrl.signal).then(syncSummary))
    void read('backup', api<BackupState>('backups', undefined, ctrl.signal).then(backupSummary))
    void read('changes', api<{ orders: Order[] }>('changes', undefined, ctrl.signal).then(changeSummary))
    void read('live', slowSummary(sources, ctrl.signal))
    return () => ctrl.abort()
  }, [sources, stamp])
  const busy = panels.some(({ page }) => readings[page] === undefined)
  const slowSource =
    sources.find((s) => s.kind === 'mysql' || s.kind === 'postgres') ??
    sources.find((s) => s.kind === 'sqlite')
  return (
    <main className="page ops-home">
      <div className="page-inner">
        <header className="page-title">
          <div>
            <h1>运维首页</h1>
            <p>
              {sources.length} 个在线连接 · {at} {busy ? '读取中' : '读取'} · 手动刷新
            </p>
          </div>
          <button className="outline" onClick={() => refresh((n) => n + 1)}>
            <RefreshCw size={15} className={busy ? 'spin' : ''} />
            刷新概览
          </button>
        </header>
        <PlatformHealth key={stamp} />
        <div className="ops-grid">
          {panels.map(({ page, title, unit, icon: Icon, hint }) => {
            const result = readings[page]
            const demo = page === 'live' && slowSource?.kind === 'sqlite'
            const id = page === 'live' ? slowSource?.id : page === 'backup' ? '' : undefined
            return (
              <section className="ops-card" key={page} aria-label={title} aria-busy={result === undefined}>
                <div className="ops-head">
                  <Icon size={18} />
                  <h2>{title}</h2>
                  <button className="plain" aria-label={'查看全部' + title} onClick={() => open(page, id)}>
                    查看全部 <ArrowUpRight size={14} />
                  </button>
                </div>
                <div className="ops-metric">
                  <strong className={result?.count ? 'ops-active' : ''}>{result?.count ?? '—'}</strong>
                  {demo ? '条示例摘要' : unit}
                </div>
                <p>{demo ? '近 24 小时 SQLite 示例总耗时前 100 项，平均 ≥ 1 秒' : hint}</p>
                {result === undefined ? (
                  <p role="status">正在读取…</p>
                ) : result === null ? (
                  <p className="ops-warning" role="alert">
                    读取失败，请刷新概览或进入详情核实。
                  </p>
                ) : (
                  <>
                    {result.note && <p className="ops-warning">{result.note}</p>}
                    {result.items.length ? (
                      <div className="ops-list">
                        {result.items.slice(0, 3).map((item) => (
                          <button key={item.id} onClick={() => open(page, item.id)}>
                            <span>
                              <b>{item.name}</b>
                              <small>{item.detail}</small>
                            </span>
                            <em>{item.status}</em>
                            <ChevronRight size={15} />
                          </button>
                        ))}
                        {result.items.length > 3 && (
                          <button className="ops-more" onClick={() => open(page, id)}>
                            其余 {result.items.length - 3} 项请在详情查看
                          </button>
                        )}
                      </div>
                    ) : (
                      <div className="ops-empty">{result.empty}</div>
                    )}
                  </>
                )}
              </section>
            )
          })}
        </div>
        <p className="ops-help">
          慢查询统计 MySQL、PostgreSQL
          历史采样中符合阈值的全部指纹，平均耗时按调用次数加权。未连接这两类实例时单独展示 SQLite 示例。
          备份按启用计划统计，仅计入本地或远端 SHA-256 核验通过的归档。文件核验不能代替恢复演练。
        </p>
      </div>
    </main>
  )
}
