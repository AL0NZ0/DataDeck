import { useEffect, useState } from 'react'
import { ArrowUpRight, CalendarDays, Clock, RefreshCw, TriangleAlert } from 'lucide-react'
import { api } from './model'
import { formatTime, scheduleLabel, type Schedule } from './sync'
import { SearchBox } from './ui'
import { ScheduleForecast } from './ScheduleCenterForecast'
import './ScheduleCenter.css'

const kinds = {
  sync: '数据同步',
  backup: '定时备份',
  inspection: '每日巡检',
  automation: '自动化',
  changes: '预约工单',
}
const statuses = {
  enabled: '待执行',
  running: '运行中',
  paused: '已暂停',
  unavailable: '不可用',
  review: '待核实',
}
type TaskRef = { kind: keyof typeof kinds; id: string }
type Forecast = {
  durationMs: number
  samples: number
  starts: number[]
  overlaps?: Record<number, { peer: TaskRef; start: string; end: string }>
}
type Task = TaskRef & {
  forecast?: Forecast
  name: string
  sourceName: string
  targetName?: string
  schedule: Schedule | { type: 'once' }
  status: keyof typeof statuses
  next?: string
  conflict?: TaskRef
}
type Snapshot = {
  serverTime: string
  windowMinutes: number
  tasks: Task[]
  hours: string[]
  limited?: boolean
}
type OpenTask = (page: TaskRef['kind'], id: string) => void

const estimate = (ms: number) =>
  ms < 1000 ? ms + ' 毫秒' : ms < 60000 ? Math.ceil(ms / 1000) + ' 秒' : +(ms / 60000).toFixed(1) + ' 分钟'
const overlapTime = (s: string) =>
  s.slice(5, 10) + ' ' + s.slice(11, 19) + (s[19] === '.' ? s.slice(19).split(/[+Z-]/)[0].slice(0, 4) : '')
const taskKey = (task: TaskRef) => task.kind + '/' + task.id
const displayName = (task: Task) =>
  task.kind === 'backup' || task.kind === 'changes' || task.kind === 'inspection'
    ? task.sourceName
    : task.name

export default function ScheduleCenter({ open }: { open: OpenTask }) {
  const [report, setReport] = useState<Snapshot | null>()
  const [hour, selectHour] = useState<number | null>(null)
  const [stamp, refresh] = useState(0)
  const [query, search] = useState('')
  const [kind, choose] = useState('')
  const [status, filter] = useState('')
  useEffect(() => {
    const controller = new AbortController()
    setReport(undefined)
    selectHour(null)
    api<Snapshot>('schedules', undefined, controller.signal)
      .then((data) => {
        if (!controller.signal.aborted) setReport(data)
      })
      .catch(() => {
        if (!controller.signal.aborted) setReport(null)
      })
    return () => controller.abort()
  }, [stamp])
  const tasks = report?.tasks ?? []
  const byID = new Map(tasks.map((task) => [taskKey(task), task]))
  const term = query.trim().toLowerCase()
  const filtered = tasks.filter(
    (task) =>
      (!kind || task.kind === kind) &&
      (!status ||
        (status === 'conflict'
          ? task.conflict
          : status === 'overlap'
            ? task.forecast?.overlaps
            : task.status === status)) &&
      [task.id, task.name, task.sourceName, task.targetName].some((value) =>
        value?.toLowerCase().includes(term),
      ),
  )
  const visible =
    hour === null
      ? filtered
      : filtered.filter(
          ({ forecast: f }) => f && (f.overlaps?.[hour] || (status !== 'overlap' && f.starts[hour])),
        )
  const conflicts = tasks.filter((task) => task.conflict).length
  return (
    <main className="page schedule-center">
      <div className="page-inner">
        <header className="page-title">
          <div>
            <h1>调度总览</h1>
            <p>只读查看各类任务的下一次计划。调整时间、审批和执行请进入原任务。</p>
          </div>
          <button className="outline" disabled={report === undefined} onClick={() => refresh((n) => n + 1)}>
            <RefreshCw size={15} />
            刷新调度
          </button>
        </header>
        {report === undefined ? (
          <p role="status">正在读取调度…</p>
        ) : report === null ? (
          <p role="alert">调度读取失败，请刷新重试。</p>
        ) : (
          <>
            <section className="schedule-summary" aria-label="调度统计">
              <div>
                <CalendarDays size={17} />共 {tasks.length} 项
              </div>
              <div>
                <Clock size={17} />
                {tasks.filter((t) => t.next).length} 项待执行
              </div>
              <button
                className="plain"
                aria-pressed={status === 'conflict'}
                onClick={() => filter(status === 'conflict' ? '' : 'conflict')}
              >
                <TriangleAlert size={16} />
                {conflicts} 项可能冲突
              </button>
              <span>服务器时间 {formatTime(report.serverTime)}</span>
            </section>
            <p className="schedule-scope">
              同一数据库端点上，两项待执行任务的下次启动时间相差不超过 {report.windowMinutes}{' '}
              分钟即提示可能冲突。下方时间轴另按预计耗时判断重叠，同步和自动化比对均检查两端。
            </p>
            <div className="schedule-filters">
              <SearchBox label="搜索任务、连接或 ID" value={query} change={search} />
              <select aria-label="调度类型" value={kind} onChange={(e) => choose(e.target.value)}>
                <option value="">全部类型</option>
                {Object.entries(kinds).map(([key, label]) => (
                  <option key={key} value={key}>
                    {label}
                  </option>
                ))}
              </select>
              <select aria-label="调度状态" value={status} onChange={(e) => filter(e.target.value)}>
                <option value="">全部状态</option>
                <option value="conflict">可能冲突</option>
                <option value="overlap">24 小时内重叠</option>
                {Object.entries(statuses).map(([key, label]) => (
                  <option key={key} value={key}>
                    {label}
                  </option>
                ))}
              </select>
              {(query || status || kind || hour !== null) && (
                <button
                  className="plain"
                  onClick={() => {
                    search('')
                    selectHour(null)
                    choose('')
                    filter('')
                  }}
                >
                  清除筛选
                </button>
              )}
            </div>
            {report.hours && tasks.some((t) => t.forecast) && (
              <ScheduleForecast
                hours={report.hours}
                limited={report.limited}
                selected={hour}
                select={selectHour}
                forecasts={filtered.flatMap((t) => (t.forecast ? [t.forecast] : []))}
              />
            )}
            <section aria-label="计划任务" className="list">
              {visible.length === 0 && (
                <div className="record">{tasks.length ? '没有匹配的调度' : '暂无定时任务或预约工单'}</div>
              )}
              {visible.map((task) => {
                const f = task.forecast
                const overlap =
                  f?.overlaps && (hour === null ? Object.values(f.overlaps)[0] : f.overlaps[hour])
                const other = overlap && byID.get(taskKey(overlap.peer))
                const peer = task.conflict && byID.get(taskKey(task.conflict))
                return (
                  <article key={taskKey(task)} className="record schedule-row">
                    <div className="schedule-identity">
                      <small>
                        {kinds[task.kind]} · {task.id}
                      </small>
                      <strong>{displayName(task)}</strong>
                      {(task.kind === 'sync' || task.kind === 'automation') && (
                        <span>
                          {task.sourceName}
                          {task.targetName && ' → ' + task.targetName}
                        </span>
                      )}
                    </div>
                    <div className="schedule-time">
                      <small>
                        {task.schedule.type === 'once' ? '单次执行' : scheduleLabel(task.schedule)}
                      </small>
                      <span>{task.next ? formatTime(task.next) : '—'}</span>
                      {f && (
                        <small>
                          {f.samples === 0
                            ? '默认估算'
                            : f.samples === 1
                              ? '历史 1 次'
                              : 'P90 · ' + f.samples + ' 次'}{' '}
                          · {estimate(f.durationMs)}
                        </small>
                      )}
                    </div>
                    <div className="schedule-status">
                      <span data-state={task.status}>{statuses[task.status]}</span>
                      {overlap && other && (
                        <button className="plain" onClick={() => open(other.kind, other.id)}>
                          预计重叠 · {kinds[other.kind]} {displayName(other)}
                          <br />
                          {overlapTime(overlap.start)} 至 {overlapTime(overlap.end)}
                        </button>
                      )}
                      {peer?.next && (
                        <button className="plain" onClick={() => open(peer.kind, peer.id)}>
                          可能冲突 · {kinds[peer.kind]} {displayName(peer)} · {formatTime(peer.next)}
                        </button>
                      )}
                    </div>
                    <button className="outline" onClick={() => open(task.kind, task.id)}>
                      查看原任务 <ArrowUpRight size={14} />
                    </button>
                  </article>
                )
              })}
            </section>
            <p>
              巡检仅列出已启用项，预约工单仅列出尚未结束项，纯手动任务不在此列。请到原任务核实同步结果或检查连接、存储和审批状态。
            </p>
          </>
        )}
      </div>
    </main>
  )
}
