import {
  Activity,
  AlarmClock,
  Bell,
  CalendarClock,
  CircleAlert,
  Gauge,
  Layers3,
  RotateCw,
  Timer,
} from 'lucide-react'
import { duration } from './model'
import { formatTime, Job, Monitor, retryDelays, Run, Snapshot, SyncPolicy } from './sync'
import { SearchBox } from './ui'
import './monitor.css'

const filters = {
  all: { title: '全部任务', icon: Layers3, match: () => true },
  running: {
    title: '运行中',
    icon: Activity,
    match: (j: Job) => j.running && j.monitor?.stage !== 'retrying',
  },
  retry: { title: '等待重试', icon: RotateCw, match: (j: Job) => j.monitor?.stage === 'retrying' },
  attention: {
    title: '需处理',
    icon: CircleAlert,
    match: (j: Job) =>
      !j.connected ||
      !!j.warning ||
      ['failed', 'interrupted'].includes(j.runs[0]?.status) ||
      ['failed', 'unavailable', 'interrupted'].includes(j.runs[0]?.notification || ''),
  },
  enabled: { title: '已启用定时', icon: CalendarClock, match: (j: Job) => !!j.next },
}
export type MonitorFilter = keyof typeof filters
export function selectJobs(jobs: Job[], filter: MonitorFilter, query: string) {
  const search = query.trim().toLowerCase()
  return jobs.filter(
    (j) =>
      filters[filter].match(j) &&
      (!search || [j.id, j.name, j.sourceName, j.targetName].some((s) => s.toLowerCase().includes(search))),
  )
}

function timeSpan(seconds: number) {
  const s = Math.ceil(seconds)
  if (s < 60) return s + ' 秒'
  const minutes = Math.floor(s / 60)
  if (minutes < 60) return minutes + ' 分 ' + (s % 60) + ' 秒'
  return Math.floor(minutes / 60) + ' 小时 ' + (minutes % 60) + ' 分'
}
function rate(v: number) {
  if (v > 0 && v < 0.1) return '< 0.1 行/秒'
  return v.toLocaleString(undefined, { maximumFractionDigits: 1 }) + ' 行/秒'
}

export function MonitorOverview({
  jobs,
  filter,
  change,
  query,
  search,
}: {
  jobs: Job[]
  filter: MonitorFilter
  change: (next: MonitorFilter) => void
  query: string
  search: (v: string) => void
}) {
  const moving = jobs.filter((j) => j.monitor?.stage === 'copying')
  const speed = moving.reduce((total, j) => total + (j.monitor?.rowsPerSecond || 0), 0)
  return (
    <>
      <div className="sync-card monitor-filters" role="group" aria-label="按任务状态筛选">
        {(Object.keys(filters) as MonitorFilter[]).map((key) => {
          const { title, icon: Icon, match } = filters[key]
          const count = jobs.filter(match).length
          return (
            <button
              key={key}
              className={'metric-' + key}
              aria-pressed={filter === key}
              aria-label={title}
              title={key === 'attention' ? '最近失败、中断、告警异常或连接不可用的任务' : title}
              onClick={() => change(key)}
            >
              <span>
                <Icon size={16} />
                {title}
              </span>
              <strong>{count.toLocaleString()}</strong>
            </button>
          )
        })}
      </div>
      <div className="monitor-tools">
        <h2>{filter === 'all' ? '任务列表' : filters[filter].title}</h2>
        {!!moving.length && (
          <span title="所有传输中任务最近约 10 秒的合计速率">
            <Gauge size={15} />
            总速率 {rate(speed)}
          </span>
        )}
        <div className="grow" />
        <SearchBox label="搜索任务名、ID 或连接名" value={query} change={search} />
      </div>
    </>
  )
}

export function MonitorPolicy({
  value,
  change,
  dingTalk,
}: {
  value: SyncPolicy
  change: (policy: SyncPolicy) => void
  dingTalk: Snapshot['dingTalk']
}) {
  const active = value.maxRetries > 0
  return (
    <div className="monitor-policy">
      <div className="monitor-fields">
        <label className="sync-field">
          自动重试
          <select
            aria-label="自动重试次数"
            value={value.maxRetries}
            onChange={(e) => {
              const delay = value.retryDelay
              change({
                ...value,
                maxRetries: Number(e.target.value),
                retryDelay: Number.isInteger(delay) && delay >= 5 && delay <= 300 ? delay : 10,
              })
            }}
          >
            <option value="0">不重试</option>
            {[1, 2, 3].map((n) => (
              <option key={n} value={n}>
                最多 {n} 次
              </option>
            ))}
          </select>
        </label>
        {active && (
          <label className="sync-field">
            首次间隔（秒）
            <input
              type="number"
              aria-label="首次重试间隔"
              min={5}
              max={300}
              required
              value={value.retryDelay || ''}
              onChange={(e) => change({ ...value, retryDelay: Number(e.target.value) })}
            />
          </label>
        )}
      </div>
      {active && (
        <p>
          {Number.isInteger(value.retryDelay) && value.retryDelay >= 5 && value.retryDelay <= 300
            ? '重试前等待 ' + retryDelays(value).join('、') + ' 秒。仅重试确认未提交的临时故障。'
            : '首次间隔需为 5 到 300 的整数。'}
        </p>
      )}
      <div className="monitor-notify">
        <label>
          <input
            type="checkbox"
            aria-label="钉钉失败告警"
            checked={value.notifyFailure}
            disabled={!dingTalk.configured && !value.notifyFailure}
            onChange={(e) => change({ ...value, notifyFailure: e.target.checked })}
          />
          钉钉失败告警
        </label>
        <span className={dingTalk.configured ? 'success' : ''}>
          {dingTalk.configured ? '已配置' : dingTalk.error ? '配置异常' : '服务端未配置'}
        </span>
      </div>
      {dingTalk.error && <p className="error">{dingTalk.error}</p>}
      {value.notifyFailure && (
        <p>
          {dingTalk.configured
            ? '最终失败或执行记录落盘失败时通知钉钉群。停止执行不告警。'
            : '目前无法投递告警，请核对服务端配置。'}
        </p>
      )}
      <details>
        <summary>钉钉配置说明</summary>
        <p>
          在启动服务前设置环境变量 <code>DATADECK_DINGTALK_WEBHOOK</code>。使用加签或关键词时，分别设置{' '}
          <code>DATADECK_DINGTALK_SECRET</code> 和 <code>DATADECK_DINGTALK_KEYWORD</code>。修改后重启服务。
        </p>
        <p>告警包含任务 ID、失败类别、时间和尝试次数。可在任务列表搜索 ID 定位。</p>
      </details>
    </div>
  )
}

export function ApprovalPolicy({ job, configured }: { job: Job; configured: boolean }) {
  const delays = retryDelays(job)
  if (!delays.length && !job.notifyFailure) return null
  return (
    <div className="approval-policy">
      {!!delays.length && (
        <div>
          <RotateCw size={15} />
          <span>
            授权每轮最多重试 {delays.length} 次，等待 {delays.join('、')}{' '}
            秒。仅重试确认未提交的临时故障，提交状态未知时不重试。
          </span>
        </div>
      )}
      {job.notifyFailure && (
        <div>
          <Bell size={15} />
          <span>
            {configured
              ? '授权最终失败或记录落盘失败时向钉钉群发送任务 ID、失败类别、时间和尝试次数。'
              : '已启用钉钉告警，但服务端配置不可用，无法投递。'}
          </span>
        </div>
      )}
    </div>
  )
}

const stages: Record<Monitor['stage'], string> = {
  preparing: '检查连接与表结构',
  counting: '统计待处理行数',
  clearing: '清理目标数据',
  copying: '传输数据',
  verifying: '校验处理行数',
  committing: '等待提交确认',
  retrying: '等待重试',
}

export function LiveProgress({ job, serverTime }: { job: Job; serverTime: string }) {
  const m = job.monitor
  if (!m || !job.running) return null
  const { stage, total, retryAt, attempt } = m
  const elapsed = timeSpan(m.elapsedMs / 1000)
  if (stage === 'retrying') {
    const seconds = retryAt && (Date.parse(retryAt) - Date.parse(serverTime)) / 1000
    return (
      <div className="monitor-live monitor-wait">
        <div>
          <AlarmClock size={16} />
          <strong>{seconds && seconds > 0 ? timeSpan(seconds) + '后重试' : '准备重试'}</strong>
          <span>
            已尝试 {attempt} / {1 + (job.maxRetries || 0)} 次
          </span>
          <span>已用时 {elapsed}</span>
        </div>
        {m.error && <p>{m.error}</p>}
      </div>
    )
  }
  const known = total != null && total > 0
  const percent = known ? Math.min(100, Math.floor((100 * job.processed) / total)) : undefined
  const count = total == null ? '待统计' : total.toLocaleString() + ' 行'
  const tablePhase = stage === 'copying' || stage === 'verifying'
  return (
    <section className="monitor-live" aria-label="同步进度">
      <div className="monitor-top">
        <strong>{stages[stage]}</strong>
        {m.tableIndex > 0 && (
          <span>
            表 {m.tableIndex} / {job.tables.length}
          </span>
        )}
        {job.current && (
          <code className="ellipsis" title={job.current}>
            {job.current}
          </code>
        )}
        {job.current && tablePhase && (
          <span>
            {m.tableRows.toLocaleString()} / {m.tableTotal.toLocaleString()} 行
          </span>
        )}
        <div className="grow" />
        {job.maxRetries > 0 && <span>第 {attempt} 次尝试</span>}
      </div>
      <div
        className="monitor-bar"
        role="progressbar"
        aria-label="本次尝试已处理行数"
        aria-valuemin={0}
        aria-valuemax={known ? total : undefined}
        aria-valuenow={known ? job.processed : undefined}
        aria-valuetext={stages[stage] + '，已处理 ' + job.processed + ' 行'}
      >
        <div style={{ width: percent === undefined ? undefined : percent + '%' }} />
      </div>
      <div className="monitor-stats">
        <span>
          {percent !== undefined && <strong>{percent}%</strong>}
          {job.processed.toLocaleString()} / {count}
        </span>
        <span title="最近约 10 秒的平均传输速率">
          <Gauge size={14} />
          {stage === 'copying' ? rate(m.rowsPerSecond) : '— 行/秒'}
        </span>
        <span>
          <Timer size={14} />
          预计剩余 {m.etaSeconds != null ? timeSpan(m.etaSeconds) : '—'}
        </span>
        <span>已用时 {elapsed}</span>
      </div>
    </section>
  )
}

const notifications: Record<NonNullable<Run['notification']>, string> = {
  pending: '钉钉投递中',
  sent: '钉钉已发送',
  failed: '钉钉投递失败',
  unavailable: '钉钉未配置',
  interrupted: '钉钉投递中断',
}
export function Delivery({ run }: { run: Run }) {
  const status = run.notification
  if (!status) return null
  const tone = status === 'sent' ? 'success' : status === 'pending' ? '' : 'error'
  return (
    <span className={'monitor-delivery ' + tone}>
      <Bell size={13} />
      {notifications[status]}
      {run.notificationError && ' · ' + run.notificationError}
    </span>
  )
}

export function RunMetrics({ run }: { run: Run }) {
  if (run.status === 'running') return null
  const ms = run.durationMs ?? Date.parse(run.finished) - Date.parse(run.started)
  return (
    <>
      {ms >= 0 && <span>用时 {ms < 60000 ? duration(ms) : timeSpan(ms / 1000)}</span>}
      {run.status === 'success' && run.rowsPerSecond != null && <span>平均 {rate(run.rowsPerSecond)}</span>}
      {run.attempts != null && <span>尝试 {run.attempts} 次</span>}
    </>
  )
}

export function MonitorDetails({ job }: { job: Job }) {
  return (
    <div className="monitor-details">
      <span>
        任务 ID <code>{job.id}</code>
      </span>
      <span>{job.maxRetries ? '重试间隔 ' + retryDelays(job).join('、') + ' 秒' : '不自动重试'}</span>
      <span>钉钉失败告警{job.notifyFailure ? '已开启' : '未开启'}</span>
    </div>
  )
}

export function AttemptFailures({ run }: { run: Run }) {
  if (!run.failures?.length) return null
  return (
    <ul className="monitor-failures">
      {run.failures.map((f) => (
        <li key={f.attempt}>
          第 {f.attempt} 次尝试 · {formatTime(f.at)} · {f.error}
        </li>
      ))}
    </ul>
  )
}
