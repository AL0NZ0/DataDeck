import { supports, canCompareFrom, canCompareTo } from './capabilities'
import { useEffect, useState, useCallback, useRef } from 'react'
import {
  Activity,
  ArrowRight,
  CalendarClock,
  ClipboardList,
  FileCode2,
  Network,
  Pause,
  Play,
  Plus,
  RefreshCw,
  Scale,
  Square,
  Trash2,
} from 'lucide-react'
import { api, duration, Source, Table, engines } from './model'
import type { Job as SyncJob } from './sync'
import { Modal, SearchBox } from './ui'
import { Schedule, Selection, scheduleLabel, key, label } from './sync'
import './automation.css'

const kinds = { sql: '定时 SQL', compare: '一致性校验', replication: '复制监控' }
type Kind = keyof typeof kinds
const icons = { sql: FileCode2, compare: Scale, replication: Network }
const status: Record<string, string> = {
  ok: '正常',
  issue: '异常',
  failed: '未完成',
  cancelled: '已取消',
  incomplete: '仅行数',
}
const roles: Record<string, string> = {
  replica: 'MySQL 副本',
  primary: 'PostgreSQL 主库',
  standby: 'PostgreSQL 备库',
}
const delivery: Record<string, string> = { sent: '已通知', failed: '发送失败', suppressed: '已抑制' }
const clock = (v: string) => new Date(v).toLocaleString('zh-CN', { hour12: false })
type Spec = {
  name: string
  kind: Kind
  source: string
  target?: string
  notify: boolean
  schedule: Schedule
  sql?: string
  measure?: string
  op?: string
  limit?: number
  tables?: Selection[]
  role?: string
  minimum?: number
  lagSeconds?: number
  backlogMiB?: number
}
type Run = {
  started: string
  millis: number
  trigger: string
  status: string
  summary: string
  delivery?: string
  tables?: {
    name: string
    left: number
    right: number
    changed: number
    missing: number
    extra: number
    status: string
  }[]
  replica?: {
    role: string
    channels: number
    streaming: number
    bytes?: number
    seconds?: number
    unknown?: number
  }
}
type Job = Spec & {
  id: string
  sourceName: string
  targetName?: string
  connected: boolean
  enabled: boolean
  running: boolean
  next?: string
  runs: Run[]
}
type Book = { jobs: Job[]; configured: boolean; warning?: string; serverTime: string }
type Props = { sources: Source[]; navigate: (to: 'inspection' | 'changes') => void; initialJob?: string }
type Candidate = Selection & { reason?: string }
type Reconciliation = { source: string; target: string; tables: Candidate[] }
const defaults: Schedule = { type: 'interval', minutes: 15 }

function Editor({
  sources,
  initial,
  configured,
  scope,
  close,
  saved,
}: {
  sources: Source[]
  initial: Partial<Job> & { kind: Kind }
  configured: boolean
  scope?: Candidate[]
  close: () => void
  saved: (id: string) => void
}) {
  const kind = initial.kind
  const choices = sources.filter((s) => (kind === 'compare' ? canCompareFrom(s) : supports(s.kind, kind)))
  const [name, rename] = useState(initial.name || '')
  const [source, choose] = useState(initial.source ?? choices[0]?.id ?? '')
  const src = choices.find((s) => s.id === source)
  const targets = sources.filter((s) => canCompareTo(src, s))
  const [target, dest] = useState(initial.target ?? targets[0]?.id ?? '')
  const [sql, edit] = useState(initial.sql || '')
  const [measure, metric] = useState(initial.measure || 'rows')
  const [op, operator] = useState(initial.op || '>')
  const [limit, threshold] = useState(String(initial.limit ?? 0))
  const [tables, update] = useState<Selection[]>(initial.tables || [])
  const [schema, setSchema] = useState<Candidate[]>()
  const [query, search] = useState('')
  const [role, setRole] = useState(initial.role || (src?.kind === 'mysql' ? 'replica' : 'primary'))
  const [minimum, minimumOf] = useState(String(initial.minimum ?? 1))
  const [lag, delay] = useState(String(initial.lagSeconds ?? 60))
  const [backlog, bytes] = useState(String(initial.backlogMiB ?? 256))
  const [schedule, change] = useState<Schedule>(initial.schedule || defaults)
  const [notify, toggle] = useState(!!initial.notify && configured)
  const [error, fail] = useState('')
  const [busy, block] = useState(false)
  useEffect(() => {
    if (scope || kind !== 'compare' || !source) return
    const ctrl = new AbortController()
    setSchema(undefined)
    api<Table[]>('sources/' + source + '/schema', undefined, ctrl.signal)
      .then((data) => {
        if (!ctrl.signal.aborted) setSchema(data.filter((t) => !t.view))
      })
      .catch((e) => {
        if (!ctrl.signal.aborted) {
          fail(e.message)
          setSchema([])
        }
      })
    return () => ctrl.abort()
  }, [kind, source, scope])
  const options = scope ?? schema
  const available =
    !!src && (kind !== 'compare' || (!!targets.find((t) => t.id === target) && !!tables.length))
  async function submit() {
    if (busy || !available) return
    fail('')
    block(true)
    const spec: Spec = { name, kind, source, schedule, notify }
    if (kind === 'sql') Object.assign(spec, { sql, measure, op, limit: Number(limit) })
    if (kind === 'compare') Object.assign(spec, { target, tables })
    if (kind === 'replication')
      Object.assign(spec, {
        role,
        minimum: role === 'standby' ? 1 : Number(minimum),
        lagSeconds: Number(lag),
        backlogMiB: Number(backlog),
      })
    try {
      const id = await api<string>(
        'automation' + (initial.id ? '/' + initial.id : ''),
        spec,
        undefined,
        initial.id ? 'PUT' : 'POST',
      )
      saved(id)
    } catch (e) {
      fail((e as Error).message)
    } finally {
      block(false)
    }
  }
  const numberInput = (title: string, value: string, set: (s: string) => void, max: number) => (
    <label>
      {title}
      <input type="number" required min={1} max={max} value={value} onChange={(e) => set(e.target.value)} />
    </label>
  )
  return (
    <Modal
      wide
      title={scope ? '新建周期对账' : (initial.id ? '编辑' : '新建') + kinds[kind]}
      close={() => !busy && close()}
    >
      <form
        onSubmit={(e) => {
          e.preventDefault()
          submit()
        }}
      >
        <fieldset disabled={busy} className="modal-body auto-form">
          <label>
            任务名称
            <input
              required
              maxLength={60}
              value={name}
              placeholder="例如 每日订单核对"
              onChange={(e) => rename(e.target.value)}
            />
          </label>
          <div className={kind === 'compare' ? 'auto-pair' : ''}>
            <label>
              {kind === 'compare' ? '源库' : '任务连接'}
              <select
                required
                disabled={!!scope}
                value={source}
                onChange={(e) => {
                  const next = choices.find((s) => s.id === e.target.value)
                  choose(e.target.value)
                  update([])
                  dest('')
                  setRole(next?.kind === 'mysql' ? 'replica' : 'primary')
                  fail('')
                }}
              >
                <option value="">请选择在线连接</option>
                {choices.map((s) => (
                  <option key={s.id} value={s.id}>
                    {s.environment === 'prod' ? '【生产】' : ''}
                    {s.name} · {engines[s.kind]}
                  </option>
                ))}
              </select>
            </label>
            {kind === 'compare' && (
              <label>
                目标库
                <select required disabled={!!scope} value={target} onChange={(e) => dest(e.target.value)}>
                  <option value="">请选择目标</option>
                  {targets.map((t) => (
                    <option key={t.id} value={t.id}>
                      {t.name}
                    </option>
                  ))}
                </select>
              </label>
            )}
          </div>
          {!choices.length && (
            <div className="warning">
              请先在数据源中连接 {kind === 'replication' ? 'MySQL 副本或 PostgreSQL 实例' : 'SQL 数据库'}。
            </div>
          )}
          {kind === 'sql' && (
            <div className="hint">
              支持 MySQL、PostgreSQL、ClickHouse、Doris 和 SQLite 示例库。其他中间件可使用巡检与告警。
            </div>
          )}
          {kind === 'sql' && (
            <>
              <label>
                只读 SQL
                <textarea
                  spellCheck={false}
                  required
                  value={sql}
                  placeholder="SELECT COUNT(*) FROM …"
                  onChange={(e) => edit(e.target.value)}
                />
              </label>
              <div className="auto-triple">
                <label>
                  检查结果
                  <select value={measure} onChange={(e) => metric(e.target.value)}>
                    <option value="rows">返回行数</option>
                    <option value="scalar">单个数值</option>
                  </select>
                </label>
                <label>
                  异常条件
                  <select value={op} onChange={(e) => operator(e.target.value)}>
                    {['>', '>=', '<', '<='].map((x) => (
                      <option key={x}>{x}</option>
                    ))}
                  </select>
                </label>
                <label>
                  异常阈值
                  <input
                    type="number"
                    step="any"
                    required
                    value={limit}
                    onChange={(e) => threshold(e.target.value)}
                  />
                </label>
              </div>
              <small>
                仅限单条 SELECT 或只读 WITH。最多读取 1 万行，COUNT
                等聚合查询请选择单个数值。记录将保留选定的计数或数值，请勿查询敏感信息或调用有副作用的函数。
              </small>
            </>
          )}
          {kind === 'compare' && (
            <>
              {scope && (
                <small>
                  仅列出本次增量同步中的表。每轮按主键核对全部数据，不受同步游标限制，不修改目标表。
                  {scope.length > 20 && '每个计划最多 20 张表，请分组选择并分别保存。'}
                  保存为独立的自动化任务，暂停或删除同步任务后仍需单独管理对账计划。
                </small>
              )}
              <div className="auto-line">
                <b>同名表 · 已选 {tables.length}/20</b>
                <span className="grow" />
                <SearchBox label="搜索表名" value={query} change={search} />
              </div>
              <div className="auto-tables">
                {options
                  ?.filter((t) => label(t).toLowerCase().includes(query.toLowerCase()))
                  .map((t) => {
                    const active = tables.some((x) => key(t) === key(x))
                    return (
                      <label key={key(t)}>
                        <input
                          type="checkbox"
                          checked={active}
                          disabled={!!t.reason || (!active && tables.length >= 20)}
                          onChange={() =>
                            update(
                              active
                                ? tables.filter((x) => key(t) !== key(x))
                                : [...tables, { namespace: t.namespace, name: t.name }],
                            )
                          }
                        />
                        {label(t)}
                        {t.reason && ' · 不可选，' + t.reason}
                      </label>
                    )
                  })}
                {!options ? '读取中…' : !options.length ? '未发现普通表' : ''}
              </div>
              <small>
                {scope
                  ? '无主键或结构不匹配的表无法完整对账。同步进行中可能出现临时差异，请错开执行时间。'
                  : '逐表读取两端快照，按主键校验。无主键或字段不匹配时标为未完整核验。只记录差异计数，不修复数据。建议在低峰期运行。支持 MySQL、PostgreSQL 和 SQLite 示例库。'}
              </small>
            </>
          )}
          {kind === 'replication' && (
            <>
              <div className="auto-pair">
                <label>
                  预期角色
                  <select value={role} onChange={(e) => setRole(e.target.value)}>
                    {(src?.kind === 'mysql' ? ['replica'] : ['primary', 'standby']).map((r) => (
                      <option key={r} value={r}>
                        {roles[r]}
                      </option>
                    ))}
                  </select>
                </label>
                {role !== 'standby' && numberInput('最少通道数', minimum, minimumOf, 1024)}
                {role !== 'standby' && numberInput('延迟上限（秒）', lag, delay, 86400)}
                {role !== 'replica' && numberInput('积压上限（MiB）', backlog, bytes, 1073741824)}
              </div>
              <small>
                角色、通道、线程或 streaming
                异常及达到阈值时提示。备库只检查接收与回放位置的差值，空闲主库可能缺少回放延迟。
              </small>
            </>
          )}
          <div className="auto-pair">
            <label>
              调度方式
              <select
                value={schedule.type}
                onChange={(e) =>
                  change(e.target.value === 'daily' ? { type: 'daily', at: '08:00' } : defaults)
                }
              >
                <option value="interval">固定间隔</option>
                <option value="daily">每天</option>
              </select>
            </label>
            {schedule.type === 'daily' ? (
              <label>
                执行时间
                <input
                  type="time"
                  required
                  value={schedule.at}
                  onChange={(e) => change({ type: 'daily', at: e.target.value })}
                />
              </label>
            ) : (
              <label>
                间隔分钟数
                <input
                  type="number"
                  min={1}
                  max={10080}
                  required
                  value={schedule.minutes || ''}
                  onChange={(e) => change({ type: 'interval', minutes: Number(e.target.value) })}
                />
              </label>
            )}
          </div>
          <label className="auto-check">
            <input
              type="checkbox"
              checked={notify}
              disabled={!configured}
              onChange={(e) => toggle(e.target.checked)}
            />
            异常及恢复推送钉钉{!configured && '（未配置机器人）'}
          </label>
          <small>
            使用服务端时间。保存后默认暂停，启用后关闭页面仍会执行。
            {initial.id ? '修改任务将清空旧执行记录。' : ''}
          </small>
          {error && (
            <div role="alert" className="query-error">
              {error}
            </div>
          )}
        </fieldset>
        <div className="modal-footer">
          <button type="button" className="outline" disabled={busy} onClick={close}>
            取消
          </button>
          <button type="submit" className="primary" disabled={busy || !available}>
            保存任务
          </button>
        </div>
      </form>
    </Modal>
  )
}

// A comparison is independently scheduled. Resolve related checks by live
// connection IDs and table keys, never by a mutable display name.
export function SyncReconciliation({
  job,
  sources,
  open,
}: {
  job: SyncJob
  sources: Source[]
  open: (id: string) => void
}) {
  const [book, setBook] = useState<Book>()
  const [scope, choose] = useState<Candidate[]>()
  const [error, fail] = useState('')
  const [busy, block] = useState(false)
  const request = useRef<AbortController>()
  const load = useCallback(
    async (preview: boolean) => {
      request.current?.abort()
      const ctrl = (request.current = new AbortController())
      block(true)
      fail('')
      try {
        if (preview) {
          const data = await api<Reconciliation>(
            'sync/' + encodeURIComponent(job.id) + '/reconcile',
            undefined,
            ctrl.signal,
          )
          if (ctrl.signal.aborted) return
          if (data.source !== job.source || data.target !== job.target)
            throw new Error('同步连接已变更，请刷新后重试')
          choose(data.tables)
        } else {
          const data = await api<Book>('automation', undefined, ctrl.signal)
          if (!ctrl.signal.aborted) setBook(data)
        }
      } catch (e) {
        if (!ctrl.signal.aborted) fail((e as Error).message)
      } finally {
        if (!ctrl.signal.aborted) block(false)
      }
    },
    [job.id, job.source, job.target],
  )
  useEffect(() => {
    void load(false)
    return () => request.current?.abort()
  }, [load])
  const keys = new Set(job.tables.map(key))
  const related = book?.jobs.filter(
    (j) =>
      j.kind === 'compare' &&
      j.source === job.source &&
      j.target === job.target &&
      j.tables?.some((t) => keys.has(key(t))),
  )
  const valid = scope?.filter((t) => !t.reason) ?? []
  return (
    <>
      <div className="sync-detail-title auto-line">
        <Scale size={15} />
        周期对账
        <button className="icon" title="刷新对账计划" disabled={busy} onClick={() => load(false)}>
          <RefreshCw size={14} />
        </button>
        <span className="grow" />
        <button className="outline" disabled={busy || !book} onClick={() => load(true)}>
          <Plus size={14} />
          新建周期对账
        </button>
      </div>
      {error && (
        <div role="alert" className="query-error">
          {error}
        </div>
      )}
      {busy && <p role="status">正在读取对账信息…</p>}
      {!busy && !error && !related?.length && (
        <p>可按周期检查历史改值、目标缺行和多出行。只读检查，保存后需在自动化中启用。</p>
      )}
      {related?.map((check) => {
        const run = check.runs[0]
        return (
          <div key={check.id} className="auto-line auto-latest">
            <b>{check.name}</b>
            <span>
              {check.running ? '执行中' : check.enabled ? '已启用' : '已暂停'} ·{' '}
              {scheduleLabel(check.schedule)}
            </span>
            <span>涉及本次同步的 {check.tables?.filter((t) => keys.has(key(t))).length} 张表</span>
            {run && (
              <span className={'auto-tag ' + run.status}>
                上次检查{status[run.status]} · {clock(run.started)}
              </span>
            )}
            <button className="plain" onClick={() => open(check.id)}>
              查看对账记录
            </button>
          </div>
        )
      })}
      {scope && (
        <Editor
          sources={sources}
          scope={scope}
          initial={{
            kind: 'compare',
            source: job.source,
            target: job.target,
            name: Array.from(job.name).slice(0, 55).join('') + ' · 对账',
            schedule: { type: 'daily', at: '02:00' },
            tables: scope.length > 20 ? [] : valid.map(({ namespace, name }) => ({ namespace, name })),
          }}
          configured={!!book?.configured}
          close={() => choose(undefined)}
          saved={open}
        />
      )}
    </>
  )
}

function History({ job }: { job: Job }) {
  const [stamp, choose] = useState('')
  const r = job.runs.find((item) => item.started === stamp) ?? job.runs[0]
  if (!r) return <div className="auto-empty">暂无记录，可先手动执行一次。</div>
  return (
    <div className="auto-result">
      <div className="auto-line">
        <select aria-label="执行记录" value={r.started} onChange={(e) => choose(e.target.value)}>
          {job.runs.map((x) => (
            <option key={x.started} value={x.started}>
              {clock(x.started)} · {x.trigger === 'manual' ? '手动' : '定时'} · {status[x.status]}
            </option>
          ))}
        </select>
        <span className={'auto-tag ' + r.status}>{status[r.status]}</span>
        <small>
          耗时 {duration(r.millis)} {r.delivery && ' · 钉钉' + delivery[r.delivery]}
        </small>
      </div>
      <p>{r.summary}</p>
      {r.replica && (
        <div className="auto-line">
          <b>{roles[r.replica.role]}</b>
          <span>
            正常通道 {r.replica.streaming}/{r.replica.channels}
          </span>
          <span>最大延迟 {r.replica.seconds == null ? '—' : r.replica.seconds + ' s'}</span>
          <span>WAL 积压 {r.replica.bytes == null ? '—' : r.replica.bytes + ' B'}</span>
        </div>
      )}
      {r.tables && (
        <div className="auto-scroll">
          <table>
            <thead>
              <tr>
                {['表名', '校验结果', '源行数', '目标行数', '缺失', '多出', '变化'].map((h) => (
                  <th key={h}>{h}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {r.tables.map((t) => (
                <tr key={t.name}>
                  <td>{t.name}</td>
                  <td>{status[t.status]}</td>
                  <td>{t.status === 'failed' ? '—' : t.left}</td>
                  <td>{t.status === 'failed' ? '—' : t.right}</td>
                  {[t.missing, t.extra, t.changed].map((n, i) => (
                    <td key={i}>{['failed', 'incomplete'].includes(t.status) ? '—' : n}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  )
}
export function AutomationPage({ sources, navigate, initialJob = '' }: Props) {
  const [book, set] = useState<Book>({ configured: false, jobs: [], serverTime: '' })
  const [draft, compose] = useState<Partial<Job> & { kind: Kind }>()
  const [query, search] = useState(initialJob)
  const [filter, select] = useState('')
  const [busy, block] = useState(false)
  const [error, fail] = useState('')
  const [remove, ask] = useState<Job>()
  const [selected, open] = useState(initialJob)
  const request = useRef<AbortController>()
  const refresh = useCallback(async () => {
    request.current?.abort()
    const ctrl = (request.current = new AbortController())
    try {
      const data = await api<Book>('automation', undefined, ctrl.signal)
      if (!ctrl.signal.aborted) {
        set(data)
        fail('')
      }
    } catch (e) {
      if (!ctrl.signal.aborted) fail((e as Error).message)
    }
  }, [])
  const running = book.jobs.some((j) => j.running)
  useEffect(() => {
    refresh()
    const timer = setInterval(
      () => {
        if (!document.hidden) refresh()
      },
      running ? 1000 : 15000,
    )
    return () => {
      clearInterval(timer)
      request.current?.abort()
    }
  }, [refresh, running])
  async function action(j: Job, op: string) {
    block(true)
    fail('')
    ask(undefined)
    try {
      if (op === 'edit') {
        compose(await api<Job>('automation/' + j.id))
        return
      }
      await api('automation/' + j.id + '/' + op, {})
      if (op === 'run') open(j.id)
      await refresh()
    } catch (e) {
      fail((e as Error).message)
    } finally {
      block(false)
    }
  }
  const shown = book.jobs.filter(
    (j) =>
      (!filter || filter === j.kind) &&
      [j.name, j.sourceName, j.targetName, j.id].join(' ').toLowerCase().includes(query.trim().toLowerCase()),
  )
  return (
    <main className="page sync-page">
      <div className="page-inner auto-page">
        <div className="page-title auto-line">
          <div>
            <h1>自动化运维</h1>
            <p>周期检查只读取数据，服务重启或连接断开后需重新启用。</p>
          </div>
          <span className="grow" />
          <button className="outline" onClick={() => navigate('inspection')}>
            <Activity size={15} />
            巡检日报
          </button>
          <button className="outline" onClick={() => navigate('changes')}>
            <ClipboardList size={15} />
            预约变更
          </button>
        </div>
        <div className="auto-create">
          {(Object.keys(kinds) as Kind[]).map((kind) => {
            const Icon = icons[kind]
            return (
              <button className="sync-card" key={kind} onClick={() => compose({ kind })}>
                <Icon size={23} />
                <span>
                  <b>{kinds[kind]}</b>
                  <small>
                    {
                      {
                        sql: '按行数或数值阈值判断异常',
                        compare: '按主键核对多张表的数据',
                        replication: '跟踪复制线程、延迟和 WAL 积压',
                      }[kind]
                    }
                  </small>
                </span>
                <Plus size={17} />
              </button>
            )
          })}
        </div>
        <div className="auto-line auto-tools">
          <h2>任务列表 · {book.jobs.length}</h2>
          <span className="grow" />
          <SearchBox label="搜索任务、连接或 ID" value={query} change={search} />
          <select aria-label="任务类型" value={filter} onChange={(e) => select(e.target.value)}>
            <option value="">全部类型</option>
            {Object.entries(kinds).map(([k, v]) => (
              <option key={k} value={k}>
                {v}
              </option>
            ))}
          </select>
          <button className="icon" title="刷新任务" onClick={refresh}>
            <RefreshCw size={16} />
          </button>
        </div>
        {(error || book.warning) && (
          <div role="alert" className="query-error">
            {error || book.warning}
          </div>
        )}
        {!shown.length && (
          <section className="sync-card auto-empty">
            <CalendarClock size={30} />
            <b>{book.jobs.length ? '没有匹配的任务' : '还没有自动化任务'}</b>
            <p>可从上方选择任务类型，保存后先手动验证一次。</p>
          </section>
        )}
        {shown.map((j) => {
          const r = j.runs[0]
          const Icon = icons[j.kind]
          return (
            <article key={j.id} className="sync-card auto-job">
              <div className="auto-line">
                <Icon size={17} />
                <h2>{j.name}</h2>
                <span className={'auto-tag ' + (j.running || j.enabled ? 'on' : '')}>
                  {j.running ? '执行中' : !j.connected ? '连接断开' : j.enabled ? '已启用' : '已暂停'}
                </span>
                <span className="grow" />
                <button
                  className="outline"
                  disabled={busy || (!j.connected && !j.running)}
                  onClick={() => action(j, j.running ? 'cancel' : 'run')}
                >
                  {j.running ? <Square size={13} /> : <Play size={13} />}
                  {j.running ? '停止本轮' : '立即执行'}
                </button>
                <button
                  className={j.enabled ? 'outline' : 'primary'}
                  disabled={busy || (!j.enabled && (!j.connected || j.running))}
                  onClick={() => action(j, j.enabled ? 'pause' : 'enable')}
                >
                  {j.enabled ? <Pause size={13} /> : null}
                  {j.enabled ? '暂停计划' : '启用计划'}
                </button>
                <button
                  className="plain"
                  disabled={busy || j.enabled || j.running}
                  onClick={() => action(j, 'edit')}
                >
                  编辑
                </button>
                <button
                  className="icon"
                  title="删除任务"
                  disabled={busy || j.running || j.enabled}
                  onClick={() => ask(j)}
                >
                  <Trash2 size={15} />
                </button>
              </div>
              <div className="auto-line auto-meta">
                <span>{kinds[j.kind]}</span>
                <strong>
                  {j.sourceName}
                  {j.targetName && ' → ' + j.targetName}
                </strong>
                <span>{scheduleLabel(j.schedule)}</span>
                {j.next && <span>下次 {clock(j.next)}</span>}
                {j.notify && <span>钉钉通知</span>}
              </div>
              <div className="auto-line auto-latest">
                {r ? (
                  <>
                    <span className={'auto-tag ' + r.status}>{status[r.status]}</span>
                    <span>{r.summary}</span>
                    <small>{clock(r.started)}</small>
                  </>
                ) : (
                  <small>暂无执行记录</small>
                )}
                <span className="grow" />
                <button
                  className="plain"
                  aria-expanded={selected === j.id}
                  onClick={() => open(selected === j.id ? '' : j.id)}
                >
                  {selected === j.id ? '收起记录' : '执行记录'}
                  <ArrowRight size={13} />
                </button>
              </div>
              {selected === j.id && (
                <>
                  <small>
                    任务 ID {j.id} ·{' '}
                    {j.kind === 'sql'
                      ? (j.measure === 'scalar' ? '单个数值' : '返回行数') + ' ' + j.op + ' ' + j.limit
                      : j.kind === 'compare'
                        ? j.tables?.map(label).join('、')
                        : roles[j.role!] +
                          ' · 至少 ' +
                          j.minimum +
                          ' 路' +
                          (j.role === 'standby' ? '' : ' · ' + j.lagSeconds + ' 秒') +
                          (j.role === 'replica' ? '' : ' · ' + j.backlogMiB + ' MiB')}
                  </small>
                  <History job={j} />
                </>
              )}
            </article>
          )
        })}
        <div className="db-note">
          服务端时间 {book.serverTime.replace('T', ' ').replace(/\.\d+/, ' ')} · 每个任务保留 30
          条记录。手动执行不发送钉钉消息。
        </div>
        {draft && (
          <Editor
            sources={sources}
            initial={draft}
            configured={book.configured}
            close={() => compose(undefined)}
            saved={(id) => {
              compose(undefined)
              select('')
              search('')
              open(id)
              refresh()
            }}
          />
        )}
        {remove && (
          <Modal title="删除自动化任务" close={() => ask(undefined)}>
            <div className="modal-body">将删除「{remove.name}」及其执行记录。</div>
            <div className="modal-footer">
              <button className="outline" onClick={() => ask(undefined)}>
                取消
              </button>
              <button className="primary danger-bg" onClick={() => action(remove, 'delete')}>
                确认删除
              </button>
            </div>
          </Modal>
        )}
      </div>
    </main>
  )
}
