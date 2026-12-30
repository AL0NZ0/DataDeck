import { canCompareFrom } from './capabilities'
import { useCallback, useEffect, useRef, useState } from 'react'
import {
  ArrowRight,
  CalendarClock,
  ChevronDown,
  ChevronUp,
  Clock3,
  Database,
  History,
  LoaderCircle,
  Pause,
  PenLine,
  Play,
  Plus,
  RefreshCw,
  SplitSquareHorizontal,
  Square,
  Table2,
  Trash2,
} from 'lucide-react'
import { api, Source, Table } from './model'
import type { CompareSelection } from './ComparePage'
import { SyncReview, outcomes } from './SyncReview'
import { SyncForm } from './SyncForm'
import { WriteHistory } from './WriteHistory'
import { SyncReconciliation } from './AutomationPage'
import {
  ApprovalPolicy,
  AttemptFailures,
  Delivery,
  LiveProgress,
  MonitorDetails,
  MonitorFilter,
  MonitorOverview,
  RunMetrics,
  selectJobs,
} from './Monitor'
import {
  formatTime,
  fullWarning,
  incrWarning,
  Job,
  label,
  Run,
  scheduleLabel,
  Selection,
  Snapshot,
  targetSchema,
} from './sync'
import { Modal } from './ui'
import './sync.css'

type Operation = 'run' | 'enable' | 'pause' | 'cancel' | 'delete'
const actions: Record<Operation, string> = {
  run: '立即执行',
  enable: '启用定时',
  pause: '暂停定时',
  cancel: '停止执行',
  delete: '删除任务',
}
const status: Record<Run['status'], [string, string]> = {
  success: ['成功', 'green'],
  failed: ['失败', 'red'],
  interrupted: ['中断', 'orange'],
  running: ['运行中', 'blue'],
  canceled: ['已停止', 'gray'],
}
function Status({ run, retrying }: { run?: Run; retrying?: boolean }) {
  const [text, tone] = run?.uncertain
    ? ['待核实', 'orange']
    : retrying
      ? ['等待重试', 'orange']
      : run
        ? status[run.status]
        : ['待执行', 'gray']
  return (
    <span className={'status ' + tone}>
      <i />
      {text}
    </span>
  )
}

type Approval = { job: Job; op: Operation; token?: string }
function ActionDialog({
  request,
  close,
  done,
  target,
  configured,
}: {
  request: Approval
  close: () => void
  done: () => void
  target?: Source
  configured: boolean
}) {
  const { job, op, token } = request
  const [input, setInput] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const confirm = op === 'run' || op === 'enable'
  async function act() {
    setBusy(true)
    try {
      if (op === 'delete') await api('sync/' + job.id, undefined, undefined, 'DELETE')
      else await api('sync/' + job.id + '/' + op, confirm ? { token, confirm: input } : {})
      done()
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setBusy(false)
    }
  }
  return (
    <Modal
      title={actions[op] + ' · ' + job.name}
      close={() => {
        if (!busy) close()
      }}
      wide
    >
      <div className="modal-body form-body">
        {confirm ? (
          <>
            <div className="sync-route">
              <Database size={15} />
              {job.sourceName}
              <ArrowRight size={15} />
              {job.targetName} / {target?.database}
            </div>
            <div className="sync-summary">
              {job.tables.map((t) => (
                <span key={JSON.stringify(t)}>
                  {label(t)}
                  {t.cursor ? ' · ' + t.cursor : ''}
                </span>
              ))}
            </div>
            <div className="warning">
              {op === 'enable'
                ? '授权后台按「' + scheduleLabel(job.schedule) + '」重复写入，后续每次执行不再弹窗。'
                : '仅授权本次执行。'}
              {job.mode === 'full' ? fullWarning : incrWarning}
              {!target?.demo && '请确认已取得写入授权并准备备份和回滚方案。'}
            </div>
            <ApprovalPolicy job={job} configured={configured} />
            <label>
              请在 60 秒内输入目标连接名 {job.targetName} 确认
              <input
                autoFocus
                aria-label="确认目标连接名"
                autoComplete="off"
                value={input}
                onChange={(e) => setInput(e.target.value)}
              />
            </label>
          </>
        ) : (
          <p>
            {op === 'delete'
              ? '删除任务配置、增量游标和执行记录，目标表数据不受影响。'
              : op === 'cancel'
                ? '请求取消本轮执行、后续重试和定时计划。已经提交的操作无法撤销。'
                : '暂停后不会再触发下一轮，当前执行和已授权的重试将继续。'}
          </p>
        )}
        {error && <div className="query-error">{error}</div>}
      </div>
      <div className="modal-footer">
        <button className="outline" disabled={busy} onClick={close}>
          取消
        </button>
        <button
          className={
            'primary ' +
            (op === 'delete' || op === 'cancel' || (confirm && job.mode === 'full') ? 'danger-bg' : '')
          }
          disabled={busy || !!error || (confirm && input !== job.targetName)}
          onClick={act}
        >
          {busy && <LoaderCircle size={14} className="spin" />}确认{actions[op]}
        </button>
      </div>
    </Modal>
  )
}

function Details({
  j,
  inspect,
  compare,
  comparable,
  sources,
  openAutomation,
}: {
  j: Job
  inspect: (t: Selection) => void
  compare: (s: CompareSelection) => void
  comparable: boolean
  sources: Source[]
  openAutomation: (id: string) => void
}) {
  return (
    <div className="sync-details">
      <MonitorDetails job={j} />
      <div className="sync-detail-title">
        <Table2 size={15} />
        同步表与游标
      </div>
      <div className="sync-summary">
        {j.tables.map((t, i) => (
          <div className="job-table" key={JSON.stringify(t)}>
            <button disabled={!j.connected} title={'预览目标表 ' + label(t)} onClick={() => inspect(t)}>
              {label(t)}
              {t.cursor && ' · ' + t.cursor + ' = ' + (j.cursors[i] || '尚未推进')}
            </button>
            {comparable && (
              <button
                title={'比对 ' + label(t)}
                disabled={!j.connected || j.running}
                onClick={() =>
                  compare({
                    source: j.source,
                    target: j.target,
                    table: { name: t.name, namespace: t.namespace },
                  })
                }
              >
                <SplitSquareHorizontal size={13} />
                比对
              </button>
            )}
          </div>
        ))}
      </div>
      {j.mode === 'incremental' && <p>时间或非主键游标会重读边界值，处理行数包含重复合并的记录。</p>}
      {j.mode === 'incremental' && j.connected && comparable && (
        <SyncReconciliation
          key={JSON.stringify([j.id, j.source, j.target])}
          job={j}
          sources={sources}
          open={openAutomation}
        />
      )}
      <div className="sync-detail-title">
        <History size={15} />
        执行记录 · 最近 30 次
      </div>
      {!j.runs.length && <p>还没有执行记录。</p>}
      {j.runs.map((r) => (
        <div className="run-record" key={r.started}>
          <div>
            <Status run={r} retrying={r.status === 'running' && j.monitor?.stage === 'retrying'} />
            <span>{r.trigger === 'manual' ? '手动' : '定时'}</span>
            <span>{formatTime(r.started)}</span>
            {r.status === 'success' && <span>{r.rows.toLocaleString()} 行</span>}
            <RunMetrics run={r} />
            <Delivery run={r} />
          </div>
          {r.review && (
            <p>
              已核实 · {outcomes[r.review.outcome]} · {r.review.actor} ·{' '}
              {new Date(r.review.at).toLocaleString()}
              <br />
              {r.review.note}
            </p>
          )}
          {r.safety?.map(({ attempt, id }) => (
            <p key={id}>
              第 {attempt} 次尝试 · 保护备份 <code>{id}</code>
            </p>
          ))}
          <AttemptFailures run={r} />
          {r.error ? (
            <p className={r.status === 'canceled' ? '' : 'error'}>
              {(r.attempts || 0) > 1 && '第 ' + r.attempts + ' 次尝试 · '}
              {r.error}
            </p>
          ) : (
            r.details && (
              <p>{r.details.map((t) => t.table + ' ' + t.rows.toLocaleString() + ' 行').join('　')}</p>
            )
          )}
        </div>
      ))}
    </div>
  )
}

export function SyncPage({
  initialJob = '',
  initialWrite,
  refreshSchema,
  sources,
  connect,
  preview,
  compare,
  openAutomation,
  toast,
}: {
  initialJob?: string
  initialWrite?: string
  refreshSchema: (id: string) => void
  sources: Source[]
  connect: () => void
  preview: (s: Source, t: Table) => void
  compare: (s: CompareSelection) => void
  openAutomation: (id: string) => void
  toast: (text: string) => void
}) {
  const [state, setState] = useState<Snapshot>()
  const [error, setError] = useState('')
  const [form, setForm] = useState<Job | 'new'>()
  const [expanded, setExpanded] = useState(initialJob)
  const [filter, setFilter] = useState<MonitorFilter>('all')
  const [query, setQuery] = useState(initialJob)
  const [review, setReview] = useState<Job>()
  const [request, setRequest] = useState<Approval>()
  const [busy, setBusy] = useState(false)
  const seq = useRef(0)
  const reload = useCallback(async () => {
    const n = ++seq.current
    try {
      const data = await api<Snapshot>('sync')
      if (n === seq.current) {
        // Keep the empty-state draft open if another tab creates a job while we poll.
        if (!data.jobs.length) setForm((current) => current ?? 'new')
        setState(data)
        setError('')
      }
    } catch (e) {
      if (n === seq.current) setError((e as Error).message)
    }
  }, [])
  useEffect(() => {
    void reload()
  }, [sources, reload])
  const running =
    state?.jobs.some((j) => j.running || j.runs[0]?.notification === 'pending') ||
    state?.writes?.some((r) => r.status === 'running')
  useEffect(() => {
    const timer = window.setInterval(reload, running ? 900 : 4000)
    return () => window.clearInterval(timer)
  }, [running, reload])
  async function ask(job: Job, op: Operation) {
    if (busy) return
    setBusy(true)
    try {
      let token: string | undefined
      if (op === 'run' || op === 'enable') {
        const reply = await api<{ token: string }>('sync/' + job.id + '/' + op, {})
        if (!reply.token) throw new Error('无法取得写入确认，请刷新重试')
        // A second tab may have edited the policy since the last poll. Show
        // the current authorization scope. Any subsequent edit voids the token.
        const current = (await api<Snapshot>('sync')).jobs.find((v) => v.id === job.id)
        if (!current) throw new Error('任务已删除，请刷新重试')
        job = current
        token = reply.token
      }
      setRequest({ job, op, token })
    } catch (e) {
      toast((e as Error).message)
      void reload()
    } finally {
      setBusy(false)
    }
  }
  async function inspect(j: Job, t: Selection) {
    const dest = sources.find((s) => s.id === j.target)
    if (!dest) return
    try {
      const list = await api<Table[]>('sources/' + dest.id + '/schema')
      const table = list.find((v) => v.name === t.name && v.namespace === targetSchema(t, dest))
      if (!table) throw new Error('目标表不存在')
      preview(dest, table)
    } catch (e) {
      toast((e as Error).message)
    }
  }
  const jobs = state?.jobs || []
  const visible = selectJobs(jobs, filter, query)
  const dingTalk = state?.dingTalk || { configured: false }
  const resetFilters = () => {
    setFilter('all')
    setQuery('')
  }
  return (
    <main className="page sync-page">
      <div className="page-inner">
        {error && (
          <div className="query-error">
            {error}
            <button className="plain" onClick={reload}>
              重试
            </button>
          </div>
        )}
        {state && <WriteHistory runs={state.writes || []} initialId={initialWrite} refresh={reload} />}
        {!state ? (
          !error && (
            <div className="nothing">
              <LoaderCircle className="spin" />
              正在加载任务
            </div>
          )
        ) : form || !jobs.length ? (
          <SyncForm
            onDDL={(id, n) => {
              refreshSchema(id)
              void reload()
              if (n) toast('已创建 ' + n + ' 张目标表，尚未同步数据')
            }}
            sources={sources}
            initial={form === 'new' ? undefined : form}
            serverTime={state.serverTime}
            dingTalk={dingTalk}
            connect={connect}
            back={jobs.length ? () => setForm(undefined) : undefined}
            saved={async () => {
              await reload()
              resetFilters()
              setForm(undefined)
              toast('配置已保存，尚未执行')
            }}
          />
        ) : (
          <>
            <div className="page-title">
              <div>
                <h1>同步任务监控</h1>
                <p>
                  {error ? '刷新失败，最近更新' : '自动刷新 · 最近更新'}{' '}
                  {formatTime(state.serverTime).slice(11)}
                </p>
              </div>
              <button className="icon" title="刷新任务" onClick={reload}>
                <RefreshCw />
              </button>
              <button className="outline" onClick={connect}>
                <Plus size={16} />
                新建连接
              </button>
              <button className="primary" onClick={() => setForm('new')}>
                <Plus size={16} />
                新建同步任务
              </button>
            </div>
            <MonitorOverview jobs={jobs} filter={filter} change={setFilter} query={query} search={setQuery} />
            <div className="job-list">
              {!visible.length && (
                <div className="sync-card nothing">
                  没有符合条件的任务
                  <button className="plain" onClick={resetFilters}>
                    清除筛选
                  </button>
                </div>
              )}
              {visible.map((j) => {
                const last = j.runs[0],
                  show = expanded === j.id
                return (
                  <article className="sync-card job" key={j.id}>
                    <div className="job-title">
                      <div className="job-icon">
                        <ArrowRight size={18} />
                      </div>
                      <h2>{j.name}</h2>
                      <Status run={last} retrying={j.monitor?.stage === 'retrying'} />
                      <div className="grow" />
                      <button
                        className="icon"
                        title="编辑名称与计划"
                        disabled={!j.connected || j.running || !!j.next || last?.uncertain}
                        onClick={() => setForm(j)}
                      >
                        <PenLine />
                      </button>
                      <button
                        className="icon"
                        title="删除任务"
                        disabled={busy || j.running || !!j.next || last?.uncertain}
                        onClick={() => ask(j, 'delete')}
                      >
                        <Trash2 />
                      </button>
                    </div>
                    <div className="job-grid">
                      <div>
                        <small>同步方向</small>
                        <div className="sync-route">
                          {j.sourceName}
                          <ArrowRight size={14} />
                          {j.targetName}
                        </div>
                      </div>
                      <div>
                        <small>同步模式</small>
                        <span>
                          {j.mode === 'full' ? '全量' : '增量'} · {j.tables.length} 张表
                        </span>
                      </div>
                      <div>
                        <small>执行计划</small>
                        <span>
                          <CalendarClock size={15} />
                          {scheduleLabel(j.schedule)}
                          {j.schedule.type !== 'manual' && (j.next ? ' · 已启用' : ' · 已暂停')}
                        </span>
                      </div>
                      <div>
                        <small>{j.running ? '本次开始' : j.next ? '下次执行' : '最近执行'}</small>
                        <span>
                          <Clock3 size={14} />
                          {!j.running && j.next
                            ? formatTime(j.next)
                            : last
                              ? formatTime(last.started)
                              : '尚未执行'}
                        </span>
                      </div>
                    </div>
                    <LiveProgress job={j} serverTime={state.serverTime} />
                    {!j.connected && (
                      <div className="warning">
                        连接已断开或权限不符，请用相同名称、地址、账号和库名重新连接，目标连接需要可写。
                      </div>
                    )}
                    {j.blocked && <div className="warning">{j.blocked}</div>}
                    {j.warning && <div className="warning">{j.warning}</div>}
                    {last?.error && (
                      <div className={last.status === 'canceled' ? 'hint' : 'query-error'}>{last.error}</div>
                    )}
                    {last?.uncertain && (
                      <div className="warning">
                        请核对目标库写入结果。核实前已锁定执行、定时、编辑与删除。
                      </div>
                    )}
                    {last?.review && (
                      <p className="hint">
                        已核实 · {outcomes[last.review.outcome]} · {last.review.actor} · 详见任务详情
                      </p>
                    )}
                    {last?.notification && <Delivery run={last} />}
                    {j.notifyFailure && !dingTalk.configured && !last?.notification && (
                      <div className="warning">钉钉服务端配置不可用，无法投递失败告警。</div>
                    )}
                    <div className="job-actions">
                      <button
                        className="plain"
                        onClick={() => setExpanded(show ? '' : j.id)}
                        aria-expanded={show}
                      >
                        {show ? '收起详情' : '任务详情'}
                        {show ? <ChevronUp size={14} /> : <ChevronDown size={14} />}
                      </button>
                      {last?.status === 'success' && <span>上次处理 {last.rows.toLocaleString()} 行</span>}
                      {last && <RunMetrics run={last} />}
                      <div className="grow" />
                      {last?.uncertain && (
                        <button className="primary" onClick={() => setReview(j)}>
                          登记核实结果
                        </button>
                      )}
                      {j.schedule.type !== 'manual' && (
                        <button
                          className="outline"
                          disabled={
                            busy || last?.uncertain || (!j.next && (!j.connected || j.running || !!j.blocked))
                          }
                          onClick={() => ask(j, j.next ? 'pause' : 'enable')}
                        >
                          {j.next ? <Pause size={14} /> : <CalendarClock size={15} />}
                          {j.next ? '暂停定时' : '启用定时'}
                        </button>
                      )}
                      {j.running ? (
                        <button className="primary danger-bg" onClick={() => ask(j, 'cancel')}>
                          <Square size={13} />
                          停止执行
                        </button>
                      ) : (
                        <button
                          className="primary"
                          disabled={!j.connected || busy || last?.uncertain || !!j.blocked}
                          onClick={() => ask(j, 'run')}
                        >
                          <Play size={14} />
                          立即执行
                        </button>
                      )}
                    </div>
                    {show && (
                      <Details
                        j={j}
                        inspect={(t) => inspect(j, t)}
                        compare={compare}
                        sources={sources}
                        openAutomation={openAutomation}
                        comparable={sources.some((s) => s.id === j.source && canCompareFrom(s))}
                      />
                    )}
                  </article>
                )
              })}
            </div>
            <p className="sync-footnote">
              定时任务由本地服务执行。服务重启、连接断开或最终失败后，计划自动暂停，需重新确认启用。
            </p>
          </>
        )}
        {review && (
          <SyncReview
            job={review}
            stale={
              !jobs.some(
                (j) =>
                  j.id === review.id && j.runs[0]?.uncertain && j.runs[0].started === review.runs[0].started,
              )
            }
            close={() => setReview(undefined)}
            done={() => {
              setReview(undefined)
              void reload()
              toast('已登记核实结果，任务仍暂停')
            }}
          />
        )}
        {request && (
          <ActionDialog
            request={request}
            configured={dingTalk.configured}
            target={sources.find((s) => s.id === request.job.target)}
            close={() => setRequest(undefined)}
            done={() => {
              setRequest(undefined)
              void reload()
            }}
          />
        )}
      </div>
    </main>
  )
}
