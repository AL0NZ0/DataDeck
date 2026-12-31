import { apiFetch } from './model'
import { useCallback, useEffect, useRef, useState } from 'react'
import {
  CalendarClock,
  CheckCircle2,
  CloudDownload,
  CloudUpload,
  Download,
  FileArchive,
  HardDrive,
  LoaderCircle,
  Pause,
  Play,
  Plus,
  RefreshCw,
  RotateCcw,
  ShieldCheck,
  Trash2,
} from 'lucide-react'
import { api, engines, Kind, Source } from './model'
import { formatTime, key, label, Selection } from './sync'
import { DbIcon, Modal, SearchBox, Toggle } from './ui'
import { BackupForm } from './BackupForm'
import { BackupRestore } from './BackupRestore'
import { RestoreHistory, pinnedArchives, type RestoreRun } from './RestoreHistory'
import './backup.css'

interface Scope {
  scope: 'all' | 'selected'
  tables: Selection[]
}
export interface BackupSpec extends Scope {
  source: string
  remote: boolean
  at?: string
  keep?: number
}
const checkLabels = {
  verified: '已核验',
  missing: '缺失',
  corrupt: '损坏',
  unknown: '状态未知',
  unchecked: '未核验',
}
type BackupCheck = { status: keyof typeof checkLabels; checkedAt?: string; verifiedAt?: string }
function checkFailed(check?: BackupCheck) {
  return check?.status === 'missing' || check?.status === 'corrupt' || check?.status === 'unknown'
}
function checkClass(check?: BackupCheck) {
  return checkFailed(check) ? 'error' : check?.status === 'verified' ? 'success' : ''
}
function CheckDetails({ name, check }: { name: string; check?: BackupCheck }) {
  return (
    <code>
      {name} · 最近检查 {check?.checkedAt ? formatTime(check.checkedAt) : '待检查'} · 最近核验通过{' '}
      {check?.verifiedAt ? formatTime(check.verifiedAt) : '暂无'}
    </code>
  )
}

export interface Backup extends Scope {
  id: string
  planId?: string
  sourceName: string
  kind: Kind
  demo: boolean
  created: string
  trigger: 'manual' | 'scheduled' | 'safety'
  tables: (Selection & { rows: number })[]
  rows: number
  bytes: number
  sha256: string
  local: boolean
  remote: boolean
  localCheck?: BackupCheck
  remoteCheck?: BackupCheck
  remoteError?: string
}
interface Plan extends BackupSpec {
  id: string
  sourceName: string
  enabled: boolean
  connected: boolean
  next?: string
  last?: string
  error?: string
}
const activities = {
  backup: '备份中',
  restore: '恢复中',
  protect: '保护备份中',
  download: '从对象存储取回中',
  upload: '上传中',
}
export interface BackupState {
  backups: Backup[]
  restores: RestoreRun[]
  pinned?: string[]
  plans: Plan[]
  store: { configured: boolean; error?: string }
  active?: { kind: keyof typeof activities; sourceName: string; table?: string; rows: number }
  last?: { kind: string; at: string; error?: string; message?: string }
  serverTime: string
  protectWrites: boolean
  checkSaveFailed?: boolean
}

type Question = { title: string; text: string; action: string; danger?: boolean }
type Operation = {
  path: string
  body?: unknown
  method?: 'DELETE'
  message: string
  plans?: boolean
  question?: Question
}
type Dialog = Operation & { question: Question }
const trigger = { manual: '手动', scheduled: '定时', safety: '保护备份' }
const uploadWarning =
  '归档包含未加密的表结构与原始数据。确认后将上传到服务端配置的 S3 / MinIO。请先核对存储位置和数据外发授权。'
function size(bytes: number) {
  if (bytes < 1024) return bytes + ' B'
  const unit = Math.min(4, Math.floor(Math.log(bytes) / Math.log(1024)))
  return (
    (bytes / 1024 ** unit).toLocaleString(undefined, { maximumFractionDigits: 1 }) +
    ' ' +
    ['B', 'KiB', 'MiB', 'GiB', 'TiB'][unit]
  )
}

async function saveBackup(b: Backup) {
  const res = await apiFetch('/api/backups/' + b.id + '/download', {
    headers: { 'X-DataDeck': '1' },
    cache: 'no-store',
  })
  if (!res.ok) {
    const data = await res.json().catch(() => ({}))
    throw new Error(data.error || '无法下载归档，请核对文件状态')
  }
  const blob = await res.blob()
  if (!blob.size || (b.bytes && blob.size !== b.bytes)) throw new Error('下载的文件大小与清单不符，请重试')
  const a = document.createElement('a')
  a.href = URL.createObjectURL(blob)
  a.download = 'datadeck-' + b.id + '.ddbak'
  a.click()
  window.setTimeout(() => URL.revokeObjectURL(a.href), 30000)
}

interface RowActions {
  busy: boolean
  store: boolean
  act: (op: Operation) => void
}
function FileRow({
  item: b,
  pinned,
  busy,
  store,
  act,
  restore,
  download,
}: RowActions & { item: Backup; pinned: boolean; restore: () => void; download: () => void }) {
  const path = 'backups/' + b.id
  const missing = b.localCheck?.status === 'missing'
  const tracked = b.remote || !!b.remoteCheck
  const retry = b.remoteCheck?.status === 'missing'
  const unavailable = busy || checkFailed(b.localCheck)
  const title = b.sourceName + ' · ' + formatTime(b.created) + ' · ' + b.id
  return (
    <article className="backup-file">
      <div className="backup-row">
        <div className="backup-name">
          <span className="db-box">
            <DbIcon kind={b.kind} size={20} />
          </span>
          <div>
            <div className="backup-line">
              <strong>{b.sourceName}</strong>
              <span
                className={
                  'status ' +
                  (b.trigger === 'safety' ? 'purple' : b.trigger === 'scheduled' ? 'blue' : 'gray')
                }
              >
                {trigger[b.trigger]}
              </span>
            </div>
            <span>
              {formatTime(b.created)} · {engines[b.kind]}
            </span>
          </div>
        </div>
        <div className="backup-scope">
          <strong>
            {b.scope === 'all' ? '整库' : '指定表'} · {b.tables.length} 张表
          </strong>
          <span>
            {b.rows.toLocaleString()} 行 · {size(b.bytes)}
          </span>
        </div>
        <div className="backup-placement">
          <span className={checkClass(b.localCheck)}>
            <HardDrive size={14} />
            {b.local ? '本地' + checkLabels[b.localCheck?.status ?? 'unchecked'] : '本地已清理'}
          </span>
          <span className={tracked ? checkClass(b.remoteCheck) : b.remoteError ? 'error' : ''}>
            <CloudUpload size={14} />
            {tracked
              ? '远端' + checkLabels[b.remoteCheck?.status ?? 'unchecked']
              : b.remoteError
                ? '上传失败'
                : '无远端副本'}
          </span>
        </div>
        <div className="backup-actions">
          {b.local && !(missing && tracked) ? (
            <>
              <button className="outline" disabled={unavailable} onClick={restore}>
                <RotateCcw size={14} />
                恢复
              </button>
              <button
                className="plain"
                title="下载未加密的 .ddbak 归档"
                disabled={unavailable}
                onClick={download}
              >
                <Download size={14} />
                下载
              </button>
              {store && (!tracked || retry) && (
                <button
                  className="icon"
                  title={retry ? '补传到 S3 / MinIO' : '上传到 S3 / MinIO'}
                  disabled={unavailable}
                  onClick={() =>
                    act({
                      path: path + '/upload',
                      message: '已提交上传',
                      question: {
                        title: retry ? '确认补传备份' : '确认上传备份',
                        text:
                          title +
                          '。' +
                          (retry ? '远端未找到此对象。补传不会覆盖已有对象。' : '') +
                          uploadWarning,
                        action: retry ? '确认补传' : '确认上传',
                      },
                    })
                  }
                >
                  <CloudUpload />
                </button>
              )}
              <button
                className="icon"
                title={pinned ? '关联回滚预览、进行中或待核实的写入，暂不能清理' : '删除本地备份'}
                disabled={busy || pinned}
                onClick={() =>
                  act({
                    path,
                    method: 'DELETE',
                    message: '本地备份已删除',
                    question: {
                      title: '删除本地备份',
                      text:
                        title +
                        '。' +
                        (b.remote
                          ? b.remoteCheck?.status === 'verified'
                            ? '仅删除本机归档，远端副本和清单保留。'
                            : '远端副本未通过核验。删除本机归档后可能无法恢复，请确认已有其他可用副本。'
                          : tracked
                            ? '尚未确认远端副本。删除本机归档将同时移除清单，无法继续对账和取回。'
                            : '当前没有远端副本，删除本机归档后将无法从这里恢复。'),
                      action: '确认删除',
                      danger: true,
                    },
                  })
                }
              >
                <Trash2 />
              </button>
            </>
          ) : (
            <button
              className="outline"
              disabled={busy || !store || !tracked}
              onClick={() => act({ path: path + '/fetch', message: '已提交取回任务' })}
            >
              <CloudDownload size={15} />
              取回本地
            </button>
          )}
        </div>
      </div>
      {b.remoteError && <div className="query-error">{b.remoteError}</div>}
      <details className="backup-manifest">
        <summary>备份清单</summary>
        <div className="backup-table-list">
          {b.tables.map((t) => (
            <span key={key(t)}>
              {label(t)} · {t.rows.toLocaleString()} 行
            </span>
          ))}
        </div>
        <code>文件　{b.id}.ddbak</code>
        <code>SHA-256　{b.sha256}</code>
        {b.local && <CheckDetails name="本地" check={b.localCheck} />}
        {tracked && <CheckDetails name="远端" check={b.remoteCheck} />}
        {tracked && b.remoteCheck?.status === 'unchecked' && b.remoteCheck.checkedAt && (
          <p>对象存储未返回完整 SHA-256。取回时会校验归档内容。</p>
        )}
      </details>
    </article>
  )
}

function PlanRow({ item: p, busy, store, act }: RowActions & { item: Plan }) {
  const path = 'backups/plans/' + p.id
  const unavailable = !p.connected || (p.remote && !store)
  return (
    <article className="backup-plan">
      <div className="backup-row">
        <div className="backup-name">
          <span className="db-box">
            <CalendarClock size={20} />
          </span>
          <div>
            <div className="backup-line">
              <strong>{p.sourceName}</strong>
              <span className={'status ' + (p.enabled ? 'green' : 'gray')}>
                {p.enabled ? '已启用' : '已暂停'}
              </span>
            </div>
            <span>
              每天 {p.at} · {p.scope === 'all' ? '整库' : p.tables.length + ' 张表'}
            </span>
          </div>
        </div>
        <div className="backup-scope">
          <strong>本机保留 {p.keep} 份</strong>
          <span>{p.remote ? '同步到对象存储' : '仅保存在本地'}</span>
        </div>
        <div className="backup-placement">
          <span>下次 {p.enabled && p.next ? formatTime(p.next) : '—'}</span>
          <span>上次 {p.last ? formatTime(p.last) : '—'}</span>
        </div>
        <div className="backup-actions">
          {p.enabled ? (
            <button
              className="outline"
              disabled={busy}
              onClick={() => act({ path: path + '/pause', message: '已暂停定时计划' })}
            >
              <Pause size={14} />
              暂停
            </button>
          ) : (
            <button
              className="outline"
              disabled={busy || unavailable}
              onClick={() =>
                act({
                  path: path + '/enable',
                  message: '已启用定时计划',
                  question: p.remote
                    ? {
                        title: '启用异地备份计划',
                        text: '每天 ' + p.at + ' 备份 ' + p.sourceName + ' 并自动上传。' + uploadWarning,
                        action: '确认启用',
                      }
                    : undefined,
                })
              }
            >
              <Play size={14} />
              启用
            </button>
          )}
          <button
            title="删除计划"
            className="icon"
            disabled={busy}
            onClick={() =>
              act({
                path,
                method: 'DELETE',
                message: '备份计划已删除',
                question: {
                  title: '删除备份计划',
                  text: '删除 ' + p.sourceName + ' 每天 ' + p.at + ' 的定时计划，保留已有备份。',
                  action: '确认删除',
                  danger: true,
                },
              })
            }
          >
            <Trash2 />
          </button>
        </div>
      </div>
      {!p.connected && <div className="warning">源库已断开。请使用原连接名和相同的连接配置重新接入。</div>}
      {p.remote && !store && <div className="warning">对象存储不可用，请检查配置。</div>}
      {p.error && <div className="query-error">{p.error}</div>}
      {p.scope === 'selected' && (
        <details className="backup-manifest">
          <summary>备份范围</summary>
          <div className="backup-table-list">
            {p.tables.map((t) => (
              <span key={key(t)}>{label(t)}</span>
            ))}
          </div>
        </details>
      )}
    </article>
  )
}

export function BackupPage({
  initialPlan,
  initialRestore,
  initialSource,
  sources,
  connect,
  toast,
  refreshSchema,
}: {
  initialPlan?: string
  initialRestore?: string
  initialSource?: string
  sources: Source[]
  connect: () => void
  toast: (text: string) => void
  refreshSchema: (id: string) => void
}) {
  const [state, setState] = useState<BackupState>()
  const [plans, setPlans] = useState(initialPlan !== undefined)
  const [sending, setSending] = useState(false)
  const [query, setQuery] = useState(initialPlan ?? '')
  const [dialog, setDialog] = useState<Dialog>()
  const [restore, setRestore] = useState<Backup>()
  const [error, setError] = useState('')
  const [loadError, setLoadError] = useState('')
  const seq = useRef(0)
  const archiveSearch = useRef<HTMLInputElement>(null)
  const refreshTarget = useRef('')
  const refresh = useRef(refreshSchema)
  useEffect(() => {
    refresh.current = refreshSchema
  }, [refreshSchema])
  const reload = useCallback(async () => {
    const version = ++seq.current
    try {
      const data = await api<BackupState>('backups')
      if (version === seq.current) {
        setState(data)
        setLoadError('')
        if (!data.active && refreshTarget.current) {
          refresh.current(refreshTarget.current)
          refreshTarget.current = ''
        }
      }
    } catch (e) {
      if (version === seq.current) setLoadError((e as Error).message)
    }
  }, [])
  useEffect(() => {
    void reload()
  }, [sources, reload])
  const active = state?.active
  useEffect(() => {
    const timer = window.setInterval(reload, active ? 1000 : 5000)
    return () => window.clearInterval(timer)
  }, [!!active, reload])
  const busy = sending || !!active
  const files = state?.backups || []
  const pinned = pinnedArchives(state?.restores || [])
  for (const id of state?.pinned || []) pinned.add(id)
  const schedules = state?.plans || []
  const local = files.filter((f) => f.local && f.localCheck?.status === 'verified')
  const damaged = files.filter((f) => checkFailed(f.localCheck) || checkFailed(f.remoteCheck)).length
  const pending = files.filter(
    (f) =>
      (f.local && (!f.localCheck || f.localCheck.status === 'unchecked')) ||
      (f.remote && !f.remoteCheck) ||
      f.remoteCheck?.status === 'unchecked',
  ).length
  const search = query.trim().toLowerCase()
  const matches = (f: Plan | Backup) =>
    !search ||
    [f.sourceName, f.id, ...(f.tables || []).map(label)].some((s) => s.toLowerCase().includes(search))
  const showFiles = files.filter(matches)
  const showPlans = schedules.filter(matches)
  function switchList(next: boolean) {
    setQuery('')
    setPlans(next)
  }
  async function run(op: Operation) {
    if (busy) return
    setSending(true)
    setError('')
    try {
      await api(op.path, op.method ? undefined : op.body || {}, undefined, op.method)
      setDialog(undefined)
      if (op.plans !== undefined) switchList(op.plans)
      toast(op.message)
      await reload()
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setSending(false)
    }
  }
  function act(op: Operation) {
    setError('')
    if (op.question) setDialog({ ...op, question: op.question })
    else void run(op)
  }
  function submit(spec: BackupSpec) {
    const recurring = !!spec.at
    const origin = sources.find((s) => s.id === spec.source)?.name || spec.source
    const scope = spec.scope === 'all' ? '全部普通表' : spec.tables.length + ' 张指定表'
    act({
      path: recurring ? 'backups/plans' : 'backups',
      body: spec,
      plans: recurring,
      message: recurring ? '计划已创建并启用' : '已提交备份',
      question: spec.remote
        ? {
            title: recurring ? '确认启用异地备份计划' : '确认上传异地副本',
            text:
              origin +
              ' · ' +
              scope +
              '。' +
              (recurring
                ? '每天 ' + spec.at + ' 备份并自动上传。'
                : '本次备份将同时保留本地文件和远端副本。') +
              uploadWarning,
            action: recurring ? '确认启用' : '确认上传',
          }
        : undefined,
    })
  }
  async function download(b: Backup) {
    setSending(true)
    setError('')
    try {
      await saveBackup(b)
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setSending(false)
    }
  }
  return (
    <main className="page sync-page backup-page">
      <div className="page-inner">
        <div className="page-title">
          <div>
            <h1>备份与恢复</h1>
            <p>
              {state
                ? '本机已核验 ' +
                  local.length +
                  ' 份 · ' +
                  size(local.reduce((n, f) => n + f.bytes, 0)) +
                  ' · ' +
                  schedules.filter((p) => p.enabled).length +
                  ' 个计划已启用'
                : '管理逻辑备份与定时计划'}
            </p>
          </div>
          <button className="icon" title="刷新备份" onClick={reload}>
            <RefreshCw />
          </button>
          <button className="outline" onClick={connect}>
            <Plus size={16} />
            新建连接
          </button>
        </div>
        {loadError && (
          <div className="query-error" role="alert">
            {loadError}
            <button className="plain" onClick={reload}>
              重试
            </button>
          </div>
        )}
        {!state ? (
          !loadError && (
            <div className="nothing">
              <LoaderCircle size={17} className="spin" />
              正在读取备份清单
            </div>
          )
        ) : (
          <>
            <BackupForm
              initialSource={initialSource}
              sources={sources}
              state={state}
              busy={busy}
              submit={submit}
            />
            <div className="sync-card backup-protection">
              <ShieldCheck size={19} />
              <div>
                <strong>高风险操作前备份</strong>
                <p>
                  开启后，全量同步、比对修复和结构变更前备份受影响的表。MySQL、PostgreSQL 和 SQLite
                  的工单执行及覆盖恢复始终先备份。ClickHouse 和 Doris 直写工单不提供保护备份。
                </p>
              </div>
              <fieldset className="backup-toggle" disabled={busy}>
                <Toggle
                  label="高风险操作前备份"
                  on={state.protectWrites}
                  set={(enabled) => {
                    if (!busy)
                      act({
                        path: 'backups/protection',
                        body: { enabled },
                        message: enabled ? '已开启保护备份' : '已关闭可选保护备份',
                      })
                  }}
                />
              </fieldset>
            </div>
            {!dialog && error && (
              <div className="query-error" role="alert">
                {error}
              </div>
            )}
            {active ? (
              <div role="status" className="backup-event">
                <LoaderCircle className="spin" size={16} />
                {activities[active.kind] || '处理中'} · {active.sourceName}
                {active.table ? ' · ' + active.table : ''} · {(active.rows || 0).toLocaleString()} 行
              </div>
            ) : (
              state.last && (
                <div role="status" className={'backup-event ' + (state.last.error ? 'error' : 'success')}>
                  {!state.last.error && <CheckCircle2 size={15} />}
                  {formatTime(state.last.at)}　{state.last.error || state.last.message || '执行完成'}
                </div>
              )
            )}
            {state.checkSaveFailed && (
              <div className="query-error" role="alert">
                核验结果未能落盘，请检查备份目录权限和可用空间。
              </div>
            )}
            {damaged > 0 && (
              <div className="query-error" role="alert">
                {damaged}{' '}
                份归档存在缺失、损坏或状态未知的副本。请核对存储位置与权限，确认可恢复后再清理其他副本。
              </div>
            )}
            {pending > 0 && (
              <div className="warning" role="status">
                {pending} 份归档有未核验的副本。后台按批检查，未取得完整 SHA-256 的远端副本不计入可用归档。
              </div>
            )}
            <RestoreHistory
              initialId={initialRestore}
              runs={state.restores || []}
              files={files}
              refresh={reload}
              locate={(id) => {
                setPlans(false)
                setQuery(id)
                archiveSearch.current?.focus()
              }}
            />
            <div className="sync-card backup-index">
              <div className="backup-tabs">
                <div className="result-tabs">
                  <button
                    aria-label="备份文件"
                    aria-pressed={!plans}
                    className={!plans ? 'active' : ''}
                    onClick={() => switchList(false)}
                  >
                    <FileArchive size={16} />
                    备份文件 <span>{files.length}</span>
                  </button>
                  <button
                    aria-label="定时计划"
                    aria-pressed={plans}
                    className={plans ? 'active' : ''}
                    onClick={() => switchList(true)}
                  >
                    <CalendarClock size={16} />
                    定时计划 <span>{schedules.length}</span>
                  </button>
                </div>
                <div className="grow" />
                <SearchBox
                  label="搜索连接、表名或 ID"
                  value={query}
                  change={setQuery}
                  inputRef={archiveSearch}
                />
              </div>
              {plans
                ? showPlans.map((p) => (
                    <PlanRow key={p.id} item={p} busy={busy} store={state.store.configured} act={act} />
                  ))
                : showFiles.map((b) => (
                    <FileRow
                      key={b.id}
                      item={b}
                      pinned={pinned.has(b.id)}
                      busy={busy}
                      store={state.store.configured}
                      act={act}
                      restore={() => setRestore(b)}
                      download={() => void download(b)}
                    />
                  ))}
              {!(plans ? showPlans : showFiles).length && (
                <div className="backup-empty">
                  {plans ? <CalendarClock /> : <FileArchive />}
                  <h2>{search ? '没有匹配的记录' : plans ? '暂无定时计划' : '暂无备份文件'}</h2>
                  {search ? (
                    <button className="plain" onClick={() => setQuery('')}>
                      清除搜索
                    </button>
                  ) : (
                    <p>
                      {plans
                        ? '选择每日定时并设置执行时间和保留份数。'
                        : '选择源库和备份范围，点击「立即备份」生成首份归档。'}
                    </p>
                  )}
                </div>
              )}
            </div>
          </>
        )}
        {dialog && (
          <Modal
            title={dialog.question.title}
            close={() => {
              if (!sending) {
                setDialog(undefined)
                setError('')
              }
            }}
          >
            <div className="modal-body backup-question">
              <p>{dialog.question.text}</p>
              {error && (
                <div className="query-error" role="alert">
                  {error}
                </div>
              )}
            </div>
            <div className="modal-footer">
              <button
                className="outline"
                disabled={sending}
                onClick={() => {
                  setDialog(undefined)
                  setError('')
                }}
              >
                取消
              </button>
              <button
                className={'primary' + (dialog.question.danger ? ' danger-bg' : '')}
                disabled={busy}
                onClick={() => void run(dialog)}
              >
                {sending && <LoaderCircle size={15} className="spin" />}
                {dialog.question.action}
              </button>
            </div>
          </Modal>
        )}
        {restore && (
          <BackupRestore
            backup={restore}
            sources={sources}
            busy={busy}
            close={() => setRestore(undefined)}
            done={(id) => {
              setRestore(undefined)
              refreshTarget.current = id
              toast('已提交恢复，完成后请核对数据')
              setError('')
              void reload()
            }}
          />
        )}
      </div>
    </main>
  )
}
