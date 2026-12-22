import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  AlertTriangle,
  Check,
  CircleCheck,
  CircleX,
  Activity,
  Download,
  KeyRound,
  Link2,
  LoaderCircle,
  Pencil,
  Plus,
  Search,
  Trash2,
  Upload,
  X,
} from 'lucide-react'
import { api, apiText, engines, Source } from './model'
import { DbIcon, Modal, Toggle } from './ui'
import { Confirm } from './Dialogs'
import {
  Asset,
  assetToDraft,
  AssetBook,
  AssetDraft,
  blankAsset,
  defaultPorts,
  Environment,
  environmentColor,
  environmentLabel,
  environmentOrder,
} from './assets'
import './assets.css'

const envColor = environmentColor

function when(v?: string) {
  if (!v) return '尚未检测'
  const d = new Date(v)
  return d.toLocaleString('zh-CN', { hour12: false })
}

function healthLabel(a: Asset, on: boolean) {
  if (on) return '在线'
  return a.health === 'error' ? '异常' : '离线'
}

function healthClass(a: Asset, on: boolean) {
  return on ? 'on' : a.health === 'error' ? 'err' : 'off'
}

function latency(ms?: number) {
  if (ms == null) return ''
  return ms >= 1000 ? (ms / 1000).toFixed(2) + ' s' : Math.round(ms) + ' ms'
}

export function AssetsPage({
  sources,
  open,
  monitor,
  toast,
  refreshSources,
  goTo,
  disconnect,
  newConnection,
}: {
  sources: Source[]
  open: (s: Source) => void
  monitor: (s: Source) => void
  toast: (text: string) => void
  refreshSources: () => Promise<void>
  // Shortcuts hand a source to the owning page instead of duplicating its UI
  // here; the asset list stays the single place connections are maintained.
  goTo: (page: 'alerts' | 'backup' | 'inspection', sourceId: string) => void
  disconnect: (s: Source) => void
  newConnection: () => void
}) {
  const [book, setBook] = useState<AssetBook>()
  const [error, setError] = useState('')
  const [filter, setFilter] = useState<'all' | Environment>('all')
  const [query, setQuery] = useState('')
  const [picked, setPicked] = useState<string[]>([])
  const [editing, setEditing] = useState<{ draft: AssetDraft; id?: string; hasSecret: boolean }>()
  const [deleting, setDeleting] = useState<Asset>()
  const [importing, setImporting] = useState(false)
  const [busy, setBusy] = useState('')
  const [passwordFor, setPasswordFor] = useState<Asset>()
  const request = useRef<AbortController>()

  const load = useCallback(async () => {
    request.current?.abort()
    const ctrl = (request.current = new AbortController())
    try {
      const fresh = await api<AssetBook>('assets', undefined, ctrl.signal)
      if (!ctrl.signal.aborted) {
        setBook(fresh)
        setError('')
      }
    } catch (e) {
      if (!ctrl.signal.aborted) setError((e as Error).message)
    }
  }, [])

  useEffect(() => {
    load()
    return () => request.current?.abort()
  }, [load])

  const assets = book?.assets ?? []
  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase()
    return assets.filter((a) => {
      if (filter !== 'all' && a.environment !== filter) return false
      if (!q) return true
      return [a.name, a.host, a.database, a.owner, ...a.tags].some((v) =>
        (v || '').toLowerCase().includes(q),
      )
    })
  }, [assets, filter, query])

  const grouped = environmentOrder
    .map((env) => ({ env, list: filtered.filter((a) => a.environment === env) }))
    .filter((g) => g.list.length > 0)

  const online = (a: Asset) => sources.some((s) => s.id === a.sourceId)

  // Built-in demos and one-off connections that were never saved as an asset
  // still need a home: they are the way new users see the platform work, and
  // the old 数据源 page listed them. They are kept apart from the asset list so
  // "one database, one record" is not undermined by duplicates.
  const transient = useMemo(() => {
    const known = new Set(assets.map((a) => a.sourceId).filter(Boolean))
    const q = query.trim().toLowerCase()
    return sources
      .filter((s) => !known.has(s.id))
      .filter((s) => !q || [s.name, s.kind, s.database].some((v) => (v || '').toLowerCase().includes(q)))
  }, [sources, assets, query])

  async function act(label: string, run: () => Promise<void>) {
    setBusy(label)
    try {
      await run()
    } catch (e) {
      toast((e as Error).message)
    } finally {
      setBusy('')
      load()
    }
  }

  async function connect(a: Asset, password = '') {
    await act('connect-' + a.id, async () => {
      await api<Source>('assets/' + a.id + '/connect', { password })
      await refreshSources()
      toast('已连接 ' + a.name)
    })
  }

  function togglePick(id: string) {
    setPicked((p) => (p.includes(id) ? p.filter((x) => x !== id) : [...p, id]))
  }

  async function checkAll() {
    await act('check-all', async () => {
      const ids = filtered.map((a) => a.id)
      const res = await api<{ total: number; ok: number }>('assets/check', { ids })
      toast(
        res.ok === res.total
          ? '全部 ' + res.total + ' 个资产连接正常'
          : res.ok + '/' + res.total + ' 个正常，其余请看卡片上的错误',
      )
    })
  }

  const staleCount = assets.filter((a) => a.secretStale).length
  const failingCount = assets.filter((a) => a.lastError).length

  return (
    <main className="assets-page">
      <div className="assets-head">
        <div>
          <h1>数据源</h1>
          <p>
            一个数据库只维护一份资产信息，同步、监控、告警、备份和巡检都引用这里。凭据加密保存，重启后自动重连。
          </p>
        </div>
        <div className="assets-actions">
          <button onClick={() => setImporting(true)} title="批量导入 CSV 或 JSON">
            <Upload size={15} /> 批量导入
          </button>
          <button onClick={() => window.open('/api/assets/export', '_blank')} title="导出为 CSV">
            <Download size={15} /> 导出
          </button>
          <button disabled={!!busy || filtered.length === 0} onClick={checkAll} title="检测当前筛选结果的连通性">
            {busy === 'check-all' ? (
              <LoaderCircle className="spin" size={15} />
            ) : (
              <Activity size={15} />
            )}
            批量检测
          </button>
          <button
            disabled={!!busy}
            onClick={() => act('reconnect', async () => {
              const report = await api<{ ok: number; failed?: unknown[] }>('assets/reconnect', {})
              await refreshSources()
              toast(
                report.ok > 0
                  ? '已重连 ' + report.ok + ' 个资产'
                  : '没有可重连的资产，请检查下方错误',
              )
            })}
            title="重连所有已保存密码的离线资产"
          >
            {busy === 'reconnect' ? <LoaderCircle className="spin" size={15} /> : <Link2 size={15} />}
            一键重连
          </button>
          {/* A throwaway connection is still the fastest way to look at a
              database you do not want on record, so it keeps its own entry. */}
          <button onClick={newConnection} title="临时连接，不保存凭据">
            <Link2 size={15} /> 新建连接
          </button>
          <button className="primary" onClick={() => setEditing({ draft: blankAsset, hasSecret: false })}>
            <Plus size={16} /> 新建资产
          </button>
        </div>
      </div>

      {book?.warning && (
        <div className="asset-notice">
          <AlertTriangle size={16} />
          <div>{book.warning}</div>
        </div>
      )}
      {book?.restore && (
        <div className={'asset-notice' + (book.restore.failed?.length ? '' : ' ok')}>
          {book.restore.failed?.length ? <AlertTriangle size={16} /> : <CircleCheck size={16} />}
          <div>
            启动时自动重连 {book.restore.ok}/{book.restore.total} 个资产
            {book.restore.skipped ? '，' + book.restore.skipped + ' 个未启用自动连接' : ''}
            {book.restore.failed?.length ? '，以下资产未连上：' : '。'}
            {!!book.restore.failed?.length && (
              <ul>
                {book.restore.failed.map((f) => (
                  <li key={f.asset}>
                    {f.asset}：{f.error}
                  </li>
                ))}
              </ul>
            )}
          </div>
        </div>
      )}
      {(staleCount > 0 || failingCount > 0) && (
        <div className="asset-notice">
          <AlertTriangle size={16} />
          <div>
            {staleCount > 0 && <span>{staleCount} 个资产的密码需要重新验证。 </span>}
            {failingCount > 0 && <span>{failingCount} 个资产最近一次连接失败，请查看卡片上的错误。</span>}
          </div>
        </div>
      )}
      {error && (
        <div className="asset-notice">
          <CircleX size={16} />
          <div>{error}</div>
        </div>
      )}

      <div className="asset-toolbar">
        <div className="tabs">
          <button className={filter === 'all' ? 'on' : ''} onClick={() => setFilter('all')}>
            全部 {assets.length}
          </button>
          {environmentOrder.map((env) => {
            const n = assets.filter((a) => a.environment === env).length
            return (
              <button key={env} className={filter === env ? 'on' : ''} onClick={() => setFilter(env)}>
                {environmentLabel[env]} {n}
              </button>
            )
          })}
        </div>
        <div className="searches">
          <Search size={15} color="#8492a8" />
          <input
            type="search"
            placeholder="搜索名称、地址、负责人、标签"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
          />
        </div>
      </div>

      {assets.length === 0 && (
        <div className="asset-empty">
          <b>还没有保存的数据库资产</b>
          新建资产后连接凭据会加密落盘，服务重启会自动重连，告警和同步任务也随之恢复。
          <br />
          也可以从现有 DBeaver 或 Excel 导出的清单批量导入。
        </div>
      )}

      {grouped.map(({ env, list }) => (
        <section className="asset-group" key={env}>
          <div className="asset-group-head">
            <span className="dot" style={{ background: envColor[env] }} />
            <b>{environmentLabel[env]}</b>
            <span className="count">{list.length} 个</span>
            <span className="online">{list.filter(online).length} 个在线</span>
          </div>
          <div className="asset-cards">
            {list.map((a) => {
              const on = online(a)
              const prod = a.environment === 'production'
              return (
                <div
                  className={
                    'asset-card' +
                    (picked.includes(a.id) ? ' picked' : '') +
                    (prod ? ' production' : '')
                  }
                  key={a.id}
                >
                  <div className="asset-card-top">
                    <input
                      type="checkbox"
                      aria-label={'选择 ' + a.name}
                      checked={picked.includes(a.id)}
                      onChange={() => togglePick(a.id)}
                    />
                    <div className="db-box">
                      <DbIcon kind={a.kind} size={18} />
                    </div>
                    <div className="grow">
                      <strong title={a.name}>
                        {a.name}
                        {prod && <em className="prod-badge">生产</em>}
                      </strong>
                      <small>
                        {engines[a.kind]} · {a.host}:{a.port}
                        {a.kind === 'redis' ? ' / DB ' + a.database : ' / ' + a.database}
                        {a.version ? ' · ' + a.version : ''}
                      </small>
                    </div>
                    <span className={'asset-state ' + healthClass(a, on)}>
                      {healthLabel(a, on)}
                    </span>
                  </div>
                  <div className="asset-meta">
                    <span>{a.writable ? '可写' : '只读'}</span>
                    <span>{a.tls ? 'TLS' : '未启用 TLS'}</span>
                    {a.lastLatencyMs ? <span>延迟 {latency(a.lastLatencyMs)}</span> : null}
                    {a.business && <span>业务 {a.business}</span>}
                    {a.project && <span>项目 {a.project}</span>}
                    {a.owner && <span>负责人 {a.owner}</span>}
                    {a.lastCheck && <span>检测 {when(a.lastCheck)}</span>}
                    {a.autoConnect && <span>随服务启动</span>}
                    {a.hasSecret && <span>{a.secretStale ? '密码待验证' : '已保存密码'}</span>}
                  </div>
                  {a.tags.length > 0 && (
                    <div className="asset-tags">
                      {a.tags.map((t) => (
                        <span key={t}>{t}</span>
                      ))}
                    </div>
                  )}
                  {a.note && <div className="asset-meta">{a.note}</div>}
                  {a.lastError && <div className="asset-err">{a.lastError}</div>}
                  <div className="asset-card-foot">
                    {on ? (
                      <>
                        <button
                          className="primary"
                          onClick={() => {
                            const src = sources.find((s) => s.id === a.sourceId)
                            if (src) open(src)
                          }}
                        >
                          工作台
                        </button>
                        <button
                          onClick={() => {
                            const src = sources.find((s) => s.id === a.sourceId)
                            if (src) monitor(src)
                          }}
                        >
                          监控
                        </button>
                        <button onClick={() => goTo('alerts', a.sourceId!)} title="配置告警规则">
                          告警
                        </button>
                        <button onClick={() => goTo('backup', a.sourceId!)} title="备份与恢复">
                          备份
                        </button>
                        <button onClick={() => goTo('inspection', a.sourceId!)} title="DBA 巡检">
                          巡检
                        </button>
                      </>
                    ) : (
                      <>
                        <button
                          className="primary"
                          disabled={!!busy}
                          onClick={() => {
                            if (a.hasSecret && !a.secretStale) connect(a)
                            else setPasswordFor(a)
                          }}
                        >
                          {busy === 'connect-' + a.id
                            ? '连接中…'
                            : a.hasSecret && !a.secretStale
                              ? '连接'
                              : '输入密码连接'}
                        </button>
                        <button
                          onClick={() =>
                            act('check-' + a.id, async () => {
                              await api('assets/' + a.id + '/check', {})
                              toast(a.name + ' 连接正常')
                            })
                          }
                        >
                          检测
                        </button>
                        <span className="offline-hint">连接后可进入各功能区</span>
                      </>
                    )}
                    <div className="grow" />
                    <button
                      onClick={() => setEditing({ draft: assetToDraft(a), id: a.id, hasSecret: a.hasSecret })}
                    >
                      <Pencil size={14} /> 编辑
                    </button>
                    <button className="danger" title={'删除 ' + a.name} onClick={() => setDeleting(a)}>
                      <Trash2 size={14} />
                    </button>
                  </div>
                </div>
              )
            })}
          </div>
        </section>
      ))}

      {assets.length > 0 && filtered.length === 0 && (
        <div className="asset-empty">没有匹配的资产，换个关键词或切换分组试试。</div>
      )}

      {transient.length > 0 && (
        <section className="asset-group transient">
          <div className="asset-group-head">
            <span className="dot" style={{ background: 'var(--muted)' }} />
            <b>临时连接</b>
            <span className="count">{transient.length} 个</span>
            <span className="online">含内置示例，未保存为资产</span>
          </div>
          <div className="list">
            {transient.map((s) => (
              <div className="record source-record" key={s.id}>
                <div className="db-box">
                  <DbIcon kind={s.kind} size={23} />
                </div>
                <div>
                  <strong>{s.name}</strong>
                  <p>
                    {engines[s.kind]} · {s.kind === 'redis' ? 'DB ' : ''}
                    {s.database} ·{' '}
                    {s.syncOnly ? '同步专用示例' : s.demo ? '本地示例' : s.tls ? 'TLS' : '未启用 TLS'}
                  </p>
                </div>
                <span className={'status ' + (s.writable ? 'orange' : 'green')}>
                  {s.writable ? '可写' : '只读'}
                </span>
                <div className="grow" />
                {!s.demo && (
                  <button className="plain danger" onClick={() => disconnect(s)}>
                    断开
                  </button>
                )}
                <button className="outline" onClick={() => monitor(s)}>
                  实时监控
                </button>
                <button className="outline" onClick={() => open(s)}>
                  打开工作台
                </button>
              </div>
            ))}
          </div>
          <p className="hint">
            这些连接不落盘，服务重启后需要重新输入凭据。想让它自动重连，请用「新建资产」保存一次。
          </p>
        </section>
      )}

      {picked.length > 0 && (
        <BulkBar
          count={picked.length}
          onClear={() => setPicked([])}
          onApply={async (payload) => {
            await act('bulk', async () => {
              const res = await api<{ changed: number }>('assets/bulk', { ids: picked, ...payload })
              toast('已更新 ' + res.changed + ' 个资产')
              setPicked([])
            })
          }}
          busy={busy === 'bulk'}
        />
      )}

      {editing && (
        <AssetForm
          draft={editing.draft}
          id={editing.id}
          hasSecret={editing.hasSecret}
          close={() => setEditing(undefined)}
          save={async (draft: AssetDraft, password: string, clearSecret: boolean, confirmWrite: boolean) => {
            await act('save', async () => {
              await api(editing.id ? 'assets/' + editing.id : 'assets', {
                ...draft,
                id: editing.id,
                password,
                clearSecret,
                confirmWrite,
              }, undefined, editing.id ? 'PUT' : 'POST')
              toast(editing.id ? '已保存修改' : '已创建资产 ' + draft.name)
              setEditing(undefined)
            })
          }}
        />
      )}

      {passwordFor && (
        <PasswordPrompt
          asset={passwordFor}
          close={() => setPasswordFor(undefined)}
          submit={async (pw, keep) => {
            await act('connect-' + passwordFor.id, async () => {
              await api('assets/' + passwordFor.id + '/connect', { password: pw, keep })
              await refreshSources()
              toast('已连接 ' + passwordFor.name)
              setPasswordFor(undefined)
            })
          }}
        />
      )}

      {deleting && (
        <Confirm
          title="删除资产"
          text={
            '确认删除 ' + deleting.name + '？保存的密码会被一并清除，关联的同步任务和告警规则将失去连接。已生成的备份和巡检记录不受影响。'
          }
          close={() => setDeleting(undefined)}
          proceed={async () => {
            await act('delete', async () => {
              await api('assets/' + deleting.id, undefined, undefined, 'DELETE')
              await refreshSources()
              toast('已删除 ' + deleting.name)
              setDeleting(undefined)
            })
          }}
        />
      )}

      {importing && (
        <ImportDialog
          close={() => setImporting(false)}
          done={async (summary) => {
            await refreshSources()
            toast('导入完成：新增 ' + summary.created + '，更新 ' + summary.updated)
            setImporting(false)
            load()
          }}
        />
      )}
    </main>
  )
}

function BulkBar({
  count,
  onClear,
  onApply,
  busy,
}: {
  count: number
  onClear: () => void
  onApply: (p: { environment?: string; owner?: string; addTags?: string[]; autoConnect?: boolean }) => void
  busy: boolean
}) {
  const [env, setEnv] = useState('')
  const [owner, setOwner] = useState('')
  const [tags, setTags] = useState('')
  return (
    <div className="bulk-bar">
      <span>已选 {count} 个</span>
      <select value={env} onChange={(e) => setEnv(e.target.value)} aria-label="批量设置环境">
        <option value="">环境不变</option>
        {environmentOrder.map((k) => (
          <option key={k} value={k}>
            设为{environmentLabel[k]}
          </option>
        ))}
      </select>
      <input
        placeholder="负责人"
        value={owner}
        onChange={(e) => setOwner(e.target.value)}
        aria-label="批量设置负责人"
      />
      <input
        placeholder="追加标签，逗号分隔"
        value={tags}
        onChange={(e) => setTags(e.target.value)}
        aria-label="批量追加标签"
      />
      <button
        disabled={busy}
        onClick={() =>
          onApply({
            environment: env || undefined,
            owner: owner.trim() || undefined,
            addTags: tags
              .split(/[,，]/)
              .map((t) => t.trim())
              .filter(Boolean),
          })
        }
      >
        {busy ? '应用中…' : '应用'}
      </button>
      <button className="ghost" disabled={busy} onClick={() => onApply({ autoConnect: true })}>
        设为自动连接
      </button>
      <button className="ghost" disabled={busy} onClick={() => onApply({ autoConnect: false })}>
        取消自动连接
      </button>
      <button className="ghost" onClick={onClear}>
        取消选择
      </button>
    </div>
  )
}

function TagInput({
  tags,
  set,
  disabled,
}: {
  tags: string[]
  set: (t: string[]) => void
  disabled?: boolean
}) {
  const [text, setText] = useState('')
  function add() {
    const v = text.trim()
    if (!v) return
    if (!tags.some((t) => t.toLowerCase() === v.toLowerCase())) set([...tags, v])
    setText('')
  }
  return (
    <div className={'tag-input' + (disabled ? ' disabled' : '')}>
      {tags.map((t) => (
        <span className="chip" key={t}>
          {t}
          <button type="button" aria-label={'移除标签 ' + t} onClick={() => set(tags.filter((x) => x !== t))}>
            <X size={12} />
          </button>
        </span>
      ))}
      <input
        placeholder={tags.length ? '继续添加' : '如 核心、订单、只读'}
        value={text}
        maxLength={20}
        onChange={(e) => setText(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === 'Enter' || e.key === ',' || e.key === '，') {
            e.preventDefault()
            add()
          } else if (e.key === 'Backspace' && !text && tags.length) {
            set(tags.slice(0, -1))
          }
        }}
        onBlur={add}
      />
    </div>
  )
}

function AssetForm({
  draft,
  id,
  hasSecret,
  close,
  save,
}: {
  draft: AssetDraft
  id?: string
  hasSecret: boolean
  close: () => void
  save: (d: AssetDraft, password: string, clearSecret: boolean, confirmWrite: boolean) => Promise<void>
}) {
  const [form, setForm] = useState(draft)
  const [password, setPassword] = useState('')
  const [clear, setClear] = useState(false)
  const [confirmWrite, setConfirmWrite] = useState(
    // A production asset that is already writable was confirmed when it was
    // last saved; asking again on every unrelated edit just trains people to
    // click through it. Any switch into production re-arms the checkbox.
    draft.environment === 'production' && draft.writable,
  )
  const [warn, setWarn] = useState('')
  const [busy, setBusy] = useState(false)
  function update(p: Partial<AssetDraft>) {
    // Leaving production or falling back to read-only drops the acknowledgement
    // so it can never be carried into a different blast radius.
    if (
      (p.environment && p.environment !== 'production') ||
      (p.writable === false)
    ) {
      setConfirmWrite(false)
    }
    setWarn('')
    setForm({ ...form, ...p })
  }
  const secretKept = hasSecret && !clear && !password
  return (
    <Modal title={id ? '编辑资产' : '新建资产'} close={close} wide>
      <form
        className="asset-form"
        onSubmit={async (e) => {
          e.preventDefault()
          if (form.writable && form.environment === 'production' && !confirmWrite) {
            setWarn('生产环境开启写入需要先勾选下方确认')
            return
          }
          setBusy(true)
          try {
            await save(form, password, clear, confirmWrite)
          } finally {
            setBusy(false)
          }
        }}
        autoComplete="off"
      >
        <fieldset disabled={busy} className="modal-body form-body">
          <label>
            资产名称
            <input
              autoFocus
              required
              maxLength={48}
              placeholder="如 订单库-生产"
              value={form.name}
              onChange={(e) => update({ name: e.target.value })}
            />
          </label>
          <label>
            环境分组
            <div className="env-pick">
              {environmentOrder.map((env) => (
                <button
                  key={env}
                  type="button"
                  className={form.environment === env ? 'on' : ''}
                  onClick={() => update({ environment: env })}
                >
                  {environmentLabel[env]}
                </button>
              ))}
            </div>
          </label>
          <div className="engine-options">
            {(Object.keys(defaultPorts) as AssetDraft['kind'][]).map((kind) => (
              <button
                key={kind}
                type="button"
                className={form.kind === kind ? 'selected' : ''}
                onClick={() =>
                  update({
                    kind,
                    port: defaultPorts[kind],
                    database: kind === 'redis' ? '0' : '',
                  })
                }
              >
                <DbIcon kind={kind} size={20} />
                {engines[kind]}
                {form.kind === kind && <Check size={15} />}
              </button>
            ))}
          </div>
          <div className="form-row address">
            <label>
              主机地址
              <input
                required
                placeholder="主机名或 IP"
                autoCapitalize="none"
                value={form.host}
                onChange={(e) => update({ host: e.target.value.trim() })}
              />
            </label>
            <label>
              端口
              <input
                type="number"
                min="1"
                max="65535"
                required
                value={form.port || ''}
                onChange={(e) => update({ port: +e.target.value })}
              />
            </label>
          </div>
          <div className="form-row">
            <label>
              用户名
              <input
                required={form.kind !== 'redis'}
                placeholder={form.kind === 'redis' ? '可选' : '数据库用户'}
                value={form.user}
                onChange={(e) => update({ user: e.target.value })}
              />
            </label>
            <label>
              密码
              <div className="password">
                <input
                  type="password"
                  autoComplete="new-password"
                  placeholder={secretKept ? '已保存，留空则不修改' : '数据库密码'}
                  value={password}
                  onChange={(e) => {
                    setPassword(e.target.value)
                    if (e.target.value) setClear(false)
                  }}
                />
              </div>
            </label>
          </div>
          <label>
            {form.kind === 'redis' ? 'DB 编号' : '数据库名'}
            <input
              required
              type={form.kind === 'redis' ? 'number' : 'text'}
              min={0}
              value={form.database}
              onChange={(e) => update({ database: e.target.value })}
            />
          </label>
          <div className="form-row">
            <label>
              业务系统
              <input
                maxLength={48}
                placeholder="如 订单中心"
                value={form.business}
                onChange={(e) => update({ business: e.target.value })}
              />
            </label>
            <label>
              所属项目
              <input
                maxLength={48}
                placeholder="如 电商中台"
                value={form.project}
                onChange={(e) => update({ project: e.target.value })}
              />
            </label>
          </div>
          <label>
            业务标签
            <TagInput tags={form.tags} set={(tags) => update({ tags })} />
          </label>
          <div className="form-row">
            <label>
              负责人
              <input
                maxLength={48}
                placeholder="如 张三"
                value={form.owner}
                onChange={(e) => update({ owner: e.target.value })}
              />
            </label>
            <label>
              备注
              <input
                maxLength={200}
                placeholder="用途、变更窗口等"
                value={form.note}
                onChange={(e) => update({ note: e.target.value })}
              />
            </label>
          </div>
          <div className="switches">
            <div>
              TLS 验证
              <Toggle label="TLS 验证" on={form.tls} set={(tls) => update({ tls })} />
            </div>
            <div>
              只读模式
              <Toggle label="只读模式" on={!form.writable} set={(on) => update({ writable: !on })} />
            </div>
            <div>
              随服务启动自动连接
              <Toggle
                label="自动连接"
                on={form.autoConnect}
                set={(on) => update({ autoConnect: on })}
              />
            </div>
          </div>
          {hasSecret && (
            <div className="secret-note">
              <KeyRound size={14} />
              <span>已保存密码，保存在服务端的加密存储中。</span>
              <div className="grow" />
              <label style={{ display: 'flex', gap: 6, alignItems: 'center', fontSize: 12.5 }}>
                <input type="checkbox" checked={clear} onChange={(e) => setClear(e.target.checked)} />
                清除已保存密码
              </label>
            </div>
          )}
          {form.writable && (
            <div className={form.environment === 'production' ? 'warning danger' : 'warning'}>
              已允许写入。每条写命令仍需二次确认；生产库建议保持只读，变更走工单。
            </div>
          )}
          {form.writable && form.environment === 'production' && (
            <label className="prod-confirm">
              <input
                type="checkbox"
                checked={confirmWrite}
                onChange={(e) => setConfirmWrite(e.target.checked)}
              />
              <span>
                我确认这是一套<strong>生产库</strong>，开启写入后平台将允许直接执行变更语句。
              </span>
            </label>
          )}
          {warn && <div className="form-alert">{warn}</div>}
          <p className="hint">
            密码使用本地密钥加密后写入状态目录。能读取该目录的人可以解密，请配合整盘加密和文件权限使用。
          </p>
        </fieldset>
        <div className="modal-footer">
          <button className="outline" type="button" onClick={close}>
            取消
          </button>
          <button className="primary" disabled={busy}>
            {busy ? '保存中…' : '保存'}
          </button>
        </div>
      </form>
    </Modal>
  )
}

function PasswordPrompt({
  asset,
  close,
  submit,
}: {
  asset: Asset
  close: () => void
  submit: (password: string, keep: boolean) => Promise<void>
}) {
  const [password, setPassword] = useState('')
  const [keep, setKeep] = useState(true)
  const [busy, setBusy] = useState(false)
  return (
    <Modal title={'连接 ' + asset.name} close={close}>
      <form
        onSubmit={async (e) => {
          e.preventDefault()
          setBusy(true)
          try {
            await submit(password, keep)
          } finally {
            setBusy(false)
          }
        }}
      >
        <div className="modal-body form-body">
          <p className="hint">
            {asset.hasSecret
              ? '保存的密码未能通过验证，请重新输入。'
              : '该资产还没有保存密码，输入后可用于自动重连。'}
          </p>
          <label>
            密码
            <input
              autoFocus
              type="password"
              autoComplete="current-password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
            />
          </label>
          <div className="switches">
            <div>
              保存密码以便自动重连
              <Toggle label="保存密码" on={keep} set={setKeep} />
            </div>
          </div>
        </div>
        <div className="modal-footer">
          <button className="outline" type="button" onClick={close}>
            取消
          </button>
          <button className="primary" disabled={busy}>
            {busy ? '连接中…' : '连接'}
          </button>
        </div>
      </form>
    </Modal>
  )
}

function ImportDialog({
  close,
  done,
}: {
  close: () => void
  done: (s: { created: number; updated: number }) => void
}) {
  const [text, setText] = useState('')
  const [busy, setBusy] = useState(false)
  const [result, setResult] = useState<{
    created: number
    updated: number
    problems?: { row: string; error: string }[]
  }>()
  const [error, setError] = useState('')
  const file = useRef<HTMLInputElement>(null)
  const template =
    'name,kind,environment,host,port,user,database,tls,writable,tags,business,project,owner,note,autoConnect\n' +
    '订单库-生产,postgres,production,10.0.0.10,5432,app,orders,true,false,核心|订单,订单中心,电商中台,张三,订单主库,true\n'
  // Excel is uploaded as raw bytes rather than text: the workbook is a zip, so
  // reading it with File.text() would corrupt it.
  async function pick(f: File) {
    setError('')
    if (!/\.xlsx$/i.test(f.name)) {
      setText(await f.text())
      return
    }
    setBusy(true)
    try {
      const res = await apiText<{
        created: number
        updated: number
        problems?: { row: string; error: string }[]
      }>('assets/import/xlsx', await f.arrayBuffer(), 'application/octet-stream')
      setResult(res)
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setBusy(false)
    }
  }
  return (
    <Modal title="批量导入资产" close={close} wide>
      <div className="modal-body form-body">
        <p className="hint">
          支持 CSV、JSON 和 Excel(.xlsx)。第一行为表头，列顺序不限。<b>environment</b> 取
          production/staging/testing/development；<b>tags</b> 用竖线分隔；密码不会从文件中导入，导入后请逐个补充。
          已存在的同名资产会被更新，不会重复创建。
        </p>
        <div style={{ display: 'flex', gap: 8 }}>
          <button className="outline" type="button" onClick={() => file.current?.click()}>
            <Upload size={15} /> 选择文件
          </button>
          <button className="outline" type="button" onClick={() => setText(template)}>
            填入示例
          </button>
          <input
            ref={file}
            type="file"
            accept=".csv,.json,.xlsx,text/csv,application/json,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
            hidden
            onChange={(e) => {
              const f = e.target.files?.[0]
              if (f) void pick(f)
            }}
          />
        </div>
        <textarea
          className="import-area"
          placeholder="粘贴 CSV 或 JSON"
          value={text}
          onChange={(e) => setText(e.target.value)}
        />
        {error && <div className="query-error">{error}</div>}
        {result && (
          <div className="import-summary">
            <b>导入完成</b>：新增 {result.created}，更新 {result.updated}
            {result.problems?.length ? '，' + result.problems.length + ' 行失败' : ''}。
            {!!result.problems?.length && (
              <ul className="import-problems">
                {result.problems.map((p) => (
                  <li key={p.row}>
                    第 {p.row} 行：{p.error}
                  </li>
                ))}
              </ul>
            )}
          </div>
        )}
      </div>
      <div className="modal-footer">
        <button className="outline" type="button" onClick={close}>
          关闭
        </button>
        {result ? (
          <button className="primary" onClick={() => done(result)}>
            完成
          </button>
        ) : (
          <button
            className="primary"
            disabled={busy || !text.trim()}
            onClick={async () => {
              setBusy(true)
              setError('')
              try {
                const isJSON = text.trim().startsWith('[') || text.trim().startsWith('{')
                const res = await apiText<{
                  created: number
                  updated: number
                  problems?: { row: string; error: string }[]
                }>(
                  'assets/import',
                  text,
                  isJSON ? 'application/json' : 'text/csv',
                )
                setResult(res)
              } catch (e) {
                setError((e as Error).message)
              } finally {
                setBusy(false)
              }
            }}
          >
            {busy ? '导入中…' : '开始导入'}
          </button>
        )}
      </div>
    </Modal>
  )
}