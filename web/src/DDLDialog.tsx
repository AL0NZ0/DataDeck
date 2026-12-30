import { useEffect, useState } from 'react'
import { ArrowRight, Check, Copy, FileCode2, Info, LoaderCircle, Table2 } from 'lucide-react'
import { api, engines, Source } from './model'
import { Selection } from './sync'
import { Modal, DbIcon } from './ui'
import { SQLPreview } from './Editor'

interface DDLTable {
  name: string
  statements: string[]
  warnings?: string[]
  primary?: string[]
  columns: number
  indexes: number
  comments: number
  defaults: number
}
interface Preview {
  token: string
  expires: string
  tables: DDLTable[]
}
const sqlText = (t: DDLTable) => t.statements.join(';\n\n') + ';'
interface Props {
  source: Source
  target: Source
  tables: Selection[]
  close: (created?: number) => void
}
export function DDLDialog({ source, target, tables, close }: Props) {
  const [preview, setPreview] = useState<Preview>()
  const [active, setActive] = useState(0)
  const [busy, setBusy] = useState(false)
  const [input, setInput] = useState('')
  const [error, setError] = useState('')
  const [expired, setExpired] = useState(false)
  const [copied, setCopied] = useState('')
  const current = preview?.tables[active]
  useEffect(() => {
    const controller = new AbortController()
    api<Preview>(
      'sync/ddl/preview',
      {
        source: source.id,
        target: target.id,
        tables: tables.map(({ name, namespace }) => ({ name, namespace })),
      },
      controller.signal,
    )
      .then((p) => setPreview(p))
      .catch((e) => {
        if (!controller.signal.aborted) setError(e.message)
      })
    return () => controller.abort()
  }, [source.id, target.id, tables])
  useEffect(() => {
    if (!preview) return
    const timer = window.setTimeout(
      () => setExpired(true),
      Math.max(0, Date.parse(preview.expires) - Date.now()),
    )
    return () => window.clearTimeout(timer)
  }, [preview])
  const dismiss = () => {
    if (!busy) close(error ? 0 : undefined)
  }
  async function create() {
    if (!preview || busy || error || expired || input !== target.name) return
    setBusy(true)
    try {
      const reply = await api<{ created: number }>('sync/ddl/apply', { token: preview.token, confirm: input })
      close(reply.created)
    } catch (e) {
      setError((e as Error).message + '。返回配置后请查看建表与修复记录，核对目标表。')
    } finally {
      setBusy(false)
    }
  }
  async function copy() {
    if (!preview) return
    try {
      await navigator.clipboard.writeText(preview.tables.map(sqlText).join('\n\n'))
      setCopied('已复制')
    } catch {
      setCopied('复制失败')
    }
    setTimeout(() => setCopied(''), 2000)
  }
  return (
    <Modal title="预览建表 SQL" close={dismiss} wide>
      <div className="modal-body ddl-preview">
        <div className="ddl-route">
          <DbIcon kind={source.kind} />
          <strong>{source.name}</strong>
          <ArrowRight size={15} />
          <DbIcon kind={target.kind} />
          <strong>{target.name}</strong>
          <span>
            {engines[target.kind]} · {target.database}
          </span>
        </div>
        {preview && current ? (
          <div className="ddl-panel">
            <div className="ddl-tabs">
              {preview.tables.map((t, i) => (
                <button key={t.name} aria-pressed={i === active} onClick={() => setActive(i)} title={t.name}>
                  <Table2 size={15} />
                  <span className="ellipsis">{t.name}</span>
                </button>
              ))}
            </div>
            <div className="ddl-stats">
              <span>{current.columns} 列</span>
              <span>{current.indexes} 个索引</span>
              <span>{current.defaults} 个默认值</span>
              {target.kind !== 'sqlite' && <span>{current.comments} 条注释</span>}
              <div className="grow" />
              <button onClick={copy}>
                {copied === '已复制' ? <Check size={14} /> : <Copy size={14} />}
                {copied || '复制全部 SQL'}
              </button>
            </div>
            <SQLPreview text={sqlText(current)} kind={target.kind} />
            {current.primary?.length ? (
              <p className="ddl-pk">主键 · {current.primary.join('，')}</p>
            ) : (
              <p className="ddl-pk">无主键，仅支持全量同步</p>
            )}
          </div>
        ) : (
          !error && (
            <div className="nothing">
              <LoaderCircle className="spin" size={16} />
              正在读取源表结构…
            </div>
          )
        )}
        {preview && (
          <>
            <div className="ddl-note">
              <Info size={15} />
              <span>
                仅创建以上 {tables.length} 张空表，不写入业务数据，已有表不变。外键、检查约束和触发器不复制。
                {source.kind !== target.kind && '跨库请核对字段类型、时区和排序规则。'}
                {target.kind === 'mysql' && 'MySQL 逐表提交，后续失败不会撤销已创建的表。'}
              </span>
            </div>
            {preview.tables.some((t) => t.warnings?.length) && (
              <div className="warning ddl-notes">
                {preview.tables.map((t) =>
                  t.warnings?.map((w, i) => (
                    <div key={t.name + i}>
                      {t.name} · {w}
                    </div>
                  )),
                )}
              </div>
            )}
            {!error && !expired && (
              <label className="sync-field">
                请在 5 分钟内输入目标连接名 {target.name} 确认
                <input
                  aria-label="确认建表目标"
                  value={input}
                  placeholder="输入目标连接名"
                  autoComplete="off"
                  disabled={busy}
                  onChange={(e) => setInput(e.target.value)}
                />
              </label>
            )}
          </>
        )}
        {(error || expired) && (
          <div className="query-error" role="alert">
            {error || '预览已过期，请返回并重新预览。'}
          </div>
        )}
      </div>
      <div className="modal-footer">
        <button className="outline" onClick={dismiss} disabled={busy}>
          {error || expired ? '返回配置' : '取消'}
        </button>
        <button
          className="primary"
          disabled={!preview || busy || expired || !!error || input !== target.name}
          onClick={create}
        >
          {busy ? <LoaderCircle size={16} className="spin" /> : <FileCode2 size={16} />}确认建表
        </button>
      </div>
    </Modal>
  )
}
