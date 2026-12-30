import { useEffect, useState } from 'react'
import { ArrowRight, Check, Copy, LoaderCircle } from 'lucide-react'
import { api, engines, Source, Table } from './model'
import { label } from './sync'
import { DbIcon, Modal } from './ui'
import { SQLPreview } from './Editor'
import type { CompareSelection } from './ComparePage'

export type Repair = 'data' | 'schema'
interface Preview {
  statements: string[]
  warnings: string[]
  affected: number
  expires: string
  token: string
}

export function ComparePreview({
  source,
  target,
  request,
  table,
  kind,
  close,
  done,
}: {
  source: Source
  target: Source
  request: CompareSelection
  table: Table
  kind: Repair
  close: () => void
  done: (n: number) => void
}) {
  const [preview, setPreview] = useState<Preview>()
  const [copied, setCopied] = useState('')
  const [error, setError] = useState('')
  const [expired, setExpired] = useState(false)
  const [busy, setBusy] = useState(false)
  const [confirm, setConfirm] = useState('')
  const sql = preview ? preview.statements.join(';\n\n') + ';' : ''
  const data = kind === 'data'
  const { name, namespace } = request.table
  useEffect(() => {
    const controller = new AbortController()
    api<Preview>(
      'sync/compare/preview',
      {
        source: source.id,
        target: target.id,
        table: { name, namespace },
        kind,
      },
      controller.signal,
    )
      .then(setPreview)
      .catch((e) => {
        if (!controller.signal.aborted) setError(e.message)
      })
    return () => controller.abort()
  }, [source.id, target.id, name, namespace, kind])
  useEffect(() => {
    if (!preview) return
    const timer = window.setTimeout(
      () => setExpired(true),
      Math.max(0, Date.parse(preview.expires) - Date.now()),
    )
    return () => window.clearTimeout(timer)
  }, [preview])
  async function copy() {
    try {
      await navigator.clipboard.writeText(sql)
      setCopied('已复制')
    } catch {
      setCopied('复制失败')
    }
    window.setTimeout(() => setCopied(''), 2000)
  }
  const allowed = !busy && !expired && !error && !!preview?.token && confirm === target.name
  async function apply() {
    if (!allowed || !preview) return
    setBusy(true)
    try {
      const reply = await api<{ affected: number }>('sync/compare/apply', { token: preview.token, confirm })
      done(reply.affected)
    } catch (e) {
      setError((e as Error).message + '。请先到「数据同步」查看建表与修复记录，核实目标状态后重新比对。')
      setBusy(false)
    }
  }
  return (
    <Modal
      title={data ? '预览修复 SQL' : '预览变更 SQL'}
      wide
      close={() => {
        if (!busy) close()
      }}
    >
      <div className="modal-body ddl-preview">
        <div className="ddl-route">
          <DbIcon kind={source.kind} />
          <strong>{source.name}</strong>
          <ArrowRight size={16} />
          <DbIcon kind={target.kind} />
          <strong>{target.name}</strong>
          <span>
            {engines[target.kind]} · {target.database} / {label(table)}
          </span>
        </div>
        {preview ? (
          <>
            <div className="ddl-panel">
              <div className="ddl-stats">
                <span>{preview.statements.length} 条 SQL</span>
                <span>
                  {data ? '计划修复 ' + preview.affected + ' 行' : '计划变更 ' + preview.affected + ' 项'}
                </span>
                <div className="grow" />
                <button onClick={copy} disabled={busy}>
                  {copied === '已复制' ? <Check size={14} /> : <Copy size={14} />}
                  {copied || '复制全部 SQL'}
                </button>
              </div>
              <SQLPreview text={sql} kind={target.kind} label={data ? '只读修复 SQL' : '只读变更 SQL'} />
            </div>
            <div className="warning">
              {data && '按最新比对结果补齐缺行、更新不一致的目标数据。筛选条件不限制修复范围。'}
              {preview.warnings?.map((w, i) => (
                <div key={i}>{w}</div>
              ))}
              {!target.demo && '请核实写入授权、备份及回滚方案。'}
            </div>
            {!(error || expired) && (
              <label className="sync-field">
                请在 5 分钟内输入目标连接名 {target.name} 确认
                <input
                  aria-label="确认目标连接名"
                  autoComplete="off"
                  value={confirm}
                  disabled={busy}
                  placeholder="输入目标连接名"
                  onChange={(e) => setConfirm(e.target.value)}
                />
              </label>
            )}
          </>
        ) : (
          !error && (
            <div className="nothing">
              <LoaderCircle className="spin" />
              正在复核差异并生成 SQL…
            </div>
          )
        )}
        {(error || (expired && !busy)) && (
          <div className="query-error" role="alert">
            {error || '预览已过期，请返回重新预览。'}
          </div>
        )}
      </div>
      <div className="modal-footer">
        <button className="outline" onClick={close} disabled={busy}>
          {error || expired ? '返回比对' : '取消'}
        </button>
        <button className="primary" onClick={apply} disabled={!allowed}>
          {busy && <LoaderCircle className="spin" size={14} />}
          {data ? '确认修复数据' : '确认变更结构'}
        </button>
      </div>
    </Modal>
  )
}
