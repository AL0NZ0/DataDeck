import { pending, useReviewHistory } from './useReviewHistory'
import { useState } from 'react'
import { ChevronDown, History } from 'lucide-react'
import { api } from './model'
import { formatTime, key, label, type Run, type Selection } from './sync'
import { outcomes } from './SyncReview'
import { Modal } from './ui'
import './restore-history.css'

export interface RestoreRun {
  id: string
  version: string
  archiveId: string
  safetyId?: string
  sourceName: string
  targetName: string
  actor: string
  started: string
  finished?: string
  status: 'running' | 'failed' | 'success' | 'unknown'
  message?: string
  tables: Selection[]
  review?: Run['review']
}

const statuses = {
  running: ['blue', '恢复中'],
  success: ['green', '恢复成功'],
  failed: ['gray', '恢复失败'],
  unknown: ['orange', '待核实'],
}

export function pinnedArchives(runs: RestoreRun[]) {
  const pinned = new Set<string>()
  for (const run of runs) {
    if (pending(run) || run.status === 'running') {
      pinned.add(run.archiveId)
      if (run.safetyId) pinned.add(run.safetyId)
    }
  }
  return pinned
}

function Tables({ run }: { run: RestoreRun }) {
  return (
    <div className="backup-table-list">
      {run.tables.map((table) => (
        <span key={key(table)}>{label(table)}</span>
      ))}
    </div>
  )
}

function RestoreReview({
  run,
  close,
  done,
  stale,
}: {
  run: RestoreRun
  close: () => void
  done: () => void
  stale: boolean
}) {
  const [confirm, setConfirm] = useState('')
  const [outcome, setOutcome] = useState('')
  const [note, setNote] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const disabled = stale || busy || !outcome || !note.trim() || confirm !== run.targetName
  async function save() {
    if (disabled) return
    setBusy(true)
    setError('')
    try {
      await api('backups/restores/' + run.id + '/review', {
        version: run.version,
        confirm,
        outcome,
        note: note.trim(),
      })
      done()
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setBusy(false)
    }
  }
  return (
    <Modal
      title="登记恢复核实结果"
      close={() => {
        if (!busy) close()
      }}
      wide
    >
      <div className="modal-body form-body restore-review">
        <strong>
          {run.sourceName} → {run.targetName} · {formatTime(run.started)}
        </strong>
        <Tables run={run} />
        <div className="warning">
          请先核对新建表、原表结构和行数据。登记后将解除本次恢复对相关表和归档的保护，不会重跑恢复或写入目标库。
        </div>
        <label>
          核实结论
          <select
            aria-label="核实结论"
            value={outcome}
            onChange={(e) => setOutcome(e.target.value)}
            disabled={busy}
          >
            <option value="">选择已确认的结果</option>
            {Object.entries(outcomes).map(([v, name]) => (
              <option key={v} value={v}>
                {name}
              </option>
            ))}
          </select>
        </label>
        <label>
          核实依据（请勿填写 SQL、凭据或业务数据）
          <input
            aria-label="核实依据"
            maxLength={200}
            value={note}
            disabled={busy}
            placeholder="填写工单编号、比对结论等"
            onChange={(e) => setNote(e.target.value)}
          />
        </label>
        <label>
          输入目标连接名 {run.targetName} 确认
          <input
            aria-label="核实目标连接名"
            autoComplete="off"
            value={confirm}
            disabled={busy}
            onChange={(e) => setConfirm(e.target.value)}
          />
        </label>
        {(error || stale) && (
          <div role="alert" className="query-error">
            {stale ? '记录已变化，请关闭后重新核对。' : error}
          </div>
        )}
      </div>
      <div className="modal-footer">
        <button className="outline" disabled={busy} onClick={close}>
          取消
        </button>
        <button className="primary" disabled={disabled} onClick={save}>
          确认登记
        </button>
      </div>
    </Modal>
  )
}

export function RestoreHistory({
  initialId,
  runs,
  files,
  locate,
  refresh,
}: {
  initialId?: string
  runs: RestoreRun[]
  files: { id: string }[]
  locate: (id: string) => void
  refresh: () => void
}) {
  const { review, setReview, missing, unresolved, open, setExpanded, stale } = useReviewHistory(
    runs,
    initialId,
  )
  if (!runs.length && !review && !missing) return null
  const available = new Set(files.map((file) => file.id))
  const link = (name: string, id: string) => (
    <div className="restore-link">
      {name}
      <code>{id}</code>
      {available.has(id) ? (
        <button className="plain" onClick={() => locate(id)}>
          定位{name}
        </button>
      ) : (
        '已清理'
      )}
    </div>
  )
  return (
    <section className="sync-card restore-history">
      {missing && (
        <div role="status" className="warning">
          所选恢复记录已核实或已不在列表中，请重新查看待核实写入。
        </div>
      )}
      <button className="plain restore-heading" aria-expanded={open} onClick={() => setExpanded(!open)}>
        <History size={17} />
        恢复记录 · {runs.length}
        {unresolved.length > 0 && <span className="status orange">{unresolved.length} 待核实</span>}
        <ChevronDown size={16} />
      </button>
      {open && (
        <div className="restore-list">
          {[...unresolved, ...runs.filter((run) => !pending(run))].map((run) => {
            const [tone, status] = run.review ? ['purple', '已核实'] : statuses[run.status]
            return (
              <article key={run.id}>
                <div className="restore-title">
                  <strong>
                    {run.sourceName} → {run.targetName}
                  </strong>
                  <span className={'status ' + tone}>{status}</span>
                  <span>
                    {formatTime(run.started)} · {run.actor}
                  </span>
                  {pending(run) && (
                    <button className="outline" onClick={() => setReview(run)}>
                      登记核实结果
                    </button>
                  )}
                </div>
                {pending(run) && (
                  <div className="warning">{run.message} 相关表已暂停写入，关联归档暂不可清理。</div>
                )}
                <details>
                  <summary>恢复范围 · {run.tables.length} 张表及关联归档</summary>
                  {!pending(run) && run.message && <p>{run.message}</p>}
                  {run.finished && <p>结果记录时间　{formatTime(run.finished)}</p>}
                  <Tables run={run} />
                  {link('原归档', run.archiveId)}
                  {run.safetyId && link('保护备份', run.safetyId)}
                  {run.review && (
                    <p>
                      {formatTime(run.review.at)} · {run.review.actor} · {outcomes[run.review.outcome]} ·{' '}
                      {run.review.note}
                    </p>
                  )}
                </details>
              </article>
            )
          })}
        </div>
      )}
      {review && (
        <RestoreReview
          run={review}
          close={() => setReview(undefined)}
          stale={stale}
          done={() => {
            setReview(undefined)
            setExpanded(true)
            refresh()
          }}
        />
      )}
    </section>
  )
}
