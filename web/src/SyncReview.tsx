import { useState } from 'react'
import { api } from './model'
import { label, type Job, type Run, type WriteRun, writeKinds } from './sync'
import { Modal } from './ui'

export const outcomes: Record<NonNullable<Run['review']>['outcome'], string> = {
  consistent: '已提交，目标数据一致',
  rolled_back: '已回滚或未写入',
  reconciled: '差异已人工修复',
}

type ReviewProps = ({ job: Job; write?: never } | { write: WriteRun; job?: never }) & {
  close: () => void
  done: () => void
  stale: boolean
}
export function SyncReview({ job, write, close, done, stale }: ReviewProps) {
  const target = job ?? write
  const started = job ? job.runs[0].started : write.started
  const operation = job ? (job.mode === 'full' ? '全量' : '增量') : writeKinds[write.kind]
  const [confirm, setConfirm] = useState('')
  const [outcome, setOutcome] = useState('')
  const [note, setNote] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const disabled = stale || busy || !outcome || !note.trim() || confirm !== target.targetName
  async function save() {
    if (disabled) return
    setBusy(true)
    setError('')
    try {
      const input = { confirm, outcome, note: note.trim() }
      if (job) await api('sync/' + job.id + '/review', { started, ...input })
      else await api('sync/writes/' + write.id + '/review', { version: write.version, ...input })
      done()
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setBusy(false)
    }
  }
  return (
    <Modal
      title={'登记核实结果 · ' + (job?.name ?? operation)}
      close={() => {
        if (!busy) close()
      }}
      wide
    >
      <div className="modal-body form-body sync-review">
        <div className="sync-route">
          {target.sourceName} → {target.targetName} · {operation} · {new Date(started).toLocaleString()}
        </div>
        <div className="sync-summary">
          {target.tables.map((t) => (
            <span key={JSON.stringify(t)}>{label(t)}</span>
          ))}
        </div>
        {write?.safetyId && (
          <div>
            保护备份 <code>{write.safetyId}</code>
          </div>
        )}
        <div className="warning">
          请先核对目标表、事务记录和备份。登记不会写入目标库或重跑操作。
          {job
            ? '同步游标保持不变，执行或启用定时仍需重新确认。'
            : '登记后解除本次操作对目标表和关联备份的保护。'}
        </div>
        <label>
          核实结论
          <select
            aria-label="核实结论"
            disabled={busy}
            value={outcome}
            onChange={(e) => setOutcome(e.target.value)}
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
          核实依据（随执行记录保存，请勿填写 SQL、凭据或业务数据）
          <input
            aria-label="核实依据"
            disabled={busy}
            maxLength={200}
            placeholder="例如工单编号、比对结论"
            value={note}
            onChange={(e) => setNote(e.target.value)}
          />
        </label>
        <label>
          输入目标连接名 {target.targetName} 确认
          <input
            aria-label="核实目标连接名"
            autoComplete="off"
            disabled={busy}
            value={confirm}
            onChange={(e) => setConfirm(e.target.value)}
          />
        </label>
        {(error || stale) && (
          <div className="query-error" role="alert">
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
