import { useState } from 'react'
import { api } from './model'
import { label, type Job, type Run } from './sync'
import { Modal } from './ui'

export const outcomes: Record<NonNullable<Run['review']>['outcome'], string> = {
  consistent: '已提交，目标数据一致',
  rolled_back: '已回滚或未写入',
  reconciled: '差异已人工修复',
}
export function SyncReview({ job, close, done }: { job: Job; close: () => void; done: () => void }) {
  const run = job.runs[0]
  const [confirm, setConfirm] = useState('')
  const [outcome, setOutcome] = useState('')
  const [note, setNote] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  async function save() {
    setBusy(true)
    try {
      await api('sync/' + job.id + '/review', { started: run.started, confirm, outcome, note: note.trim() })
      done()
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setBusy(false)
    }
  }
  return (
    <Modal
      title={'登记核实结果 · ' + job.name}
      close={() => {
        if (!busy) close()
      }}
      wide
    >
      <div className="modal-body form-body">
        <div className="sync-route">
          {job.sourceName} → {job.targetName} · {job.mode === 'full' ? '全量' : '增量'} ·{' '}
          {new Date(run.started).toLocaleString()}
        </div>
        <div className="sync-summary">
          {job.tables.map((t) => (
            <span key={JSON.stringify(t)}>{label(t)}</span>
          ))}
        </div>
        <div className="warning">
          请先核对目标表、事务记录和备份。登记只解除本次记录对相关目标表的限制，不写入目标、不推进游标、不自动重跑。执行或启用定时仍需重新确认。
        </div>
        <label>
          核实结论
          <select aria-label="核实结论" value={outcome} onChange={(e) => setOutcome(e.target.value)}>
            <option value="">选择已确认的结果</option>
            {Object.entries(outcomes).map(([v, name]) => (
              <option key={v} value={v}>
                {name}
              </option>
            ))}
          </select>
        </label>
        <label>
          核实依据（随任务记录保存，请勿填写 SQL、凭据或业务数据）
          <input
            aria-label="核实依据"
            maxLength={200}
            placeholder="例如工单编号、比对结论"
            value={note}
            onChange={(e) => setNote(e.target.value)}
          />
        </label>
        <label>
          输入目标连接名 {job.targetName} 确认
          <input
            aria-label="核实目标连接名"
            autoComplete="off"
            value={confirm}
            onChange={(e) => setConfirm(e.target.value)}
          />
        </label>
        {error && (
          <div className="query-error" role="alert">
            {error}
          </div>
        )}
      </div>
      <div className="modal-footer">
        <button className="outline" disabled={busy} onClick={close}>
          取消
        </button>
        <button
          className="primary"
          disabled={busy || !outcome || !note.trim() || confirm !== job.targetName}
          onClick={save}
        >
          确认登记
        </button>
      </div>
    </Modal>
  )
}
