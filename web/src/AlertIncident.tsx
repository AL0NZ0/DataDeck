import { useEffect, useState } from 'react'
import { api } from './model'
import { formatTime } from './sync'
import { Modal } from './ui'

const labels = { acknowledged: '已确认', working: '处理中', resolved: '已解决' }
type Status = keyof typeof labels
export type IncidentLink = { id: string; status?: Status }
type Action = { at: string; actor: string; status: Status; note?: string }
type History = { version: number; actions: Action[] }

export function IncidentButton({ link, open }: { link?: IncidentLink; open: () => void }) {
  if (!link) return null
  return (
    <button className="incident-button" onClick={open}>
      {link.status ? '处置 · ' + labels[link.status] : '处理告警'}
    </button>
  )
}

export function AlertIncident({
  id,
  name,
  since,
  close,
  refresh,
}: {
  id: string
  name: string
  since: string
  close: () => void
  refresh: () => Promise<void>
}) {
  const url = 'alerts/incidents/' + encodeURIComponent(id)
  const [history, setHistory] = useState<History>()
  const [status, setStatus] = useState<Status>('acknowledged')
  const [note, setNote] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [version, reload] = useState(0)
  useEffect(() => {
    const ctrl = new AbortController()
    setHistory(undefined)
    setError('')
    api<History>(url, undefined, ctrl.signal)
      .then((data) => {
        if (ctrl.signal.aborted) return
        setHistory(data)
        setStatus(data.actions[0]?.status ?? 'acknowledged')
      })
      .catch((e) => {
        if (!ctrl.signal.aborted) setError(e.message)
      })
    return () => ctrl.abort()
  }, [url, version])
  return (
    <Modal title="告警处置" close={() => !busy && close()}>
      <form
        className="alert-form incident-form"
        onSubmit={async (e) => {
          e.preventDefault()
          if (!history || busy) return
          setError('')
          setBusy(true)
          try {
            await api(url, { version: history.version, status, note })
            await refresh()
            close()
          } catch (e) {
            setError((e as Error).message)
          } finally {
            setBusy(false)
          }
        }}
      >
        <div>
          <strong>{name}</strong>
          <p>异常始于 {formatTime(since)}</p>
        </div>
        <p>人工处置仅记录进展。告警仍按实测指标触发、提醒和恢复。</p>
        {error && (
          <div role="alert">
            {error}{' '}
            <button type="button" disabled={busy} onClick={() => reload((v) => v + 1)}>
              重新加载
            </button>
          </div>
        )}
        {!history && !error && <p role="status">正在读取处理记录…</p>}
        {history && (
          <>
            <label className="sync-field">
              处理状态
              <select disabled={busy} value={status} onChange={(e) => setStatus(e.target.value as Status)}>
                {Object.entries(labels).map(([k, v]) => (
                  <option key={k} value={k}>
                    {v}
                  </option>
                ))}
              </select>
            </label>
            <label className="sync-field">
              备注
              <textarea
                placeholder="最多 300 字，请勿填写凭据、SQL 或业务数据"
                rows={3}
                maxLength={300}
                disabled={busy}
                value={note}
                onChange={(e) => setNote(e.target.value)}
              />
            </label>
            <div className="alert-actions">
              <button
                type="submit"
                className="primary"
                disabled={busy || (history.actions[0]?.status === status && !note.trim())}
              >
                保存处置
              </button>
              <button type="button" className="outline" disabled={busy} onClick={close}>
                取消
              </button>
            </div>
            <div>
              <strong>处理记录</strong>
              <p>{history.version === 0 ? '暂无记录' : history.version > 20 ? '仅保留最近 20 条' : ''}</p>
              <ol>
                {history.actions.map((a, i) => (
                  <li key={history.version - i}>
                    <div className="alert-line">
                      <b>{labels[a.status]}</b>
                      <span>{a.actor}</span>
                      <time>{formatTime(a.at)}</time>
                    </div>
                    {a.note && <p>{a.note}</p>}
                  </li>
                ))}
              </ol>
            </div>
          </>
        )}
      </form>
    </Modal>
  )
}
