import { pending, useReviewHistory } from './useReviewHistory'
import { ChevronDown, History } from 'lucide-react'
import { formatTime, key, label, writeKinds, type WriteRun } from './sync'
import { outcomes, SyncReview } from './SyncReview'
import './write-history.css'

const status = {
  running: ['执行中', 'blue'],
  success: ['已完成', 'green'],
  failed: ['失败', 'red'],
  unknown: ['待核实', 'orange'],
}

export function WriteHistory({
  runs,
  refresh,
  initialId,
}: {
  runs: WriteRun[]
  refresh: () => void
  initialId?: string
}) {
  const { review, setReview, missing, unresolved, open, setExpanded, stale } = useReviewHistory(
    runs,
    initialId,
  )
  if (!runs.length && !review && !missing) return null
  return (
    <section className="sync-card write-history">
      {missing && (
        <div role="status" className="warning">
          所选建表与修复记录已核实或已不在列表中，请重新查看待核实写入。
        </div>
      )}
      <button className="plain write-heading" aria-expanded={open} onClick={() => setExpanded(!open)}>
        <History size={16} />
        建表与修复记录 · {runs.length}
        {unresolved.length > 0 && <span className="status orange">{unresolved.length} 待核实</span>}
        <ChevronDown size={16} />
      </button>
      {open && (
        <div className="write-list">
          {[...unresolved, ...runs.filter((r) => !pending(r))].map((r) => {
            const [text, tone] = r.review ? ['已核实', 'purple'] : status[r.status]
            return (
              <article key={r.id}>
                <div className="sync-inline">
                  <strong>{writeKinds[r.kind]}</strong>
                  <span className={'status ' + tone}>{text}</span>
                  <strong>
                    {r.sourceName} → {r.targetName}
                  </strong>
                  <span>
                    {formatTime(r.started)} · {r.actor}
                  </span>
                  {pending(r) && (
                    <button className="outline" onClick={() => setReview(r)}>
                      登记核实结果
                    </button>
                  )}
                </div>
                <div className="sync-summary" aria-label="目标表">
                  {r.tables.map((t) => (
                    <span key={key(t)}>{label(t)}</span>
                  ))}
                </div>
                {r.safetyId && (
                  <div>
                    保护备份 <code>{r.safetyId}</code>
                  </div>
                )}
                {pending(r) ? (
                  <div className="warning">{r.message} 核实前禁止写入相关目标表或清理关联备份。</div>
                ) : (
                  <div>
                    {r.finished && formatTime(r.finished) + ' · '}
                    {r.message}
                  </div>
                )}
                {r.review && (
                  <div>
                    {formatTime(r.review.at)} · {r.review.actor} · {outcomes[r.review.outcome]} ·{' '}
                    {r.review.note}
                  </div>
                )}
              </article>
            )
          })}
        </div>
      )}
      {review && (
        <SyncReview
          write={review}
          stale={stale}
          close={() => setReview(undefined)}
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
