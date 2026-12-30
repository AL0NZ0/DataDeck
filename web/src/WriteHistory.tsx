import { useState } from 'react'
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

const pending = (run: WriteRun) => run.status === 'unknown' && !run.review

export function WriteHistory({ runs, refresh }: { runs: WriteRun[]; refresh: () => void }) {
  const [expanded, setExpanded] = useState<boolean>()
  const [review, setReview] = useState<WriteRun>()
  if (!runs.length && !review) return null
  const unresolved = runs.filter(pending)
  const open = expanded ?? unresolved.length > 0
  return (
    <section className="sync-card write-history">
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
          stale={!unresolved.some((r) => r.id === review.id && r.version === review.version)}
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
