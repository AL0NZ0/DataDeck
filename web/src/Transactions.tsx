import { useEffect, useState } from 'react'
import { Clock3 } from 'lucide-react'
import { Source, api } from './model'
import { chainsFor, number, Snapshot } from './live'

type TransactionsReport = {
  transactions: { id: string; state: string; seconds: number; shape?: string }[]
  truncated: boolean
}
export function Transactions({ src, data }: { src: Source; data: Snapshot }) {
  const [threshold, change] = useState('60')
  const [report, set] = useState<TransactionsReport>()
  const [error, fail] = useState('')
  useEffect(() => {
    const ctrl = new AbortController()
    if (data.issues.connection) {
      set(undefined)
      fail(data.issues.connection)
      return
    }
    api<TransactionsReport>('performance/' + src.id + '/transactions', undefined, ctrl.signal)
      .then((v) => {
        if (!ctrl.signal.aborted) {
          set(v)
          fail('')
        }
      })
      .catch((e) => {
        if (!ctrl.signal.aborted) {
          set(undefined)
          fail(e.message)
        }
      })
    return () => ctrl.abort()
  }, [src.id, data.at])
  const rows = report?.transactions.filter((t) => t.seconds >= Number(threshold)) ?? []
  const blockers = new Set(data.locks.map((l) => l.blocking))
  const waiting = new Set(data.locks.map((l) => l.waiting))
  const cycles = chainsFor(data.locks).chains.filter((c) => c.cycle)
  const dead = data.values.deadlockDelta
  return (
    <section className="sync-card perf-block">
      <div className="perf-line">
        <h2>
          <Clock3 size={17} />
          事务诊断
        </h2>
        <span className="grow" />
        <label>
          长事务阈值（秒）{' '}
          <input
            type="number"
            min={0}
            aria-label="长事务阈值（秒）"
            value={threshold}
            onChange={(e) => change(e.target.value)}
          />
        </label>
      </div>
      <div className="perf-metrics">
        <span>
          超过阈值的事务
          <b>
            {report ? rows.length : '—'}
            {report?.truncated ? '+' : ''}
          </b>
        </span>
        <span>
          锁等待会话<b>{number(data.values.waiting)}</b>
        </span>
        <span>
          累计死锁<b>{number(data.values.deadlocks)}</b>
        </span>
        <span>
          本轮新增死锁<b className={dead ? 'perf-warning' : ''}>{number(dead)}</b>
        </span>
      </div>
      <p>
        {src.kind === 'mysql'
          ? '实例级 InnoDB 事务和死锁。锁链限当前库。'
          : '当前库事务与死锁，空闲事务显示上一条语句。'}
        按事务起始时间计时，最多展示最久的 100 条。增量需两次连续采样，死锁计数不包含历史参与者。
      </p>
      {cycles.length > 0 && (
        <div className="live-message">
          发现环形等待，请检查下方锁链。瞬时环路不能单独证明数据库已判定死锁。
        </div>
      )}
      {data.issues.deadlocks && <div className="live-message">{data.issues.deadlocks}</div>}
      {error ? (
        <div className="live-message">{error}</div>
      ) : rows.length ? (
        <div className="perf-scroll">
          <table>
            <thead>
              <tr>
                <th>会话</th>
                <th>事务时长</th>
                <th>状态</th>
                <th>锁角色</th>
                <th>SQL 摘要</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((t) => (
                <tr key={t.id}>
                  <td>#{t.id}</td>
                  <td>{number(t.seconds)} s</td>
                  <td>{t.state}</td>
                  <td>
                    {[blockers.has(t.id) && '阻塞方', waiting.has(t.id) && '等待方']
                      .filter(Boolean)
                      .join(' / ') || '—'}
                  </td>
                  <td>
                    <code>{t.shape || '—'}</code>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="perf-empty">{report ? '没有达到当前阈值的事务' : '正在查询事务…'}</div>
      )}
    </section>
  )
}
