import { lazy, Suspense, useEffect, useRef, useState } from 'react'
import { GitBranch, LoaderCircle } from 'lucide-react'
import { api, engines, Source } from './model'
import { number } from './live'
import type { PlanNode as Node } from './SlowHistoryPlan'

const PlanDiff = lazy(() => import('./SlowHistoryPlan'))

export function QueryPlan({ source, initial = '' }: { source: Source; initial?: string }) {
  return <PlanEditor key={source.id} source={source} initial={initial} />
}

function PlanEditor({ source, initial }: { source: Source; initial: string }) {
  const [sql, change] = useState(initial)
  const [nodes, set] = useState<Node[]>([])
  const [baseline, pin] = useState<Node[]>()
  const [error, fail] = useState('')
  const [busy, block] = useState(false)
  const ctrl = useRef<AbortController>()
  useEffect(() => () => ctrl.current?.abort(), [])
  async function explain() {
    const request = (ctrl.current = new AbortController())
    block(true)
    fail('')
    set([])
    try {
      const data = await api<Node[]>('performance/' + source.id + '/plan', { sql }, request.signal)
      if (!request.signal.aborted) set(data)
    } catch (e) {
      if (!request.signal.aborted) fail((e as Error).message)
    } finally {
      block(false)
    }
  }
  return (
    <section className="perf-plan">
      <div className="perf-line">
        <h2>
          <GitBranch size={16} />
          执行计划
        </h2>
        <small>
          {engines[source.kind]} · {source.name}
        </small>
      </div>
      <p>
        输入单条 SELECT 或只读 WITH。仅请求估算计划，不使用 EXPLAIN
        ANALYZE。请使用最小权限账号，避免带副作用的函数。
      </p>
      <textarea
        aria-label="待分析 SQL"
        spellCheck={false}
        disabled={busy}
        value={sql}
        placeholder="SELECT …"
        onChange={(e) => {
          change(e.target.value)
          set([])
          fail('')
        }}
      />
      <div className="perf-line">
        <small>
          SQL 与原始计划不写入平台历史。
          {source.kind === 'sqlite' ? 'SQLite 不返回行数和成本估算。' : '行数和成本为优化器估算值。'}
        </small>
        <span className="grow" />
        {nodes.length > 0 && (
          <button
            className="outline"
            onClick={() => {
              pin(nodes)
              set([])
            }}
          >
            {baseline ? '更新基线' : '设为对比基线'}
          </button>
        )}
        <button disabled={!sql.trim() || busy} onClick={explain} className="primary">
          {busy ? <LoaderCircle className="spin" size={14} /> : <GitBranch size={15} />}
          {baseline ? '解析并对比' : '解析计划'}
        </button>
      </div>
      {baseline && (
        <div className="perf-line perf-summary">
          <small>
            已固定 {baseline.length} 个节点作为基线，仅保留在当前页面。可修改 SQL 或重新解析同一条语句。
          </small>
          <button className="outline" disabled={busy} onClick={() => pin(undefined)}>
            清除基线
          </button>
        </div>
      )}
      {error && (
        <div role="alert" className="live-message">
          {error}
        </div>
      )}
      {nodes.length > 0 && baseline && (
        <Suspense fallback={<p role="status">正在加载计划对比…</p>}>
          <PlanDiff before={baseline} after={nodes} cost={source.kind === 'postgres'} />
        </Suspense>
      )}
      {nodes.length > 0 && !baseline && (
        <>
          <div className="perf-line perf-summary">
            <strong>{nodes.length} 个节点</strong>
            <span>{nodes.filter((n) => n.notes?.length).length} 个关注项</span>
            <small>扫描与排序需结合表大小、过滤条件和实际负载判断。</small>
          </div>
          <div className="perf-scroll">
            <table>
              <thead>
                <tr>
                  <th>访问方式</th>
                  <th>关系 / 索引</th>
                  <th>估算行数</th>
                  {source.kind === 'postgres' && <th>总成本</th>}
                  <th>关注项</th>
                </tr>
              </thead>
              <tbody>
                {nodes.map((n, i) => (
                  <tr key={i}>
                    <td>
                      <b style={{ paddingLeft: Math.min(n.depth, 8) * 12 }}>
                        {n.depth ? '↳ ' : ''}
                        {n.operation}
                      </b>
                    </td>
                    <td>
                      {n.relation || '—'}
                      {n.index && <small> · {n.index}</small>}
                    </td>
                    <td>{number(n.rows)}</td>
                    {source.kind === 'postgres' && <td>{number(n.cost)}</td>}
                    <td className="perf-warning">{n.notes?.join(' · ') || '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
    </section>
  )
}
