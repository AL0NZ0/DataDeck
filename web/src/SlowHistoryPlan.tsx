import { number } from './live'

export type PlanNode = {
  depth: number
  operation: string
  relation?: string
  index?: string
  rows?: number
  cost?: number
  notes?: string[]
}

type Pair = { before?: PlanNode; after?: PlanNode }

// Align in traversal order. A new parent (e.g. Sort) should not make every
// subsequent node look changed. Both inputs are capped at 200 by /plan.
function align(a: PlanNode[], b: PlanNode[]) {
  const gap = 2
  const penalty = (x: PlanNode, y: PlanNode) => {
    if (x.relation !== y.relation) return 2 * gap + 1
    if (x.operation !== y.operation) return x.relation ? 2 : 3
    if (x.index !== y.index || x.depth !== y.depth) return 1
    return 0
  }
  const cost = Array.from({ length: a.length + 1 }, () => new Uint16Array(b.length + 1))
  for (let i = 0; i <= a.length; i++) {
    for (let j = 0; j <= b.length; j++) {
      cost[i][j] =
        !i || !j
          ? gap * (i + j)
          : Math.min(
              cost[i - 1][j] + gap,
              cost[i][j - 1] + gap,
              cost[i - 1][j - 1] + penalty(a[i - 1], b[j - 1]),
            )
    }
  }
  const pairs: Pair[] = []
  let i = a.length,
    j = b.length
  while (i || j) {
    if (i && j && cost[i][j] === cost[i - 1][j - 1] + penalty(a[i - 1], b[j - 1])) {
      pairs.push({ before: a[--i], after: b[--j] })
    } else if (i && cost[i][j] === cost[i - 1][j] + gap) {
      pairs.push({ before: a[--i] })
    } else {
      pairs.push({ after: b[--j] })
    }
  }
  return pairs.reverse()
}

function change({ before, after }: Pair) {
  if (!before) return '新增'
  if (!after) return '移除'
  if (
    before.operation !== after.operation ||
    before.index !== after.index ||
    before.depth !== after.depth ||
    before.notes?.join() !== after.notes?.join()
  )
    return '结构变化'
  if (before.rows !== after.rows || before.cost !== after.cost) return '估算变化'
  return ''
}

function step(node?: PlanNode) {
  if (!node) return '—'
  return (
    <>
      <b style={{ paddingLeft: Math.min(node.depth, 8) * 12 }}>
        {node.depth ? '↳ ' : ''}
        {node.operation}
      </b>
      {node.relation && ' · ' + node.relation}
      {node.index && <small> · {node.index}</small>}
      {node.notes?.length && <div className="perf-warning">{node.notes.join(' · ')}</div>}
    </>
  )
}

function estimate(a?: number, b?: number) {
  if (a === b) return number(a)
  return number(a) + ' → ' + number(b)
}

export default function PlanDiff({
  before,
  after,
  cost,
}: {
  before: PlanNode[]
  after: PlanNode[]
  cost: boolean
}) {
  const pairs = align(before, after)
  const changed = pairs.filter(change).length
  return (
    <>
      <div className="perf-line perf-summary">
        <strong>计划对比 · {changed} 处变化</strong>
        <span>
          节点 {before.length} → {after.length}
        </span>
        <small>按节点顺序、关系名与访问方式配对，重复节点需复核。估算变化无法直接判断真实耗时。</small>
      </div>
      <div className="perf-scroll">
        <table>
          <thead>
            <tr>
              <th>差异</th>
              <th>基线计划</th>
              <th>当前计划</th>
              <th>估算行数</th>
              {cost && <th>总成本</th>}
            </tr>
          </thead>
          <tbody>
            {pairs.map((pair, i) => (
              <tr key={i}>
                <td className="perf-warning">{change(pair) || '—'}</td>
                <td>{step(pair.before)}</td>
                <td>{step(pair.after)}</td>
                <td>{estimate(pair.before?.rows, pair.after?.rows)}</td>
                {cost && <td>{estimate(pair.before?.cost, pair.after?.cost)}</td>}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  )
}
