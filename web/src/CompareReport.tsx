import { useState } from 'react'
import { Blocks, CheckCircle2, Clock3, FileCode2, Info, KeyRound, Rows3, TableProperties } from 'lucide-react'
import { duration } from './model'
import type { Repair } from './ComparePreview'

const kinds = {
  missing: ['目标缺行', 'blue'],
  changed: ['值不同', 'orange'],
  extra: ['仅目标有', 'purple'],
} as const
type Filter = keyof typeof kinds | 'all'
interface RowDiff {
  kind: keyof typeof kinds
  key: string
  fields: { name: string; source: string | null; target: string | null }[]
}
interface Change {
  kind: 'column' | 'primary' | 'index'
  name: string
  source: string
  target: string
  action: 'add' | 'widen' | 'review'
}
export interface Report {
  sourceRows: number
  targetRows: number
  primary: string[]
  matched: number
  missing: number
  extra: number
  changed: number
  blocks: number
  differentBlocks: number
  blockSize: number
  rows: RowDiff[]
  dataError?: string
  repairWarning?: string
  schemaError?: string
  schema: { changes: Change[]; warnings: string[] }
  canRepairData: boolean
  canRepairSchema: boolean
  elapsed: number
}

const differenceCount = (r: Report) => r.missing + r.extra + r.changed
const number = (n: number) => n.toLocaleString()
function Metrics({ report: r }: { report: Report }) {
  const diffs = differenceCount(r)
  return (
    <div className="compare-metrics">
      <div>
        源表行数<strong>{number(r.sourceRows)}</strong>
      </div>
      <div>
        目标表行数<strong>{number(r.targetRows)}</strong>
      </div>
      <div>
        相同行数<strong>{r.dataError ? '—' : number(r.matched)}</strong>
      </div>
      <div>
        差异行数
        <strong className={r.dataError ? '' : diffs ? 'diff-notice' : 'success'}>
          {r.dataError ? '—' : number(diffs)}
        </strong>
      </div>
    </div>
  )
}

function FieldValue({ value, absent }: { value: string | null; absent: boolean }) {
  if (absent) return <em>—</em>
  if (value === null) return <em>NULL</em>
  if (value === '') return <em>空字符串</em>
  return <code>{value}</code>
}
function Empty({ text }: { text: string }) {
  return (
    <div className="compare-equal">
      <CheckCircle2 size={19} />
      {text}
    </div>
  )
}

function DataDiff({ report: r }: { report: Report }) {
  const [filter, setFilter] = useState<Filter>('all')
  if (r.dataError) return <div className="warning">未完成逐行校验。{r.dataError}</div>
  const all = differenceCount(r)
  const filtered = (r.rows || []).filter((row) => filter === 'all' || row.kind === filter)
  const filters: Filter[] = ['all', 'missing', 'changed', 'extra']
  return (
    <>
      <div className="compare-method">
        <span>
          <KeyRound size={14} />
          主键 {r.primary?.join('，')}
        </span>
        <span>
          <Blocks size={14} />
          分块校验 · 每块最多 {r.blockSize} 行 · {number(r.blocks)} 块中 {number(r.differentBlocks)} 块有差异
        </span>
      </div>
      {all === 0 ? (
        <Empty text="两端快照中可见的行数据一致" />
      ) : (
        <>
          <div className="compare-filter">
            {filters.map((k) => {
              const text = k === 'all' ? '全部' : kinds[k][0]
              const count = k === 'all' ? all : r[k]
              return (
                <button
                  key={k}
                  aria-label={text}
                  aria-pressed={filter === k}
                  onClick={() => setFilter(k)}
                  disabled={!count}
                >
                  {text}
                  <span>{number(count)}</span>
                </button>
              )
            })}
          </div>
          <div className="compare-grid">
            <table className="compare-data">
              <thead>
                <tr>
                  <th>差异类型</th>
                  <th>主键</th>
                  <th>字段</th>
                  <th>源表值</th>
                  <th>目标表值</th>
                </tr>
              </thead>
              {filtered.map(({ kind, key, fields }, i) => (
                <tbody key={i}>
                  {fields.map(({ name, source, target }, j) => (
                    <tr key={name}>
                      {j === 0 && (
                        <>
                          <td rowSpan={fields.length}>
                            <span className={'status ' + kinds[kind][1]}>{kinds[kind][0]}</span>
                          </td>
                          <td rowSpan={fields.length}>
                            <code>{key}</code>
                          </td>
                        </>
                      )}
                      <td>{name}</td>
                      <td>
                        <FieldValue value={source} absent={kind === 'extra'} />
                      </td>
                      <td>
                        <FieldValue value={target} absent={kind === 'missing'} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              ))}
            </table>
          </div>
          <p className="compare-foot">
            每类最多展示 100 行，每行最多 12 列。长值截断至 160 个字符。仅目标有的记录会保留。
          </p>
          {r.repairWarning && <div className="warning">{r.repairWarning}</div>}
        </>
      )}
    </>
  )
}

const objects = { column: '字段', primary: '主键', index: '索引' }
const actions = { add: '新增', widen: '扩宽', review: '手工核对' }
function SchemaDiff({ report: r }: { report: Report }) {
  if (r.schemaError) return <div className="warning">未完成结构校验。{r.schemaError}</div>
  return (
    <>
      {r.schema.changes?.length ? (
        <div className="compare-grid">
          <table className="compare-schema">
            <thead>
              <tr>
                <th>对象</th>
                <th>名称</th>
                <th>源表定义</th>
                <th>目标表定义</th>
                <th>处理方式</th>
              </tr>
            </thead>
            <tbody>
              {r.schema.changes.map(({ kind, name, source, target, action }, i) => (
                <tr key={i}>
                  <td>{objects[kind]}</td>
                  <td>
                    <code>{name}</code>
                  </td>
                  <td>{source ? <code>{source}</code> : <em>无</em>}</td>
                  <td>{target ? <code>{target}</code> : <em>无</em>}</td>
                  <td>
                    <span className={'status ' + (action === 'review' ? 'orange' : 'blue')}>
                      {actions[action]}
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <Empty text="未发现表结构差异" />
      )}
      {r.schema.warnings?.map((w, i) => (
        <div key={i} className="warning">
          {w}
        </div>
      ))}
      {!r.canRepairSchema && r.repairWarning && r.schema.changes?.some((c) => c.action !== 'review') && (
        <div className="warning">{r.repairWarning}</div>
      )}
      <p className="compare-foot">
        <Info size={14} />
        仅比对字段、主键和索引。标为「手工核对」的差异不会自动变更。
      </p>
    </>
  )
}

export function CompareReport({
  report: r,
  tab,
  setTab,
  preview,
}: {
  report: Report
  tab: Repair
  setTab: (t: Repair) => void
  preview: (t: Repair) => void
}) {
  const data = tab === 'data'
  const repairable = data ? r.canRepairData : r.canRepairSchema
  return (
    <section className="sync-card compare-result">
      <Metrics report={r} />
      <div className="compare-toolbar">
        <div className="result-tabs">
          <button
            className={data ? 'active' : ''}
            aria-label="数据差异"
            aria-pressed={data}
            onClick={() => setTab('data')}
          >
            <Rows3 size={16} />
            数据差异<span>{r.dataError ? '未校验' : number(differenceCount(r))}</span>
          </button>
          <button
            className={!data ? 'active' : ''}
            aria-label="结构差异"
            aria-pressed={!data}
            onClick={() => setTab('schema')}
          >
            <TableProperties size={16} />
            结构差异<span>{r.schemaError ? '未校验' : number(r.schema?.changes?.length || 0)}</span>
          </button>
        </div>
        <span className="compare-elapsed">
          <Clock3 size={14} />
          {duration(r.elapsed)}
        </span>
        <div className="grow" />
        {repairable && (
          <button className="outline" onClick={() => preview(tab)}>
            <FileCode2 size={15} />
            {data ? '预览修复 SQL' : '预览变更 SQL'}
          </button>
        )}
      </div>
      <div className="compare-panel">{data ? <DataDiff report={r} /> : <SchemaDiff report={r} />}</div>
    </section>
  )
}
