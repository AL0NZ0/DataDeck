import { useMemo, useState, type ReactNode } from 'react'
import { ArrowUpDown, ChevronLeft, ChevronRight } from 'lucide-react'
import type { Result, Value } from './model'
export function EngineTable({ data, actions }: { data: Result; actions?: (row: Value[]) => ReactNode }) {
  const [filter, search] = useState('')
  const [sort, order] = useState<{ column: number; direction: number }>()
  const [page, go] = useState(0)
  const rows = useMemo(() => {
    const q = filter.trim().toLowerCase()
    const result = (data.rows ?? []).filter(
      (row) => !q || row.some((v) => String(v).toLowerCase().includes(q)),
    )
    if (sort)
      result.sort((a, b) => {
        const x = a[sort.column],
          y = b[sort.column]
        return (
          sort.direction *
          (typeof x === 'number' && typeof y === 'number'
            ? x - y
            : String(x).localeCompare(String(y), 'zh-CN', { numeric: true }))
        )
      })
    return result
  }, [data, filter, sort])
  const limit = 25
  const pages = Math.max(1, Math.ceil(rows.length / limit))
  const offset = Math.min(page, pages - 1) * limit
  return (
    <>
      <div className="engine-toolbar">
        <input
          type="search"
          placeholder="筛选当前结果"
          aria-label="筛选当前结果"
          value={filter}
          onChange={(e) => {
            search(e.target.value)
            go(0)
          }}
        />
        <span>
          {rows.length} 条{data.truncated ? ' · 已达返回上限，请缩小范围' : ''}
        </span>
      </div>
      {rows.length ? (
        <div className="engine-scroll">
          <table>
            <thead>
              <tr>
                {actions && <th>操作</th>}
                {data.columns.map(({ name }, i) => (
                  <th
                    key={i}
                    aria-sort={
                      sort?.column !== i ? 'none' : sort.direction === 1 ? 'ascending' : 'descending'
                    }
                  >
                    <button
                      onClick={() => {
                        go(0)
                        order({ column: i, direction: sort?.column === i ? -sort.direction : 1 })
                      }}
                    >
                      {name}
                      <ArrowUpDown size={12} />
                    </button>
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.slice(offset, offset + limit).map((row, i) => (
                <tr key={i}>
                  {actions && <td className="engine-row-actions">{actions(row)}</td>}
                  {row.map((v, j) => (
                    <td key={j}>{v == null ? '—' : String(v)}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="engine-empty" role="status">
          {filter ? '没有匹配的记录' : '当前没有记录'}
        </div>
      )}
      {pages > 1 && (
        <div className="engine-pager">
          <button className="outline" disabled={!page} onClick={() => go(page - 1)} aria-label="上一页">
            <ChevronLeft size={14} />
          </button>
          {page + 1} / {pages}
          <button
            className="outline"
            disabled={page + 1 >= pages}
            onClick={() => go(page + 1)}
            aria-label="下一页"
          >
            <ChevronRight size={14} />
          </button>
        </div>
      )}
    </>
  )
}
