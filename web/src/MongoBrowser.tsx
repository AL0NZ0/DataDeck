import { useEffect, useState } from 'react'
import { ChevronLeft, ChevronRight, Search } from 'lucide-react'
import { api, type Result, type Source } from './model'
import './mongo-browser.css'

const pageSize = 25
const operators = new Set([
  '$eq',
  '$ne',
  '$gt',
  '$gte',
  '$lt',
  '$lte',
  '$in',
  '$nin',
  '$exists',
  '$and',
  '$or',
  '$nor',
  '$not',
  '$elemMatch',
  '$all',
  '$size',
  '$type',
])

// Accept one JSON document, not a command fragment. The server still
// validates the entire read-only command. Retain the original numeric tokens
// rather than round-tripping 64-bit integer literals through JavaScript.
function validFilter(text: string): boolean {
  function allowed(v: unknown, depth: number): boolean {
    if (depth > 20) return false
    if (typeof v === 'number') return Number.isFinite(v)
    if (!v || typeof v !== 'object') return true
    return Object.entries(v).every(
      ([key, value]) => (!key.startsWith('$') || operators.has(key)) && allowed(value, depth + 1),
    )
  }
  try {
    const v: unknown = JSON.parse(text)
    return !!v && typeof v === 'object' && !Array.isArray(v) && allowed(v, 0)
  } catch {
    return false
  }
}

function useMongoRead(source: string, text: string, limit: number, refresh = 0) {
  const key = JSON.stringify([source, text, limit, refresh])
  const [response, set] = useState<{ key: string; data?: Result; error?: string }>()
  useEffect(() => {
    const ctrl = new AbortController()
    api<Result>('query', { source, text, limit, timeout: 10 }, ctrl.signal)
      .then((data) => {
        if (!ctrl.signal.aborted) set({ key, data })
      })
      .catch((e) => {
        if (!ctrl.signal.aborted) set({ key, error: e.message })
      })
    return () => ctrl.abort()
  }, [key, source, text, limit])
  return response?.key === key ? response : undefined
}

function MongoGrid({ data, indexes }: { data: Result; indexes: boolean }) {
  if (!data.rows.length)
    return (
      <div className="engine-empty" role="status">
        {indexes ? '该集合没有可见索引' : '当前条件下没有文档'}
      </div>
    )
  return (
    <div className="engine-scroll">
      <table aria-label={indexes ? '集合索引' : '集合文档'}>
        <thead>
          <tr>
            {data.columns.map((f, i) => (
              <th key={i}>{f.name}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {(indexes ? data.rows : data.rows.slice(0, pageSize)).map((row, i) => (
            <tr key={i}>
              {row.map((value, j) => {
                const text = String(value)
                return (
                  <td key={j}>
                    {value === null ? (
                      <span className="mongo-empty-cell">—</span>
                    ) : text.length <= 150 ? (
                      text
                    ) : (
                      <details>
                        <summary>展开长字段 · {text.length} 字符</summary>
                        <code>{text}</code>
                      </details>
                    )}
                  </td>
                )
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

function MongoCollection({ source, name }: { source: string; name: string }) {
  const [indexes, setIndexes] = useState(false)
  const [draft, edit] = useState('')
  const [filter, apply] = useState('{}')
  const [error, fail] = useState('')
  const [page, move] = useState(0)
  const [refresh, reload] = useState(0)
  const coll = 'db.getCollection(' + JSON.stringify(name) + ')'
  const offset = page * pageSize
  const text = indexes
    ? coll + '.getIndexes()'
    : coll + '.find(' + filter + ').sort({"_id":1}).skip(' + offset + ').limit(' + (pageSize + 1) + ')'
  const req = useMongoRead(source, text, indexes ? 200 : pageSize + 1, refresh)
  const data = req?.data
  const dirty = (draft.trim() || '{}') !== filter
  const hasNext = !!data && data.rows.length > pageSize
  function update(next: string) {
    if (!validFilter(next)) {
      fail('请输入单个 JSON 对象。仅支持字段匹配、比较、逻辑和数组条件。')
      return
    }
    fail('')
    apply(next)
    move(0)
    reload((v) => v + 1)
  }
  return (
    <>
      <div className="engine-toolbar">
        <div className="engine-tabs">
          <button aria-pressed={!indexes} onClick={() => setIndexes(false)}>
            文档
          </button>
          <button aria-pressed={indexes} onClick={() => setIndexes(true)}>
            索引定义
          </button>
        </div>
        {indexes ? <span>最多显示 200 条索引定义</span> : <span>按 _id 升序 · 每页 {pageSize} 条</span>}
      </div>
      {!indexes && (
        <form
          className="mongo-filter"
          onSubmit={(e) => {
            e.preventDefault()
            update(draft.trim() || '{}')
          }}
        >
          <label className="sync-field">
            筛选条件 · JSON
            <input
              aria-label="文档筛选条件"
              autoComplete="off"
              spellCheck={false}
              maxLength={8192}
              placeholder='例如 {"status":"paid"}'
              value={draft}
              onChange={(e) => {
                edit(e.target.value)
                fail('')
              }}
            />
          </label>
          <button type="submit" className="primary">
            <Search size={14} />
            查询文档
          </button>
          <button
            type="button"
            className="outline"
            disabled={!draft && filter === '{}'}
            onClick={() => {
              edit('')
              update('{}')
            }}
          >
            重置条件
          </button>
        </form>
      )}
      {!indexes &&
        (error ? (
          <p role="alert" className="query-error">
            {error}
          </p>
        ) : dirty ? (
          <p className="engine-hint">筛选条件尚未应用，下方保留上次查询结果。</p>
        ) : null)}
      {req?.error ? (
        <p role="alert" className="query-error">
          {req.error}
        </p>
      ) : !data ? (
        <div role="status" className="engine-empty">
          正在读取{indexes ? '索引' : '文档'}…
        </div>
      ) : (
        <>
          <MongoGrid key={req.key} data={data} indexes={indexes} />
          {((data.truncated && !hasNext) || (indexes && data.truncated)) && (
            <p className="engine-hint">结果达到返回上限，部分内容可能被截断。</p>
          )}
        </>
      )}
      {!indexes && (
        <div className="engine-pager">
          <button
            className="outline"
            aria-label="上一页文档"
            disabled={dirty || !page}
            onClick={() => move((v) => v - 1)}
          >
            <ChevronLeft size={14} />
            上一页
          </button>
          <span aria-live="polite">第 {page + 1} 页</span>
          <button
            className="outline"
            aria-label="下一页文档"
            disabled={dirty || !hasNext}
            onClick={() => move((v) => v + 1)}
          >
            下一页
            <ChevronRight size={14} />
          </button>
        </div>
      )}
    </>
  )
}

function MongoCollections({ src }: { src: Source }) {
  const [name, select] = useState('')
  const req = useMongoRead(src.id, 'show collections', 1000)
  if (req?.error)
    return (
      <p role="alert" className="query-error">
        {req.error}
      </p>
    )
  if (!req?.data)
    return (
      <div className="engine-empty" role="status">
        正在读取集合…
      </div>
    )
  const names = req.data.rows
    .map((row) => row[0])
    .filter((v): v is string => typeof v === 'string' && v !== '')
  if (!names.length)
    return (
      <div className="engine-empty" role="status">
        当前库没有可见集合
      </div>
    )
  return (
    <div className="mongo-browser">
      <div className="engine-toolbar">
        <label className="sync-field">
          集合名称
          <select aria-label="集合名称" value={name} onChange={(e) => select(e.target.value)}>
            <option value="">选择集合后读取文档</option>
            {names.map((n) => (
              <option key={n} value={n}>
                {n}
              </option>
            ))}
          </select>
        </label>
        <span>
          {req.data.truncated ? '仅列出前 ' : ''}
          {names.length} 个集合 · 只读
        </span>
      </div>
      {name && <MongoCollection key={name} source={src.id} name={name} />}
    </div>
  )
}

export function MongoBrowser({ src }: { src: Source }) {
  return <MongoCollections key={src.id} src={src} />
}
