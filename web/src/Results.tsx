import { useEffect, useMemo, useRef, useState } from 'react'
import {
  ArrowDown,
  ArrowUp,
  ArrowUpDown,
  Braces,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  CircleAlert,
  CircleCheck,
  Clock3,
  Copy,
  Download,
  FileSpreadsheet,
  Hash,
  LoaderCircle,
  Maximize2,
  Minimize2,
  Search,
  SquareTerminal,
  Table2,
  X,
} from 'lucide-react'
import { duration, exportRows, Field, Tab, Value } from './model'
import { Menu, Modal, SearchBox } from './ui'

function isNumber(f: Field) {
  return /INT|REAL|FLOAT|DOUBLE|DECIMAL|NUMERIC|NUMBER|MONEY/i.test(f.type)
}
function FieldIcon({ field: f }: { field: Field }) {
  if (isNumber(f)) return <Hash />
  if (/TIME|DATE/i.test(f.type)) return <Clock3 />
  return <span className="text-type">T</span>
}
const tones: Record<string, string> = {
  已完成: 'green',
  已支付: 'blue',
  待付款: 'orange',
  已取消: 'gray',
  已退款: 'purple',
  成功: 'green',
  失败: 'red',
}
function cell(v: Value, f: Field) {
  if (v === null) return <em>NULL</em>
  if (f.name === 'status' && Object.hasOwn(tones, String(v)))
    return (
      <span className={'status ' + tones[String(v)]}>
        <i />
        {String(v)}
      </span>
    )
  if (typeof v === 'number' && /price|amount|revenue/i.test(f.name)) return v.toFixed(2)
  return String(v).slice(0, 500)
}

interface Props {
  tab: Tab
  max: boolean
  toggle: () => void
  pageSize: number
  setSize: (n: number) => void
  toast: (s: string) => void
}
export function Results({ tab, max, toggle, pageSize, setSize, toast }: Props) {
  const [messages, setMessages] = useState(false)
  const [filter, setFilter] = useState(''),
    [search, setSearch] = useState(false)
  const [page, setPage] = useState(1)
  const [sort, setSort] = useState({ index: -1, dir: 1 })
  const [detail, setDetail] = useState<{ title: string; value: string }>()
  const [active, setActive] = useState('')
  const grid = useRef<HTMLDivElement>(null)
  const r = tab.result
  const rows = useMemo(() => {
    if (!r) return []
    const q = filter.toLowerCase().trim()
    const list = q
      ? r.rows.filter((row) => row.some((v) => String(v).toLowerCase().includes(q)))
      : [...r.rows]
    if (sort.index >= 0)
      list.sort((a, b) => {
        const x = a[sort.index],
          y = b[sort.index]
        return (
          sort.dir *
          (isNumber(r.columns[sort.index]) && Number.isFinite(Number(x)) && Number.isFinite(Number(y))
            ? Number(x) - Number(y)
            : String(x).localeCompare(String(y), 'zh-CN', { numeric: true }))
        )
      })
    return list
  }, [r, filter, sort])
  const pages = Math.max(1, Math.ceil(rows.length / pageSize))
  const first = (page - 1) * pageSize
  const pagination = Array.from({ length: pages }, (_, i) => i + 1).filter(
    (n) =>
      n === 1 ||
      n === pages ||
      Math.abs(page - n) <= 1 ||
      (page < 3 && n < 5) ||
      (page > pages - 2 && n > pages - 4),
  )
  useEffect(() => {
    setPage(1)
    setSort({ index: -1, dir: 1 })
    setFilter('')
    setActive('')
    setSearch(false)
    setMessages(!!tab.error || (!!r && r.affected !== undefined))
  }, [r, tab.error])
  useEffect(() => setPage(1), [pageSize])
  useEffect(() => {
    grid.current?.scrollTo(0, 0)
    setActive('')
  }, [page, pageSize, sort, filter])
  function copy(v: string) {
    navigator.clipboard.writeText(v).then(
      () => toast('已复制到剪贴板'),
      () => toast('无法访问剪贴板'),
    )
  }
  const empty = !r || !r.columns.length
  return (
    <section className="results">
      <div className="result-head">
        <div className="result-tabs">
          <button className={!messages ? 'active' : ''} onClick={() => setMessages(false)}>
            <Table2 size={16} />
            查询结果
          </button>
          <button className={messages ? 'active' : ''} onClick={() => setMessages(true)}>
            <SquareTerminal size={16} />
            执行信息
          </button>
        </div>
        {r && !tab.running && (
          <div className="stats">
            <CircleCheck size={15} />
            <span>{r.affected !== undefined ? '影响 ' + r.affected + ' 行' : r.rows.length + ' 行'}</span>
            <i /> <span>{duration(r.elapsed)}</span>
            {r.truncated && <b title="达到行数或容量上限，导出只含已返回的数据">已截断</b>}
          </div>
        )}
        <div className="grow" />
        {!empty && !messages && (
          <div className="result-actions">
            {search ? (
              <>
                <SearchBox
                  label="筛选结果"
                  value={filter}
                  change={(v) => {
                    setFilter(v)
                    setPage(1)
                  }}
                  autoFocus
                />
                <button
                  className="icon"
                  title="关闭筛选"
                  onClick={() => {
                    setSearch(false)
                    setFilter('')
                    setPage(1)
                  }}
                >
                  <X />
                </button>
              </>
            ) : (
              <button className="icon" title="筛选结果" onClick={() => setSearch(true)}>
                <Search />
              </button>
            )}
            <Menu
              label="导出结果"
              disabled={!rows.length}
              className="export-btn"
              button={
                <>
                  <Download size={16} />
                  <span>导出</span>
                  <ChevronDown size={14} />
                </>
              }
            >
              <div className="menu-title">
                导出{filter ? '筛选后的' : '已返回的'} {rows.length} 行
              </div>
              {(['csv', 'json'] as const).map((fmt) => (
                <button key={fmt} onClick={() => exportRows(fmt, tab.title, r.columns, rows)}>
                  {fmt === 'csv' ? <FileSpreadsheet /> : <Braces />}导出 {fmt.toUpperCase()}
                </button>
              ))}
            </Menu>
          </div>
        )}
        <span className="divider" />
        <button className="icon" title={max ? '还原布局' : '最大化结果'} onClick={toggle}>
          {max ? <Minimize2 /> : <Maximize2 />}
        </button>
      </div>
      {tab.running ? (
        <div className="nothing">
          <LoaderCircle className="spin" />
          正在执行…
        </div>
      ) : messages ? (
        <div className="messages">
          {tab.error ? (
            <div className="query-error">
              <CircleAlert />
              {tab.error}
            </div>
          ) : r ? (
            <div className="query-success">
              <CircleCheck />
              执行成功 ·{' '}
              {r.affected !== undefined ? '影响 ' + r.affected + ' 行' : '返回 ' + r.rows.length + ' 行'} ·
              用时 {duration(r.elapsed)}
              {r.truncated ? ' · 已达到返回上限' : ''}
            </div>
          ) : (
            '暂无执行记录'
          )}
          {tab.lastText && (
            <>
              <small>{tab.time}</small>
              <pre>{tab.lastText}</pre>
            </>
          )}
        </div>
      ) : empty ? (
        <div className="nothing">
          <SquareTerminal />
          {tab.error ? '执行失败，请查看执行信息' : r ? '执行成功，无结果集' : '运行命令后在此查看结果'}
        </div>
      ) : (
        <>
          <div className="grid-scroll" ref={grid}>
            <table className="data-grid">
              <thead>
                <tr>
                  <th className="row-index">#</th>
                  {r.columns.map((f, i) => {
                    const Sort = sort.index !== i ? ArrowUpDown : sort.dir === 1 ? ArrowUp : ArrowDown
                    return (
                      <th key={i} title={f.name + (f.type ? ' · ' + f.type : '')}>
                        <button
                          onClick={() => {
                            setPage(1)
                            setSort((prev) =>
                              prev.index !== i
                                ? { index: i, dir: 1 }
                                : prev.dir === 1
                                  ? { index: i, dir: -1 }
                                  : { index: -1, dir: 1 },
                            )
                          }}
                        >
                          <FieldIcon field={f} />
                          <span className="ellipsis">{f.name}</span>
                          <Sort className={sort.index === i ? 'sort on' : 'sort'} />
                        </button>
                      </th>
                    )
                  })}
                </tr>
              </thead>
              <tbody>
                {rows.slice(first, first + pageSize).map((row, i) => (
                  <tr key={i}>
                    <td className="row-index">{first + i + 1}</td>
                    {row.map((v, j) => {
                      const key = i + ':' + j,
                        field = r.columns[j],
                        value = v === null ? 'NULL' : String(v)
                      return (
                        <td
                          key={j}
                          title={value.slice(0, 300)}
                          tabIndex={0}
                          className={key === active ? 'chosen' : ''}
                          onFocus={() => setActive(key)}
                          onClick={() => setActive(key)}
                          onDoubleClick={() => setDetail({ title: field.name, value })}
                          onKeyDown={(e) => {
                            if (e.key === 'Enter') setDetail({ title: field.name, value })
                            if ((e.ctrlKey || e.metaKey) && e.key === 'c') {
                              e.preventDefault()
                              copy(value)
                            }
                          }}
                        >
                          {cell(v, field)}
                        </td>
                      )
                    })}
                  </tr>
                ))}
              </tbody>
            </table>
            {!rows.length && <div className="nothing">{filter ? '没有匹配的行' : '查询结果为空'}</div>}
          </div>
          <footer className="pager">
            <span>
              共 {rows.length} 行{r.truncated ? '（已截断）' : ''}
            </span>
            <label>
              <select
                value={pageSize}
                aria-label="每页行数"
                onChange={(e) => {
                  setSize(Number(e.target.value))
                  setPage(1)
                }}
              >
                {[10, 20, 50, 100].map((n) => (
                  <option key={n} value={n}>
                    {n} 行 / 页
                  </option>
                ))}
              </select>
              <ChevronDown size={13} />
            </label>
            <div className="grow" />
            <button
              className="page-btn"
              title="上一页"
              disabled={page <= 1}
              onClick={() => setPage(page - 1)}
            >
              <ChevronLeft size={16} />
            </button>
            {pagination.map((n, i) => (
              <span className="page-wrap" key={n}>
                {i > 0 && pagination[i - 1] + 1 < n && <small>…</small>}
                <button className={'page-btn' + (page === n ? ' active' : '')} onClick={() => setPage(n)}>
                  {n}
                </button>
              </span>
            ))}
            <button
              className="page-btn"
              title="下一页"
              disabled={page >= pages}
              onClick={() => setPage(page + 1)}
            >
              <ChevronRight size={16} />
            </button>
          </footer>
        </>
      )}
      {detail && (
        <Modal close={() => setDetail(undefined)} title={detail.title} wide>
          <div className="modal-body">
            <pre>{detail.value}</pre>
          </div>
          <div className="modal-footer">
            <button className="primary" onClick={() => copy(detail.value)}>
              <Copy size={16} />
              复制值
            </button>
          </div>
        </Modal>
      )}
    </section>
  )
}
