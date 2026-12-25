import { useEffect, useRef, useState } from 'react'
import {
  ArrowRight,
  ChevronDown,
  GitCompareArrows,
  Info,
  KeyRound,
  LoaderCircle,
  Plus,
  RefreshCw,
  ShieldCheck,
  Square,
  Table2,
} from 'lucide-react'
import { api, Source, Table } from './model'
import { key, label, Selection, targetSchema } from './sync'
import { Picker } from './SyncForm'
import { CompareReport, Report } from './CompareReport'
import { ComparePreview, Repair } from './ComparePreview'
import './compare.css'

export interface CompareSelection {
  source: string
  target: string
  table: Pick<Selection, 'name' | 'namespace'>
}

interface Props {
  initial?: CompareSelection
  sources: Source[]
  connect: () => void
  sync: () => void
  refreshSchema: (id: string) => void
  toast: (text: string) => void
}

function TableInfo({ title, table }: { title: string; table: Table }) {
  return (
    <section className="sync-card compare-info">
      <div className="sync-head">
        <Table2 />
        <h2>{title}</h2>
        <span className="ellipsis" title={label(table)}>
          {label(table)}
        </span>
        <div className="grow" />
        <small>{table.fields.length} 列</small>
      </div>
      <ul>
        {table.fields.map((f) => (
          <li key={f.name}>
            {f.primary ? <KeyRound size={14} aria-label="主键" /> : <i />}
            <span>{f.name}</span>
            <code>{f.type}</code>
          </li>
        ))}
      </ul>
    </section>
  )
}

type Pair = { from: Table; to: Table }
type ConnectionPair = { source: string; target: string }
export function ComparePage({ initial, sources, connect, sync, refreshSchema, toast }: Props) {
  const origins = sources.filter(
    (s) =>
      s.kind !== 'redis' &&
      s.kind !== 'clickhouse' &&
      s.kind !== 'kafka' &&
      s.kind !== 'doris' &&
      s.kind !== 'elasticsearch' &&
      s.kind !== 'mongodb' &&
      s.kind !== 'rabbitmq' &&
      s.kind !== 'rocketmq' &&
      !s.syncOnly,
  )
  const [origin, setOrigin] = useState(initial?.source || origins.find((s) => !s.demo)?.id || 'shop_demo')
  const src = origins.find((s) => s.id === origin)
  const targets = sources.filter(
    (s) =>
      s.id !== origin &&
      s.kind !== 'redis' &&
      s.kind !== 'clickhouse' &&
      s.kind !== 'kafka' &&
      s.kind !== 'doris' &&
      s.kind !== 'elasticsearch' &&
      s.kind !== 'mongodb' &&
      s.kind !== 'rabbitmq' &&
      s.kind !== 'rocketmq' &&
      (src?.demo ? s.syncOnly : !s.demo),
  )
  const [dest, setDest] = useState(initial?.target || '')
  const target = targets.find((s) => s.id === dest) || (src?.demo ? targets[0] : undefined)
  const targetID = target?.id
  const [pairs, setPairs] = useState<Pair[]>([])
  const [selected, select] = useState('')
  const [reload, setReload] = useState(0)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [report, setReport] = useState<Report>()
  const [tab, setTab] = useState<Repair>('data')
  const [preview, setPreview] = useState<Repair>()
  const [pending, setPending] = useState(false)
  const process = useRef<AbortController>()
  const pair = pairs.find((p) => key(p.from) === selected)
  const request = pair &&
    targetID && {
      source: origin,
      target: targetID,
      table: { namespace: pair.from.namespace, name: pair.from.name },
    }
  useEffect(() => () => process.current?.abort(), [])
  useEffect(() => {
    setReport(undefined)
    setError('')
    setPairs([])
    setTab('data')
    setLoading(!!targetID)
    if (!targetID) return
    const controller = new AbortController()
    const load = (id: string) => api<Table[]>('sources/' + id + '/schema', undefined, controller.signal)
    Promise.all([load(origin), load(targetID)])
      .then(([a, b]) => {
        if (controller.signal.aborted) return
        const lookup = new Map(b.filter((t) => !t.view).map((t) => [key(t), t]))
        const list: Pair[] = []
        for (const from of a) {
          const to = lookup.get(key({ name: from.name, namespace: targetSchema(from, target) }))
          if (to && !from.view) list.push({ from, to })
        }
        setPairs(list)
        const preset = initial?.source === origin && initial.target === targetID ? initial.table : undefined
        const demo = origin === 'shop_demo' && list.find((p) => p.from.name === 'products')
        select((previous) => {
          if (list.some((p) => key(p.from) === previous)) return previous
          if (preset) return key(preset)
          return demo ? key(demo.from) : ''
        })
      })
      .catch((e) => {
        if (!controller.signal.aborted) setError(e.message)
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false)
      })
    return () => controller.abort()
  }, [origin, targetID, reload, initial])
  function changePair(next: Partial<ConnectionPair>) {
    if (next.source) setOrigin(next.source)
    setDest(next.target || '')
    select('')
    setPairs([])
    setReport(undefined)
  }
  async function compare(preferred?: Repair) {
    if (!request || pending) return
    const controller = new AbortController()
    process.current = controller
    setPending(true)
    setError('')
    setReport(undefined)
    try {
      const result = await api<Report>('sync/compare', request, controller.signal)
      if (controller.signal.aborted) return
      setReport(result)
      setTab(preferred || (result.dataError && !result.schemaError ? 'schema' : 'data'))
    } catch (e) {
      if (!controller.signal.aborted) setError((e as Error).message)
    } finally {
      setPending(false)
    }
  }
  return (
    <main className="page sync-page compare-page">
      <div className="page-inner">
        <div className="page-title">
          <div>
            <h1>数据比对</h1>
            <p>核对两端的表结构与行数据，按主键定位差异。</p>
          </div>
          <button className="outline" onClick={connect} disabled={pending}>
            <Plus size={16} />
            新建连接
          </button>
        </div>
        <div className="sync-card compare-config">
          <div className="compare-pickers">
            <div className="db-pair">
              <Picker
                title="源库"
                options={origins}
                value={origin}
                change={(source) => changePair({ source })}
                disabled={pending}
              />
              <span>
                <ArrowRight size={18} />
              </span>
              <Picker
                title="目标库"
                placeholder="选择目标库"
                options={targets}
                value={targetID || ''}
                change={(target) => changePair({ target })}
                disabled={pending}
              />
            </div>
            <label className="sync-field">
              比对表
              <div className="db-select">
                <Table2 size={17} />
                <select
                  aria-label="比对表"
                  disabled={loading || !pairs.length || pending}
                  value={pair ? selected : ''}
                  onChange={(e) => {
                    select(e.target.value)
                    setReport(undefined)
                    setError('')
                  }}
                >
                  {!pair && <option value="">{loading ? '读取表结构…' : '选择同名表'}</option>}
                  {pairs.map(({ from }) => (
                    <option key={key(from)} value={key(from)}>
                      {label(from)}
                    </option>
                  ))}
                </select>
                <ChevronDown size={15} />
              </div>
            </label>
            <button
              type="button"
              className="icon"
              title="刷新比对表"
              disabled={!targetID || loading || pending}
              onClick={() => setReload((n) => n + 1)}
            >
              <RefreshCw className={loading ? 'spin' : ''} />
            </button>
            {pending ? (
              <button className="outline danger" onClick={() => process.current?.abort()}>
                <Square size={14} />
                取消比对
              </button>
            ) : (
              <button className="primary" disabled={!request || loading} onClick={() => compare()}>
                <GitCompareArrows size={16} />
                {report ? '重新比对' : '开始比对'}
              </button>
            )}
          </div>
          {error ? (
            <div className="query-error" role="alert">
              {error}
            </div>
          ) : !targets.length ? (
            <div className="db-note">
              <Info size={15} />
              请再连接一个 MySQL 或 PostgreSQL 数据库，可使用只读账号。
            </div>
          ) : targetID && !loading && (!pairs.length || (selected && !pair)) ? (
            <div className="db-note">
              <Info size={15} />
              {pairs.length ? '原表已不存在，请重新选择。' : '两端没有可比对的同名表。'}
              <button onClick={sync}>去数据同步建表</button>
            </div>
          ) : (
            <div className="db-note">
              <ShieldCheck size={15} />
              {target && !target.syncOnly && !target.writable
                ? '目标连接只读，可查看差异，不能执行修复。'
                : '比对只读。修复以源库为准，需另行预览 SQL 并确认。'}
              {target && !target.demo && '会扫描两端全表，超时 60 秒。建议在低峰期比对。'}
            </div>
          )}
          {sources.some((s) => s.kind === 'clickhouse') && (
            <div className="db-note">
              <Info size={15} />
              ClickHouse 暂不支持数据比对，不会出现在源库或目标库选择中。
            </div>
          )}
          {sources.some((s) => s.kind === 'kafka') && (
            <div className="db-note">
              <Info size={15} />
              Kafka 连接不支持数据比对，不会出现在源库或目标库选择中。
            </div>
          )}
          {sources.some((s) => s.kind === 'doris') && (
            <div className="db-note">
              <Info size={15} />
              SelectDB / Doris 暂不支持数据比对与结构修复，不会出现在源库或目标库选择中。
            </div>
          )}
          {sources.some((s) => s.kind === 'elasticsearch') && (
            <div className="db-note">
              <Info size={15} />
              Elasticsearch 暂不支持数据比对与修复，不会出现在源库或目标库选择中。
            </div>
          )}
          {sources.some((s) => s.kind === 'mongodb' || s.kind === 'rabbitmq' || s.kind === 'rocketmq') && (
            <div className="db-note">
              <Info size={15} />
              MongoDB / RabbitMQ / RocketMQ
              仅支持只读查询与命令控制台，暂不支持数据比对与修复，不会出现在源库或目标库选择中。
            </div>
          )}
        </div>
        {pending ? (
          <div className="nothing" role="status">
            <LoaderCircle className="spin" />
            正在核对表结构和行数据…
          </div>
        ) : report && target && src && request ? (
          <CompareReport report={report} tab={tab} setTab={setTab} preview={setPreview} />
        ) : pair && !loading ? (
          <div className="compare-tables">
            <TableInfo title="源表" table={pair.from} />
            <TableInfo title="目标表" table={pair.to} />
          </div>
        ) : null}
        {preview && src && target && request && pair && (
          <ComparePreview
            source={src}
            target={target}
            table={pair.to}
            request={request}
            kind={preview}
            close={() => setPreview(undefined)}
            done={(n) => {
              setPreview(undefined)
              if (preview === 'schema') refreshSchema(target.id)
              toast(
                preview === 'schema' ? '已执行结构变更，正在重新比对' : '已修复 ' + n + ' 行，正在重新比对',
              )
              void compare(preview)
            }}
          />
        )}
      </div>
    </main>
  )
}
