import { useEffect, useState } from 'react'
import {
  ArrowRight,
  ArrowLeft,
  ArrowRightLeft,
  ChevronDown,
  Clock3,
  Database,
  DatabaseZap,
  FileCode2,
  TableProperties,
  Info,
  LoaderCircle,
  Plus,
  RefreshCw,
  Settings2,
  Table2,
} from 'lucide-react'
import { api, engines, Source, Table } from './model'
import {
  cursorFields,
  defaultCursor,
  Job,
  key,
  label,
  Mode,
  Schedule,
  Selection,
  Snapshot,
  Spec,
  SyncPolicy,
  targetSchema,
} from './sync'
import { DbIcon, SearchBox } from './ui'
import { DDLDialog } from './DDLDialog'
import { MonitorPolicy } from './Monitor'

export function Picker({
  title,
  options,
  value,
  change,
  disabled,
  placeholder,
}: {
  title: string
  options: Source[]
  value: string
  change: (v: string) => void
  disabled: boolean
  placeholder?: string
}) {
  const src = options.find((s) => s.id === value)
  return (
    <label className="sync-field">
      {title}
      <div className="db-select">
        {src ? <DbIcon kind={src.kind} /> : <Database size={17} />}
        <select
          aria-label={title}
          value={value}
          required
          disabled={disabled}
          onChange={(e) => change(e.target.value)}
        >
          {!src && (
            <option value="">{placeholder || (title === '源库' ? '选择源库' : '请选择可写目标库')}</option>
          )}
          {options.map((s) => (
            <option key={s.id} value={s.id}>
              {s.environment === 'prod' ? '【生产】' : ''}
              {s.name} · {engines[s.kind]}
              {s.demo ? ' 示例' : ''}
            </option>
          ))}
        </select>
        <ChevronDown size={15} />
      </div>
    </label>
  )
}

export function SyncForm({
  onDDL,
  sources,
  initial,
  back,
  connect,
  saved,
  serverTime,
  dingTalk,
}: {
  onDDL: (id: string, n: number) => void
  sources: Source[]
  initial?: Job
  back?: () => void
  connect: () => void
  saved: () => void
  serverTime: string
  dingTalk: Snapshot['dingTalk']
}) {
  const kafka = sources.some((s) => s.kind === 'kafka')
  const doris = sources.some((s) => s.kind === 'doris')
  const elasticsearch = sources.some((s) => s.kind === 'elasticsearch')
  const commandOnly = sources.some(
    (s) => s.kind === 'mongodb' || s.kind === 'rabbitmq' || s.kind === 'rocketmq',
  )
  const origins = sources.filter(
    (s) =>
      s.kind !== 'redis' &&
      s.kind !== 'kafka' &&
      s.kind !== 'doris' &&
      s.kind !== 'elasticsearch' &&
      s.kind !== 'mongodb' &&
      s.kind !== 'rabbitmq' &&
      s.kind !== 'rocketmq' &&
      !s.syncOnly,
  )
  const [origin, setOrigin] = useState(
    initial?.source || origins.find((s) => !s.demo)?.id || origins[0]?.id || '',
  )
  const src = origins.find((s) => s.id === origin)
  const clickhouse = src?.kind === 'clickhouse'
  const targets = sources.filter(
    (s) =>
      s.id !== origin &&
      s.kind !== 'redis' &&
      s.kind !== 'kafka' &&
      s.kind !== 'clickhouse' &&
      s.kind !== 'doris' &&
      s.kind !== 'elasticsearch' &&
      s.kind !== 'mongodb' &&
      s.kind !== 'rabbitmq' &&
      s.kind !== 'rocketmq' &&
      (src?.demo ? s.syncOnly : !s.demo && s.writable),
  )
  const [target, setTarget] = useState(initial?.target || '')
  const dest = targets.find((s) => s.id === target) || (src?.demo ? targets[0] : undefined)
  const [pending, setPending] = useState<Selection[]>()
  const [name, setName] = useState(initial?.name || '')
  const [tables, setTables] = useState<Table[]>([])
  const [destination, setDestination] = useState<Table[]>([])
  const [selected, setSelected] = useState<Selection[]>(initial?.tables || [])
  const [mode, setMode] = useState<Mode>(initial?.mode || 'full')
  const [schedule, setSchedule] = useState<Schedule>(initial?.schedule || { type: 'manual' })
  const [policy, setPolicy] = useState<SyncPolicy>({
    maxRetries: initial?.maxRetries || 0,
    retryDelay: initial?.retryDelay || 10,
    notifyFailure: !!initial?.notifyFailure,
  })
  const [filter, setFilter] = useState('')
  const [refresh, bump] = useState(0)
  const [loading, setLoading] = useState(true)
  const [saving, setSaving] = useState(false)
  const [loadError, setLoadError] = useState('')
  const [error, setError] = useState('')
  const locked = !!initial
  useEffect(() => {
    if (clickhouse) setMode('full')
  }, [clickhouse])
  useEffect(() => {
    const abort = new AbortController()
    setLoading(true)
    setLoadError('')
    setError('')
    const load = (id?: string) =>
      id ? api<Table[]>('sources/' + id + '/schema', undefined, abort.signal) : Promise.resolve([])
    Promise.all([load(origin), load(dest?.id)])
      .then(([a, b]) => {
        if (abort.signal.aborted) return
        setTables(a.filter((t) => !t.view))
        setDestination(b)
      })
      .catch((e) => {
        if (!abort.signal.aborted) setLoadError(e.message)
      })
      .finally(() => {
        if (!abort.signal.aborted) setLoading(false)
      })
    return () => abort.abort()
  }, [origin, dest?.id, refresh])
  const lookup = new Map(destination.map((t) => [key(t), t]))
  const choices = new Map(selected.map((t) => [key(t), t]))
  const tableMap = new Map(tables.map((t) => [key(t), t]))
  const absent = (t: Selection) =>
    !!dest && !lookup.has(key({ name: t.name, namespace: targetSchema(t, dest) }))
  const missing = selected.filter(absent)
  function issue(t: Table) {
    const d = lookup.get(key({ ...t, namespace: targetSchema(t, dest) }))
    if (d?.view) return '同名视图'
    if (!d && t.fields.some((f) => f.generated) && src?.kind !== 'postgres') return '含生成列'
    if (
      d &&
      (d.fields.length !== t.fields.length || d.fields.some((f) => !t.fields.some((c) => c.name === f.name)))
    )
      return '字段不匹配'
    if (d?.fields.some((f) => f.generated)) return '含生成列'
    if (mode === 'incremental') {
      if (!t.fields.some((f) => f.primary)) return '缺少主键'
      if (!cursorFields(t).length) return '缺少游标列'
      if (d && t.fields.some((f) => !!f.primary !== !!d.fields.find((c) => c.name === f.name)?.primary))
        return '主键不匹配'
    }
    return ''
  }
  const filtered = tables.filter((t) => label(t).toLowerCase().includes(filter.toLowerCase().trim()))
  const eligible = filtered.filter((t) => !issue(t))
  const all = eligible.length > 0 && eligible.every((t) => choices.has(key(t)))
  function toggle(many: Table[], on: boolean) {
    const next = new Map(choices)
    for (const t of many) {
      if (!on) next.delete(key(t))
      else if (!next.has(key(t)))
        next.set(key(t), { name: t.name, namespace: t.namespace, cursor: defaultCursor(t) })
    }
    setSelected([...next.values()])
    setError('')
  }
  const valid =
    selected.length > 0 &&
    selected.length <= 100 &&
    selected.every((t) => {
      const tbl = tableMap.get(key(t))
      return tbl && !issue(tbl) && (mode === 'full' || cursorFields(tbl).some((f) => f.name === t.cursor))
    })
  async function submit() {
    if (!dest || !valid || missing.length) return
    setSaving(true)
    setError('')
    const spec: Spec = {
      source: origin,
      target: dest.id,
      name: name.trim(),
      mode,
      schedule,
      ...policy,
      tables: selected.map((t) => (mode === 'full' ? { name: t.name, namespace: t.namespace } : t)),
    }
    try {
      await api('sync' + (initial ? '/' + initial.id : ''), spec, undefined, initial ? 'PUT' : 'POST')
      saved()
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setSaving(false)
    }
  }
  return (
    <>
      <div className="page-title">
        {back && (
          <button className="icon" onClick={back} title="返回任务列表">
            <ArrowLeft />
          </button>
        )}
        <div>
          <h1>{initial ? '编辑同步任务' : '新建同步任务'}</h1>
          <p>
            {locked ? '修改名称、执行计划和失败策略会保留原有游标。' : '选择源库和目标库，按同名表同步数据。'}
          </p>
        </div>
        {!locked && (
          <button className="outline" onClick={connect}>
            <Plus size={16} />
            新建连接
          </button>
        )}
      </div>
      {kafka && (
        <div className="db-note">
          <Info size={15} />
          Kafka 连接不支持数据同步，不会出现在源库或目标库选择中。
        </div>
      )}
      {doris && (
        <div className="db-note">
          <Info size={15} />
          SelectDB / Doris 连接不支持数据同步，不会出现在源库或目标库选择中。
        </div>
      )}
      {elasticsearch && (
        <div className="db-note">
          <Info size={15} />
          Elasticsearch 仅支持只读查询，不支持数据同步，不会出现在源库或目标库选择中。
        </div>
      )}
      {commandOnly && (
        <div className="db-note">
          <Info size={15} />
          MongoDB / RabbitMQ / RocketMQ
          仅支持只读查询与命令控制台，暂不支持数据同步，不会出现在源库或目标库选择中。
        </div>
      )}
      <div className="sync-columns">
        <section className="sync-card mapping">
          <div className="sync-head">
            <ArrowRightLeft />
            <h2>同步对象</h2>
            <div className="grow" />
            <button className="icon" onClick={() => bump((n) => n + 1)} title="刷新库表">
              <RefreshCw className={loading ? 'spin' : ''} />
            </button>
          </div>
          <div className="db-pair">
            <Picker
              title="源库"
              options={origins}
              disabled={locked}
              value={origin}
              change={(v) => {
                setOrigin(v)
                setTarget('')
                setSelected([])
                setFilter('')
              }}
            />
            <span>
              <ArrowRight size={19} />
            </span>
            <Picker
              title="目标库"
              options={targets}
              disabled={locked}
              value={dest?.id || ''}
              change={(v) => {
                setTarget(v)
                setSelected([])
              }}
            />
          </div>
          {src?.demo ? (
            <div className="db-note">
              <Info size={15} />
              示例数据仅写入本机内存。勾选标有「待建表」的源表可预览建表 SQL。
            </div>
          ) : (
            <div className="db-note">
              <Info size={15} />
              {targets.length
                ? '缺失表可先预览 SQL 并确认建表。已有目标表不会被修改结构。'
                : '请先新建可写的 MySQL 或 PostgreSQL 目标连接。'}
            </div>
          )}
          <div className="sync-table-head">
            <h2>同步表</h2>
            <span>
              已选 {selected.length} / {tables.length}
            </span>
            <div className="grow" />
            <SearchBox label="搜索表名" value={filter} change={setFilter} />
          </div>
          {loadError ? (
            <div className="query-error">{loadError}</div>
          ) : loading ? (
            <div className="nothing">
              <LoaderCircle className="spin" />
              正在读取库表…
            </div>
          ) : (
            <div className="table-choices">
              <div className="choice heading">
                <input
                  type="checkbox"
                  aria-label="全选可用表"
                  disabled={locked || !eligible.length}
                  checked={all}
                  onChange={(e) => toggle(eligible, e.target.checked)}
                />
                <span>源表</span>
                <span>{mode === 'full' ? '字段数' : '增量游标'}</span>
                <span>目标表</span>
              </div>
              {filtered.map((t) => {
                const id = key(t),
                  sel = choices.get(id),
                  problem = issue(t)
                const targetName = label({ ...t, namespace: targetSchema(t, dest) })
                return (
                  <div className={'choice' + (sel ? ' checked' : '')} key={id}>
                    <input
                      id={'tbl-' + tables.indexOf(t)}
                      type="checkbox"
                      disabled={locked || (!sel && !!problem)}
                      aria-label={'选择 ' + label(t)}
                      checked={!!sel}
                      onChange={(e) => toggle([t], e.target.checked)}
                    />
                    <label htmlFor={'tbl-' + tables.indexOf(t)} title={label(t)}>
                      <Table2 size={15} />
                      <span className="ellipsis">{label(t)}</span>
                    </label>
                    {mode === 'full' ? (
                      <span>{t.fields.length}</span>
                    ) : (
                      <select
                        aria-label={label(t) + ' 增量游标'}
                        value={sel?.cursor || ''}
                        disabled={locked || !sel}
                        onChange={(e) =>
                          setSelected(
                            selected.map((v) => (key(v) === id ? { ...v, cursor: e.target.value } : v)),
                          )
                        }
                      >
                        <option value="">选择字段</option>
                        {cursorFields(t).map((f) => (
                          <option key={f.name} value={f.name}>
                            {f.name}
                            {f.primary ? ' (PK)' : ''}
                          </option>
                        ))}
                      </select>
                    )}
                    {!problem && absent(t) ? (
                      <span className="ddl-missing" title={'将创建 ' + targetName}>
                        <TableProperties size={13} />
                        待建表
                      </span>
                    ) : (
                      <span className={'ellipsis' + (problem ? ' error' : '')} title={problem || targetName}>
                        {problem || (dest ? targetName : '—')}
                      </span>
                    )}
                  </div>
                )
              })}
              {!filtered.length && (
                <div className="nothing">{filter ? '没有匹配的表' : '源库没有可用的表'}</div>
              )}
            </div>
          )}
        </section>
        <form
          className="sync-card configure"
          onSubmit={(e) => {
            e.preventDefault()
            void submit()
          }}
        >
          <div className="sync-head">
            <Settings2 />
            <h2>任务配置</h2>
          </div>
          <label className="sync-field">
            任务名称
            <input
              required
              placeholder="例如 订单库每日备份"
              value={name}
              maxLength={64}
              onChange={(e) => setName(e.target.value)}
            />
          </label>
          <div className="sync-field">
            同步模式
            <div className="sync-switch">
              <button
                type="button"
                aria-pressed={mode === 'full'}
                disabled={locked}
                onClick={() => setMode('full')}
              >
                <Database size={16} />
                全量同步
              </button>
              <button
                type="button"
                aria-pressed={mode === 'incremental'}
                disabled={locked || clickhouse}
                onClick={() => setMode('incremental')}
              >
                <DatabaseZap size={16} />
                增量同步
              </button>
            </div>
            <p>
              {clickhouse
                ? 'ClickHouse 仅支持全量同步到 MySQL/PostgreSQL（排序键非唯一，不支持增量）。'
                : mode === 'full'
                  ? '在同一事务内替换目标表数据，任一表失败则整批回滚。'
                  : '首次合并存量。递增主键仅追新增，更新时间可同步修改。游标不可为空，不同步删除。'}
            </p>
          </div>
          <label className="sync-field">
            执行计划
            <select
              value={schedule.type}
              onChange={(e) =>
                setSchedule(
                  e.target.value === 'daily'
                    ? { type: 'daily', at: '02:00' }
                    : e.target.value === 'interval'
                      ? { type: 'interval', minutes: 30 }
                      : { type: 'manual' },
                )
              }
            >
              <option value="manual">手动执行</option>
              <option value="interval">固定间隔</option>
              <option value="daily">每天定时</option>
            </select>
          </label>
          {schedule.type === 'daily' && (
            <label className="sync-inline">
              每天执行时间
              <input
                aria-label="每天执行时间"
                required
                type="time"
                value={schedule.at}
                onChange={(e) => setSchedule({ ...schedule, at: e.target.value })}
              />
            </label>
          )}
          {schedule.type === 'interval' && (
            <label className="sync-inline">
              每
              <input
                aria-label="间隔分钟数"
                type="number"
                required
                min={1}
                max={10080}
                value={schedule.minutes || ''}
                onChange={(e) => setSchedule({ ...schedule, minutes: Number(e.target.value) })}
              />
              分钟执行一次
            </label>
          )}
          {schedule.type !== 'manual' && (
            <div className="db-note">
              <Clock3 size={14} />
              按服务端时间执行（UTC{serverTime.endsWith('Z') ? '+00:00' : serverTime.slice(-6)}
              ），保存后需手动启用。
            </div>
          )}
          <MonitorPolicy value={policy} change={setPolicy} dingTalk={dingTalk} />
          {error && <div className="query-error">{error}</div>}
          {selected.length > 100 && <div className="query-error">单个任务最多 100 张表</div>}
          {missing.length > 0 && !loading && !loadError ? (
            <div className="sync-submit ddl-required">
              <p>
                需新建 <strong>{missing.length}</strong> 张目标表
                {selected.length > missing.length
                  ? '，跳过 ' + (selected.length - missing.length) + ' 张已有表'
                  : ''}
              </p>
              <button
                type="button"
                className="primary"
                disabled={!valid || saving}
                onClick={() => setPending(missing)}
              >
                <FileCode2 size={16} />
                预览建表 SQL
              </button>
              <p>确认建表后可继续{initial ? '编辑' : '创建'}任务</p>
            </div>
          ) : (
            <div className="sync-submit">
              <button
                type="submit"
                className="primary"
                disabled={!dest || !name.trim() || loading || !valid || !!loadError || saving}
              >
                {saving && <LoaderCircle className="spin" size={16} />}
                {initial ? '保存修改' : '创建任务'}
              </button>
              <p>保存配置不会写入目标库</p>
            </div>
          )}
        </form>
        {pending && src && dest && (
          <DDLDialog
            source={src}
            target={dest}
            tables={pending}
            close={(n) => {
              setPending(undefined)
              if (n !== undefined) {
                bump((v) => v + 1)
                onDDL(dest.id, n)
              }
            }}
          />
        )}
      </div>
    </>
  )
}
