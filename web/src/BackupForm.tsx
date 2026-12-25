import { useEffect, useState } from 'react'
import {
  CalendarClock,
  CloudUpload,
  Database,
  FileArchive,
  HardDrive,
  LoaderCircle,
  Table2,
} from 'lucide-react'
import { api, Source, Table } from './model'
import { Selection } from './sync'
import { Picker } from './SyncForm'
import { BackupSelection } from './BackupSelection'
import type { BackupState, BackupSpec } from './BackupPage'

export function BackupForm({
  initialSource,
  sources,
  state,
  busy,
  submit,
}: {
  initialSource?: string
  sources: Source[]
  state: BackupState
  busy: boolean
  submit: (spec: BackupSpec) => void
}) {
  const available = sources.filter(
    (s) =>
      s.kind !== 'kafka' &&
      s.kind !== 'doris' &&
      s.kind !== 'elasticsearch' &&
      s.kind !== 'mongodb' &&
      s.kind !== 'rabbitmq' &&
      s.kind !== 'rocketmq',
  )
  const [source, setSource] = useState(initialSource || '')
  const from =
    available.find((s) => s.id === source) ||
    (!source ? available.find((s) => s.id === 'shop_demo') || available[0] : undefined)
  const [byTable, setByTable] = useState(false)
  const [remote, setRemote] = useState(false)
  const [daily, setDaily] = useState(false)
  const [at, setAt] = useState('02:00')
  const [keep, setKeep] = useState(7)
  const [tables, setTables] = useState<Table[]>([])
  const [selected, setSelected] = useState<Selection[]>([])
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [reload, setReload] = useState(0)
  const id = from?.id
  useEffect(() => {
    setTables([])
    setSelected([])
    setError('')
    setLoading(false)
    if (!id || !byTable) return
    const controller = new AbortController()
    setLoading(true)
    api<Table[]>('sources/' + id + '/schema', undefined, controller.signal)
      .then((data) => {
        if (!controller.signal.aborted) setTables(data.filter((t) => !t.view))
      })
      .catch((e) => {
        if (!controller.signal.aborted) setError(e.message)
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false)
      })
    return () => controller.abort()
  }, [id, byTable, reload])
  const ready =
    !!from && (!byTable || (!loading && selected.length > 0)) && (!remote || state.store.configured)
  const zone = state.serverTime.endsWith('Z') ? '+00:00' : state.serverTime.slice(-6)
  return (
    <section className="sync-card backup-form">
      <form
        onSubmit={(e) => {
          e.preventDefault()
          if (!from || !ready || busy) return
          submit({
            source: from.id,
            scope: byTable ? 'selected' : 'all',
            tables: byTable ? selected : [],
            remote,
            ...(daily ? { at, keep } : {}),
          })
        }}
      >
        {!available.length && (
          <div className="warning">
            当前没有可用于备份的连接：Redis、ClickHouse、Kafka、Doris、Elasticsearch、MongoDB、RabbitMQ 与
            RocketMQ 暂不支持备份。
          </div>
        )}
        <div className="backup-controls">
          <Picker
            title="源库"
            options={available}
            value={from?.id || ''}
            change={(v) => {
              setSource(v)
              setSelected([])
            }}
            disabled={busy}
          />
          <div className="sync-field">
            备份范围
            <div className="sync-switch">
              <button type="button" aria-pressed={!byTable} onClick={() => setByTable(false)} disabled={busy}>
                <Database size={15} />
                整库
              </button>
              <button type="button" aria-pressed={byTable} onClick={() => setByTable(true)} disabled={busy}>
                <Table2 size={15} />
                指定表
              </button>
            </div>
          </div>
          <label className="sync-field">
            执行方式
            <select
              aria-label="执行方式"
              disabled={busy}
              value={daily ? 'daily' : 'manual'}
              onChange={(e) => setDaily(e.target.value === 'daily')}
            >
              <option value="manual">手动备份</option>
              <option value="daily">每日定时</option>
            </select>
          </label>
          <button type="submit" disabled={!ready || busy} className="primary">
            {daily ? <CalendarClock size={16} /> : <FileArchive size={16} />}
            {daily ? '创建并启用计划' : '立即备份'}
          </button>
        </div>
        {daily && (
          <div className="backup-recurring">
            <label className="sync-field">
              每天备份时间
              <input
                type="time"
                aria-label="每天备份时间"
                required
                disabled={busy}
                value={at}
                onChange={(e) => setAt(e.target.value)}
              />
            </label>
            <label className="sync-field">
              保留份数
              <input
                type="number"
                min={1}
                max={100}
                aria-label="保留份数"
                required
                disabled={busy}
                value={keep || ''}
                onChange={(e) => setKeep(Number(e.target.value))}
              />
            </label>
            <p>
              使用服务端时间（UTC{zone}
              ），断开连接或服务重启后请重新启用计划。仅清理该计划的本地旧文件，远端副本保留。
            </p>
          </div>
        )}
      </form>
      {byTable &&
        (loading ? (
          <div className="nothing">
            <LoaderCircle className="spin" size={17} />
            正在读取源表
          </div>
        ) : error ? (
          <div className="query-error">
            {error}
            <button type="button" className="plain" onClick={() => setReload((v) => v + 1)}>
              重新加载
            </button>
          </div>
        ) : (
          <BackupSelection key={id} tables={tables} value={selected} change={setSelected} disabled={busy} />
        ))}
      <div className="backup-store">
        <span>
          <HardDrive size={15} />
          本地归档
        </span>
        <label title={state.store.configured ? '在本机和对象存储各保留一份' : '服务端未配置对象存储'}>
          <input
            aria-label="上传到 S3 / MinIO"
            type="checkbox"
            checked={remote}
            disabled={busy || (!state.store.configured && !remote)}
            onChange={(e) => setRemote(e.target.checked)}
          />
          <CloudUpload size={15} />
          上传到 S3 / MinIO
        </label>
        {!state.store.configured && <span>{state.store.error ? '配置异常' : '未配置'}</span>}
      </div>
      {state.store.error && (
        <div role="alert" className="query-error">
          {state.store.error}
        </div>
      )}
      <p className="backup-hint">
        逻辑备份包含普通表的结构与数据，排除视图、触发器、外键和权限。归档未加密，请妥善保管。
      </p>
    </section>
  )
}
