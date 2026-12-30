import { supports } from './capabilities'
import { lazy, Suspense, useEffect, useRef, useState } from 'react'
import {
  Activity,
  ChartNoAxesColumn,
  CircleAlert,
  Clock3,
  Database,
  Download,
  Gauge,
  Info,
  Layers,
  LockKeyhole,
  Pause,
  Play,
  Plus,
  RefreshCw,
  Timer,
  Zap,
} from 'lucide-react'
import { api, Kind, Source } from './model'
import { Picker } from './SyncForm'
import { LiveTrend } from './LiveTrend'
import { LiveDetails } from './LiveDetails'
import { clock, metrics, metricUnit, nameFor, Snapshot, valueFor } from './live'
import { PerformanceHistory } from './PerformanceHistory'
import { Transactions } from './Transactions'
import { QueryPlan } from './QueryPlan'
import './live.css'
import './performance.css'

const EnginePanel = lazy(() => import('./EnginePanel'))
const SlowHistory = lazy(() => import('./SlowHistory'))

const notes: Record<Kind, string> = {
  mysql:
    '实例指标包含监控自身流量。QPS 按 Questions 计算，TPS 只统计显式提交和回滚。会话和语句摘要以当前库为主。',
  postgres:
    '连接数为实例级，其余业务指标为当前库。TPS 含提交、回滚及采样事务。连接数和活跃会话排除本次采样连接。',
  sqlite:
    'SQLite 示例仅统计当前服务的工作台请求和读取连接池。连接到 MySQL 或 PostgreSQL 可查看数据库会话、锁链和慢 SQL。',
  redis:
    '统计当前实例。速率含监控流量，慢日志显示当前保留条数。客户端仅展示 ID、状态、空闲时长和最近命令名。',
  clickhouse:
    '指标来自 system.metrics / system.events；会话列表来自 system.processes，慢查询排行见引擎诊断。',
  kafka:
    '指标来自 Kafka 集群元数据：Broker、主题、分区与副本状态。消息写入速率为采样区间内日志末端偏移的增量，不采集会话、锁与容量数据。',
  doris:
    '只读监控：会话列表来自 SHOW FULL PROCESSLIST（当前 FE、当前用户权限范围），慢查询按运行 ≥ 5 秒统计；不提供锁等待信息。',
  elasticsearch:
    '只读监控：仅采集集群健康、节点、分片、JVM 堆与磁盘占用等集群级统计，不读取文档内容，也不提供会话列表、锁等待或慢查询表。',
  mongodb:
    '只读监控：指标来自 serverStatus() 与副本集状态；活跃/慢操作为运行中与 ≥5 秒操作数，QPS 由操作计数增量计算，复制延迟在单机部署可能没有数据。',
  rabbitmq:
    '只读监控：指标来自 RabbitMQ Management HTTP API；连接、通道、队列、消费者与消息计数为管理接口当前值，不提供语句级慢查询、锁等待或容量数据。',
  rocketmq:
    '只读监控：指标来自 RocketMQ NameServer 与 Broker 管理接口；Broker、Topic、消费组数量与消息积压为采样值，不提供会话、锁等待或容量数据。',
}
const colors = ['#296bf2', '#0f9884', '#7653ce', '#d68126', '#1788b4']
const icons: Record<string, typeof Gauge> = {
  connections: Database,
  latency: Timer,
  active: Activity,
  waiting: LockKeyhole,
  qps: Zap,
  tps: Zap,
  completed: ChartNoAxesColumn,
  failed: CircleAlert,
  memory: Layers,
  blocked: LockKeyhole,
  brokers: Database,
  topics: Layers,
  messages: Zap,
  underReplicated: CircleAlert,
  offlinePartitions: CircleAlert,
  clusterStatus: CircleAlert,
  nodes: Database,
  unassignedShards: CircleAlert,
  jvmHeapUsedPercent: Layers,
  diskUsedPercent: Gauge,
  slowActive: Activity,
  channels: Activity,
  queues: Layers,
  consumers: Database,
  messagesReady: Zap,
  messagesUnacknowledged: Zap,
  alarms: CircleAlert,
  consumerGroups: Layers,
  backlog: Layers,
  replicationLag: Timer,
}

function Metrics({ data, kind }: { data: Snapshot; kind: Kind }) {
  const { values: v } = data
  const warn = (key: string) =>
    (['waiting', 'blocked', 'failed', 'underReplicated', 'offlinePartitions', 'alarms'].includes(key) &&
      !!v[key]) ||
    (key === 'unassignedShards' && !!v[key]) ||
    (key === 'clusterStatus' && v[key] != null && v[key]! < 2)
  const text = (key: string) => {
    if (key !== 'clusterStatus') return valueFor(key, v[key])
    const status = v[key]
    return status == null ? '—' : status === 2 ? '绿' : status === 1 ? '黄' : status === 0 ? '红' : '—'
  }
  const keys = metrics[kind]
  return (
    <>
      <div className="live-cards">
        {keys.slice(0, 5).map((key, i) => {
          const Icon = icons[key] || Gauge
          const color = warn(key) ? '#cb5428' : colors[i]
          return (
            <div className="sync-card live-stat" key={key}>
              <div>
                <span>{nameFor(key, kind)}</span>
                <strong style={{ color: warn(key) ? color : undefined }}>
                  {text(key)}
                  {v[key] != null && (
                    <small>
                      {key === 'connections' && v.maxConnections
                        ? ' / ' + v.maxConnections
                        : metricUnit(key, kind)}
                    </small>
                  )}
                </strong>
              </div>
              <span className="live-symbol" style={{ color, background: color + '10' }}>
                <Icon size={18} />
              </span>
            </div>
          )
        })}
      </div>
      <div className="live-more">
        {keys.slice(5).map((key) => (
          <span key={key}>
            {nameFor(key, kind)}
            <strong>
              {text(key)}
              {v[key] != null && metricUnit(key, kind)}
            </strong>
          </span>
        ))}
        <span className="grow" />
        <span>
          采样时间 <strong>{clock(data.at)}</strong>
        </span>
      </div>
    </>
  )
}

function download(data: Snapshot, kind: Kind) {
  const a = document.createElement('a')
  a.download = 'DataDeck-' + kind + '-' + data.at.slice(0, 19).replaceAll(':', '-') + '.json'
  a.href = URL.createObjectURL(
    new Blob([JSON.stringify({ kind, ...data }, null, 2)], { type: 'application/json' }),
  )
  a.click()
  window.setTimeout(() => URL.revokeObjectURL(a.href), 30000)
}

interface Props {
  initialMode?: 'history' | 'slow'
  openCommand: (source: Source, command: string) => void
  sources: Source[]
  source: Source
  change: (id: string) => void
  connect: () => void
}

export function LivePage(props: Omit<Props, 'source'> & { source?: Source }) {
  const [interval, setIntervalSec] = useState(5)
  return (
    <main className="page sync-page live-page">
      {props.source ? (
        <LiveMonitor
          key={props.source.id}
          {...props}
          source={props.source}
          interval={interval}
          setIntervalSec={setIntervalSec}
        />
      ) : (
        <div className="page-inner">
          <Picker
            title="监控连接"
            options={props.sources}
            value=""
            change={props.change}
            disabled={false}
            placeholder="连接已断开，请重新选择"
          />
        </div>
      )}
    </main>
  )
}
function LiveMonitor({
  initialMode,
  openCommand,
  sources,
  source,
  change,
  connect,
  interval,
  setIntervalSec,
}: Props & { interval: number; setIntervalSec: (n: number) => void }) {
  const { kind, id } = source
  const fingerprints = kind === 'mysql' || kind === 'postgres'
  const [mode, choose] = useState(
    initialMode === 'slow' && !fingerprints ? 'history' : (initialMode ?? 'live'),
  )
  const current = mode === 'live' || mode === 'tx'
  const [data, setData] = useState<Snapshot>()
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [paused, setPaused] = useState(false)
  const [hidden, setHidden] = useState(document.hidden)
  const [manual, setManual] = useState(0)
  const previous = useRef(0)
  const [minutes, setMinutes] = useState(5)
  const [left, setLeft] = useState(kind === 'elasticsearch' ? 'unassignedShards' : 'latency')
  const [right, setRight] = useState(
    kind === 'postgres'
      ? 'tps'
      : kind === 'kafka'
        ? 'messages'
        : kind === 'doris'
          ? 'connections'
          : kind === 'elasticsearch'
            ? 'jvmHeapUsedPercent'
            : kind === 'mongodb' || kind === 'rabbitmq'
              ? 'connections'
              : kind === 'rocketmq'
                ? 'brokers'
                : 'qps',
  )
  useEffect(() => {
    const visibility = () => setHidden(document.hidden)
    document.addEventListener('visibilitychange', visibility)
    return () => document.removeEventListener('visibilitychange', visibility)
  }, [])
  useEffect(() => {
    const once = previous.current !== manual
    previous.current = manual
    if (!current || hidden || (paused && !once)) {
      setLoading(false)
      return
    }
    const ctrl = new AbortController()
    let timer = 0
    const collect = async () => {
      setLoading(true)
      try {
        const frame = await api<Snapshot>('live/' + encodeURIComponent(id), undefined, ctrl.signal)
        if (!ctrl.signal.aborted) {
          setData(frame)
          setError('')
        }
      } catch (e) {
        if (!ctrl.signal.aborted) {
          setData(undefined)
          setError((e as Error).message)
        }
      } finally {
        if (!ctrl.signal.aborted) {
          setLoading(false)
          if (!paused) timer = window.setTimeout(collect, interval * 1000)
        }
      }
    }
    void collect()
    return () => {
      ctrl.abort()
      window.clearTimeout(timer)
    }
  }, [id, manual, hidden, paused, interval, current])
  const points = data?.history.filter((p) => Date.parse(data.at) - Date.parse(p.at) <= minutes * 60000) ?? []
  const notice = error || data?.issues.connection || data?.issues.timeout || data?.issues.metrics
  const partial = notice || (data && Object.keys(data.issues).length > 0)
  const status = paused
    ? '已暂停'
    : hidden
      ? '后台暂停'
      : error || data?.issues.connection
        ? '连接异常'
        : partial
          ? '部分采集'
          : data
            ? '采集中'
            : '正在连接'
  return (
    <div className="page-inner">
      <div className="page-title">
        <div>
          <div className="live-line">
            <h1>实时监控</h1>
            {current && (
              <span className={'live-state ' + (paused || hidden ? 'paused' : partial ? 'alert' : '')}>
                <i />
                {status}
              </span>
            )}
          </div>
          <p>
            {kind === 'elasticsearch'
              ? '查看集群健康、节点、分片与容量指标，按需诊断集群状态。'
              : kind === 'kafka'
                ? '查看实时负载与历史趋势，按需诊断集群状态。'
                : kind === 'mongodb' || kind === 'rabbitmq' || kind === 'rocketmq'
                  ? '查看实时负载与历史趋势，按需诊断集群状态。'
                  : '查看实时负载、历史趋势和容量预测，按需诊断数据库性能。'}
          </p>
        </div>
        {current && (
          <button
            className="outline"
            onClick={() => data && download(data, kind)}
            disabled={!data}
            title="导出当前指标、趋势和脱敏明细，可能含表名"
          >
            <Download size={15} />
            导出快照
          </button>
        )}
        <button className="outline" onClick={connect}>
          <Plus size={16} />
          新建连接
        </button>
      </div>
      <div className="perf-tabs">
        {[
          ['live', '实时概览'],
          [
            'history',
            kind === 'kafka' || kind === 'rabbitmq' || kind === 'rocketmq' ? '历史趋势' : '历史与容量',
          ],
          ...(['postgres', 'mysql'].includes(kind) ? [['tx', '锁与事务']] : []),
          ...(fingerprints ? [['slow', '慢 SQL 分析']] : []),
          ...(supports(kind, 'diagnostics') ? [['engine', '引擎诊断']] : []),
          ...(supports(kind, 'plan') ? [['plan', '执行计划']] : []),
        ].map(([key, title]) => (
          <button key={key} aria-pressed={mode === key} onClick={() => choose(key)}>
            {title}
          </button>
        ))}
      </div>
      <div className={'live-controls ' + (current ? '' : 'perf-controls')}>
        <Picker title="监控连接" options={sources} value={id} change={change} disabled={false} />
        {current ? (
          <>
            <label className="sync-field">
              刷新间隔
              <select
                value={interval}
                aria-label="刷新间隔"
                onChange={(e) => setIntervalSec(+e.target.value)}
              >
                {[5, 10, 30, 60].map((sec) => (
                  <option key={sec} value={sec}>
                    {sec} 秒
                  </option>
                ))}
              </select>
            </label>
            <button className="outline" onClick={() => setPaused((v) => !v)}>
              {paused ? <Play size={15} /> : <Pause size={15} />}
              {paused ? '恢复刷新' : '暂停刷新'}
            </button>
            <button className="primary" disabled={loading} onClick={() => setManual((v) => v + 1)}>
              <RefreshCw className={loading ? 'spin' : ''} size={15} />
              立即刷新
            </button>
          </>
        ) : (
          <span>
            {mode === 'engine'
              ? '按需查询 · 手动刷新'
              : mode === 'plan'
                ? '只读计划 · 不保存输入'
                : '服务端独立采样 · 默认关闭'}
          </span>
        )}
      </div>
      {mode === 'engine' && (
        <Suspense fallback={<p role="status">正在加载引擎诊断…</p>}>
          <EnginePanel key={source.id} src={source} openCommand={openCommand} />
        </Suspense>
      )}
      {mode === 'history' && <PerformanceHistory src={source} />}
      {mode === 'slow' && (
        <Suspense fallback={<p role="status">正在加载慢 SQL 分析…</p>}>
          <SlowHistory source={source} configure={() => choose('history')} />
        </Suspense>
      )}
      {mode === 'plan' && (
        <div className="perf-block sync-card">
          <QueryPlan source={source} />
        </div>
      )}
      {current && (
        <>
          {notice && (
            <div className="live-message" role="status">
              <CircleAlert size={16} />
              {notice}
            </div>
          )}
          {!data && !error && (
            <div className="live-empty">
              {paused ? '已暂停，点击立即刷新可采样一次' : '正在采集监控数据…'}
            </div>
          )}
          {data && (
            <>
              {mode === 'tx' ? (
                <Transactions src={source} data={data} />
              ) : (
                <>
                  <Metrics data={data} kind={kind} />
                  <section className="sync-card live-charts">
                    <div className="live-chart-head">
                      <h2>
                        <Activity size={17} />
                        性能趋势
                      </h2>
                      <span>{points.length} 个采样点</span>
                      <span className="grow" />
                      <div className="live-period">
                        {[1, 5, 15].map((m) => (
                          <button key={m} aria-pressed={m === minutes} onClick={() => setMinutes(m)}>
                            {m} 分钟
                          </button>
                        ))}
                      </div>
                    </div>
                    {points.length > 0 && (
                      <div className="live-chart-grid">
                        <LiveTrend
                          side="左"
                          kind={kind}
                          points={points}
                          metric={left}
                          change={setLeft}
                          color={colors[0]}
                        />
                        <LiveTrend
                          side="右"
                          kind={kind}
                          points={points}
                          metric={right}
                          change={setRight}
                          color={colors[1]}
                        />
                      </div>
                    )}
                    <div className="live-note">
                      <Info size={14} />
                      {notes[kind]}
                    </div>
                  </section>
                </>
              )}
              {kind !== 'kafka' && kind !== 'elasticsearch' && kind !== 'rocketmq' && (
                <LiveDetails key={mode} data={data} kind={kind} locksFirst={mode === 'tx'} />
              )}
            </>
          )}
          <div className="live-note live-foot">
            <Clock3 size={14} />
            离开此页后停止实时刷新。实时趋势在内存中保留 15 分钟，历史采样在「
            {kind === 'kafka' || kind === 'rabbitmq' || kind === 'rocketmq' ? '历史趋势' : '历史与容量'}
            」独立控制。
            {kind === 'elasticsearch'
              ? '快照仅包含集群级指标与历史趋势，不读取文档内容。'
              : kind === 'mongodb'
                ? '快照可能包含集合名、字段名与操作摘要。'
                : kind === 'rabbitmq'
                  ? '快照可能包含队列、连接与节点名称。'
                  : kind === 'rocketmq'
                    ? '快照可能包含 Topic、消费组与 Broker 信息。'
                    : '快照可能包含表名和字段名。'}
          </div>
        </>
      )}
    </div>
  )
}
