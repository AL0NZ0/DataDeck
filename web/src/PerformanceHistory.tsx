import { useCallback, useEffect, useRef, useState } from 'react'
import { Activity, ChartNoAxesColumn, Database, History, Pause, Play, RefreshCw } from 'lucide-react'
import { api, Kind, Source } from './model'
import { Point, number } from './live'
import { LiveTrend } from './LiveTrend'
import { Modal, SearchBox } from './ui'

type Cost = { shape: string; calls: number; ms: number }
type Change = { at: string; before: number; after: number }
type Forecast = {
  hours: number
  spanHours: number
  at: string
  latest: number
  daily?: number
  in30Days?: number
  limit?: number
  resize?: Change
  jump?: Change
}
type Report = {
  enabled: boolean
  busy: boolean
  warning?: string
  step: number
  samples: number
  valid: number
  points: (Point & { peaks: Point['values'] })[]
  top: Cost[]
  capacity?: Forecast
  last?: Point & { issues?: Record<string, string> }
  deadlocks?: number
  lastDeadlock?: string
}
const periods = [
  ['24h', '24 小时'],
  ['7d', '7 天'],
  ['30d', '30 天'],
]
const units: Record<Kind, string> = {
  mysql: '当前库可见基础表的数据与索引估算量',
  postgres: '当前数据库磁盘占用',
  redis: '实例 used_memory 内存用量',
  sqlite: '示例库已分配页大小',
  clickhouse: '数据分片占用（system.parts）',
  kafka: 'Kafka 不统计容量与空间增长',
  doris: '库表占用（information_schema）',
  elasticsearch: '集群存储占用（indices.store）',
  mongodb: '数据占用（dbStats）',
  rabbitmq: 'RabbitMQ 不统计容量与空间增长',
  rocketmq: 'RocketMQ 不统计容量与空间增长',
}
const formatTime = (value: string) => new Date(value).toLocaleString('zh-CN', { hour12: false })
function space(bytes?: number) {
  if (bytes == null || !Number.isFinite(bytes)) return '—'
  const size = Math.abs(bytes)
  const k = size >= 2 ** 40 ? 40 : size >= 2 ** 30 ? 30 : size >= 2 ** 20 ? 20 : size >= 1024 ? 10 : 0
  return (
    (bytes < 0 ? '−' : '') +
    number(size / 2 ** k) +
    ' ' +
    { 40: 'TiB', 30: 'GiB', 20: 'MiB', 10: 'KiB', 0: 'B' }[k]
  )
}
function reach(item: Forecast | undefined, limit: number) {
  if (!item || !(limit > 0) || !Number.isFinite(limit)) return '—'
  if (item.latest >= limit) return '已达到'
  if (item.daily == null) return '样本不足'
  if (item.daily <= 0) return '未见增长'
  const days = (limit - item.latest) / item.daily
  if (days > 365) return '超过 1 年'
  if (days < 1) return Math.ceil(days * 24) + ' 小时内'
  return Math.ceil(days) + ' 天后'
}
const describeLimit = (value: number) => (value === 0 ? '未设限' : space(value))
function Capacity({ kind, item }: { kind: Kind; item?: Forecast }) {
  const [input, change] = useState('')
  const budget = Number(input) * 2 ** 30
  const invalid = input !== '' && (!(budget > 0) || !Number.isFinite(budget))
  const limit = item?.limit
  const resize = item?.resize
  const jump = item?.jump
  return (
    <section className="sync-card perf-block">
      <div className="perf-line">
        <h2>
          <Database size={16} />
          容量增长预测
        </h2>
        <small>{units[kind]}</small>
        <span className="grow" />
        <label>
          容量预算（GiB）{' '}
          <input
            type="number"
            aria-label="容量预算（GiB）"
            value={input}
            aria-invalid={invalid}
            min={0}
            step="any"
            placeholder="可选"
            onChange={(e) => change(e.target.value)}
          />
        </label>
      </div>
      {invalid && <p className="perf-warning">预算需要填写大于零的数值。</p>}
      <div className="perf-metrics">
        <span>
          最近用量<b>{space(item?.latest)}</b>
        </span>
        <span>
          日均变化
          <b>
            {item?.daily && item.daily > 0 ? '+' : ''}
            {space(item?.daily)}
          </b>
        </span>
        <span>
          30 天后预计用量<b>{space(item?.in30Days)}</b>
        </span>
        <span>
          预计达到人工预算
          <b className={item && budget > 0 && item.latest >= budget ? 'perf-warning' : ''}>
            {reach(item, budget)}
          </b>
        </span>
      </div>
      {item && limit != null && limit > 0 && (
        <div className="perf-metrics">
          <span>
            实测上限（maxmemory）<b>{space(limit)}</b>
          </span>
          <span>
            用量占上限<b>{number((100 * item.latest) / limit)}%</b>
          </span>
          <span>
            距上限余量<b>{space(Math.max(0, limit - item.latest))}</b>
          </span>
          <span>
            预计达到实测上限<b className={item.latest >= limit ? 'perf-warning' : ''}>{reach(item, limit)}</b>
          </span>
        </div>
      )}
      <p>
        {kind !== 'redis'
          ? '当前未采集与用量同口径的容量上限，无法推算磁盘耗尽时间。'
          : limit == null
            ? '未读到 Redis maxmemory，无法推算达到上限的时间。'
            : limit === 0
              ? 'Redis maxmemory 为 0，实例未设置内存上限。'
              : '上限来自 Redis INFO 的 maxmemory。used_memory 与实际淘汰计量可能有差异。'}
        人工预算仅在本页测算。
      </p>
      {resize && (
        <p className="perf-warning">
          {formatTime(resize.at)} 上限由 {describeLimit(resize.before)} 调整为 {describeLimit(resize.after)}
          ，已排除调整前的读数。
        </p>
      )}
      {jump && (
        <p className="perf-warning">
          {formatTime(jump.at)} 用量{jump.after > jump.before ? '突增' : '突降'}，从 {space(jump.before)} 变为{' '}
          {space(jump.after)}。仅使用变化后的读数。
        </p>
      )}
      <p>
        {item
          ? '截至 ' +
            formatTime(item.at) +
            '，可用读数覆盖 ' +
            item.hours +
            ' 个小时，跨度 ' +
            number(item.spanHours) +
            ' 小时。'
          : ''}
        {item?.daily == null
          ? '至少需要 3 个有数据的小时，且跨度达到 24 小时。建议选择 7 天或 30 天。'
          : '每小时取最后一次读数做线性回归，按最近用量和日均变化推算，从最近采样时刻起算。'}
      </p>
      {jump && (
        <p>
          当单次用量变化达到前后较大值的 5%，且变化速率超过区间小时变化速率绝对值中位数的 6 倍，视为突变。
        </p>
      )}
    </section>
  )
}
function Workload({ kind, items }: { kind: Kind; items: Cost[] }) {
  const [sort, order] = useState('total')
  const [query, search] = useState('')
  const [threshold, change] = useState('')
  const avg = (v: Cost) => v.ms / v.calls
  const measure = (v: Cost) => (sort === 'total' ? v.ms : sort === 'avg' ? avg(v) : v.calls)
  const shown = items
    .filter((v) => v.shape.toLowerCase().includes(query.trim().toLowerCase()) && avg(v) >= Number(threshold))
    .sort((a, b) => measure(b) - measure(a))
  const total = items.reduce((sum, v) => sum + v.ms, 0)
  return (
    <section className="sync-card perf-block">
      <div className="perf-line">
        <h2>
          <ChartNoAxesColumn size={17} />
          {kind === 'redis'
            ? '命令 CPU 耗时'
            : kind === 'sqlite'
              ? '工作台请求耗时'
              : kind === 'clickhouse' || kind === 'doris'
                ? '查询耗时聚合'
                : kind === 'mongodb'
                  ? '操作耗时聚合'
                  : '慢 SQL 聚合'}
        </h2>
        <span className="grow" />
        <SearchBox label="筛选摘要" value={query} change={search} />
        <input
          type="number"
          aria-label="平均耗时下限（毫秒）"
          min={0}
          step="any"
          placeholder="均值 ≥ ms"
          value={threshold}
          onChange={(e) => change(e.target.value)}
        />
        <select aria-label="区间耗时排序" value={sort} onChange={(e) => order(e.target.value)}>
          <option value="total">总耗时优先</option>
          <option value="avg">平均耗时优先</option>
          <option value="calls">调用次数优先</option>
        </select>
      </div>
      <p>
        {kind === 'mongodb'
          ? '基于实时监控的慢操作（≥5s）采样聚合，按操作摘要汇总耗时，展示前 100 项。占比以这批记录为基数。'
          : '仅统计相邻两次均在采样榜单内且计数连续的增量。按' +
            (kind === 'redis' ? '命令名' : kind === 'sqlite' ? '请求类型' : '脱敏摘要') +
            '合并，展示区间总耗时前 100 项。占比以这批记录为基数。'}
      </p>
      {shown.length ? (
        <div className="perf-scroll">
          <table>
            <thead>
              <tr>
                <th>摘要</th>
                <th>调用次数</th>
                <th>平均耗时</th>
                <th>总耗时</th>
                <th>耗时占比</th>
              </tr>
            </thead>
            <tbody>
              {shown.map((v) => (
                <tr key={v.shape}>
                  <td>
                    <code>{v.shape}</code>
                  </td>
                  <td>{number(v.calls)}</td>
                  <td>{number(avg(v))} ms</td>
                  <td>{number(v.ms)} ms</td>
                  <td>
                    <progress value={v.ms} max={total || 1} /> {number(total ? (v.ms * 100) / total : 0)}%
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="perf-empty">
          {items.length
            ? '没有匹配的摘要'
            : kind === 'clickhouse' || kind === 'doris'
              ? '暂无查询耗时聚合数据。'
              : kind === 'mongodb'
                ? '暂无操作耗时聚合数据。'
                : kind === 'rabbitmq'
                  ? 'RabbitMQ 管理接口不提供语句级慢查询与耗时聚合数据。'
                  : kind === 'rocketmq'
                    ? 'RocketMQ 不提供耗时聚合数据。'
                    : '暂无区间增量，需连续两次采样且期间有相同摘要的新增请求。'}
        </div>
      )}
    </section>
  )
}

export function PerformanceHistory({ src }: { src: Source }) {
  const [period, select] = useState('24h')
  const [data, set] = useState<Report>()
  const [busy, block] = useState(false)
  const [error, fail] = useState('')
  const [actionError, denied] = useState('')
  const [confirm, ask] = useState(false)
  const [peak, toggle] = useState(false)
  const [left, a] = useState('latency')
  const [right, b] = useState(
    src.kind === 'redis'
      ? 'memory'
      : src.kind === 'kafka'
        ? 'messages'
        : src.kind === 'doris'
          ? 'connections'
          : src.kind === 'rabbitmq'
            ? 'messages'
            : src.kind === 'rocketmq'
              ? 'brokers'
              : src.kind === 'mongodb'
                ? 'qps'
                : 'capacity',
  )
  const read = useRef<AbortController>()
  const path = 'performance/' + src.id
  const get = useCallback(async () => {
    read.current?.abort()
    const ctrl = (read.current = new AbortController())
    try {
      const report = await api<Report>(path + '?range=' + period, undefined, ctrl.signal)
      if (!ctrl.signal.aborted) {
        set(report)
        fail('')
      }
    } catch (e) {
      if (!ctrl.signal.aborted) fail((e as Error).message)
    }
  }, [path, period])
  useEffect(() => {
    set(undefined)
    get()
    return () => read.current?.abort()
  }, [get])
  useEffect(() => {
    if (!data?.enabled && !data?.busy) return
    const timer = setInterval(
      () => {
        if (!document.hidden) get()
      },
      data.busy || !data.last ? 2000 : 30000,
    )
    return () => clearInterval(timer)
  }, [get, data?.enabled, data?.busy, !!data?.last])
  async function request(action: string) {
    block(true)
    denied('')
    ask(false)
    try {
      await api(path, { action })
      await get()
    } catch (e) {
      denied((e as Error).message)
    } finally {
      block(false)
    }
  }
  const points = data?.points.map((p) => ({ at: p.at, values: peak ? p.peaks : p.values })) ?? []
  const relational = src.kind === 'postgres' || src.kind === 'mysql'
  return (
    <>
      <section className="sync-card perf-block">
        <div className="perf-line">
          <h2>
            <History size={17} />
            历史采样
          </h2>
          {data && (
            <span className={'live-state ' + (data.enabled ? '' : 'paused')}>
              <i />
              {data.busy ? '采样中' : data.enabled ? '每 5 分钟' : '已停用'}
            </span>
          )}
          <span className="grow" />
          <button className="icon" title="刷新历史" onClick={get}>
            <RefreshCw size={16} />
          </button>
          <button className="outline" disabled={!data || data.busy || busy} onClick={() => request('sample')}>
            采样一次
          </button>
          <button
            className={data?.enabled ? 'outline' : 'primary'}
            disabled={!data || busy}
            onClick={() => (data?.enabled ? request('stop') : ask(true))}
          >
            {data?.enabled ? <Pause size={14} /> : <Play size={14} />}
            {data?.enabled ? '停止记录' : '开启记录'}
          </button>
        </div>
        <p>
          {src.kind === 'kafka'
            ? '保留最近 30 天的 Kafka 指标汇总。开启后关闭页面仍会采样，断开期间不补采。手动采样也会写入历史。'
            : src.kind === 'elasticsearch'
              ? '保留最近 30 天的 Elasticsearch 集群指标与存储容量汇总，不读取文档内容。开启后关闭页面仍会采样，断开期间不补采。手动采样也会写入历史。'
              : src.kind === 'mongodb'
                ? '保留最近 30 天的 MongoDB 指标与数据占用（dbStats）汇总，不读取文档内容。开启后关闭页面仍会采样，断开期间不补采。手动采样也会写入历史。'
                : src.kind === 'rabbitmq'
                  ? '保留最近 30 天的 RabbitMQ 集群指标汇总，不提供容量数据。开启后关闭页面仍会采样，断开期间不补采。手动采样也会写入历史。'
                  : src.kind === 'rocketmq'
                    ? '保留最近 30 天的 RocketMQ 集群指标汇总，不提供容量数据。开启后关闭页面仍会采样，断开期间不补采。手动采样也会写入历史。'
                    : '保留最近 30 天的汇总指标和脱敏摘要。开启后关闭页面仍会采样，断开期间不补采。手动采样也会写入历史。'}
        </p>
        {[error, actionError, data?.warning, ...new Set(Object.values(data?.last?.issues ?? {}))].map(
          (v, i) =>
            v && (
              <div key={i} role="status" className="live-message">
                {v}
              </div>
            ),
        )}
      </section>
      <section className="sync-card live-charts">
        <div className="perf-line">
          <h2>
            <Activity size={17} />
            历史趋势
          </h2>
          <div className="live-period">
            {periods.map(([key, label]) => (
              <button key={key} disabled={busy} aria-pressed={period === key} onClick={() => select(key)}>
                {label}
              </button>
            ))}
          </div>
          <span className="grow" />
          <div className="live-period">
            <button aria-pressed={!peak} onClick={() => toggle(false)}>
              均值
            </button>
            <button aria-pressed={peak} onClick={() => toggle(true)}>
              峰值
            </button>
          </div>
        </div>
        {data && (
          <p>
            每 {data.step / 60} 分钟一组 · 探测成功 {data.valid} / {data.samples} 次
            {data.last && ' · 最近采样 ' + formatTime(data.last.at)}
          </p>
        )}
        {points.length ? (
          <div className="live-chart-grid">
            <LiveTrend
              side="左"
              kind={src.kind}
              points={points}
              metric={left}
              change={a}
              color="#296bf2"
              step={data?.step}
            />
            <LiveTrend
              side="右"
              kind={src.kind}
              points={points}
              metric={right}
              change={b}
              color="#0f9884"
              step={data?.step}
            />
          </div>
        ) : (
          <div className="perf-empty">
            {data ? '此时段暂无记录，可先采样一次或开启后台记录。' : error ? '读取历史失败' : '读取中…'}
          </div>
        )}
        {relational && (
          <p>
            观测到的新增死锁 {number(data?.deadlocks)} 次
            {data?.lastDeadlock && ' · 最近发现 ' + formatTime(data.lastDeadlock)}
            。死锁增量按组求和，峰值仅取最大单次增量。缺失和重置期间不计入。
          </p>
        )}
      </section>
      {src.kind !== 'kafka' && src.kind !== 'rabbitmq' && src.kind !== 'rocketmq' && (
        <>
          {(src.kind !== 'doris' || data?.capacity) && <Capacity kind={src.kind} item={data?.capacity} />}
          {src.kind === 'elasticsearch' ? (
            <section className="sync-card perf-block">
              <div className="perf-line">
                <h2>
                  <ChartNoAxesColumn size={17} />
                  工作负载聚合
                </h2>
              </div>
              <div className="perf-empty">Elasticsearch 不统计语句或命令耗时，无工作负载耗时聚合数据。</div>
            </section>
          ) : (
            <Workload kind={src.kind} items={data?.top ?? []} />
          )}
        </>
      )}
      {src.kind === 'rabbitmq' && (
        <section className="sync-card perf-block">
          <div className="perf-line">
            <h2>
              <ChartNoAxesColumn size={17} />
              工作负载聚合
            </h2>
          </div>
          <div className="perf-empty">RabbitMQ 管理接口不提供语句级慢查询，无工作负载耗时聚合数据。</div>
        </section>
      )}
      {src.kind === 'rocketmq' && (
        <section className="sync-card perf-block">
          <div className="perf-line">
            <h2>
              <ChartNoAxesColumn size={17} />
              工作负载聚合
            </h2>
          </div>
          <div className="perf-empty">RocketMQ 不统计消息处理耗时，无工作负载耗时聚合数据。</div>
        </section>
      )}
      {confirm && (
        <Modal title="开启历史采样" close={() => ask(false)}>
          <div className="modal-body">
            每 5 分钟只读采集「{src.name}」
            {src.kind === 'kafka'
              ? ' 的集群性能指标。匹配的连接重建后继续采集，随时可停止。'
              : src.kind === 'elasticsearch'
                ? ' 的集群指标与存储容量，不读取文档内容。匹配的连接重建后继续采集，随时可停止。'
                : src.kind === 'mongodb'
                  ? ' 的指标与数据占用（dbStats），不读取文档内容。匹配的连接重建后继续采集，随时可停止。'
                  : src.kind === 'rabbitmq' || src.kind === 'rocketmq'
                    ? ' 的集群指标（不采集容量）。匹配的连接重建后继续采集，随时可停止。'
                    : ' 的性能、空间和语句统计。脱敏摘要仍可能包含表名、列名。匹配的连接重建后继续采集，随时可停止。'}
          </div>
          <div className="modal-footer">
            <button className="outline" onClick={() => ask(false)}>
              取消
            </button>
            <button className="primary" onClick={() => request('start')}>
              确认开启
            </button>
          </div>
        </Modal>
      )}
    </>
  )
}
