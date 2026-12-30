import { useCallback, useEffect, useRef, useState } from 'react'
import {
  Activity,
  CalendarClock,
  ClipboardCheck,
  Clock3,
  Download,
  History,
  LoaderCircle,
  Pause,
  Play,
  Plus,
  RefreshCw,
  ShieldCheck,
} from 'lucide-react'
import { api, duration, engines, Source } from './model'
import { Picker } from './SyncForm'
import { formatTime } from './sync'
import './inspection.css'

const levels = {
  critical: ['异常', 'red'],
  warning: ['需关注', 'orange'],
  unavailable: ['未采集', 'gray'],
  ok: ['正常', 'green'],
  info: ['参考', 'blue'],
} as const
type Level = keyof typeof levels
type Item = { name: string; status: Level; value: string; note: string }
type Report = {
  kind: Source['kind']
  trigger: 'manual' | 'scheduled'
  started: string
  duration: number
  items: Item[]
  health: { score: number; critical: number; warning: number; missing: number }
  delivery?: string
}
interface HistoryState {
  notify: boolean
  configured: boolean
  code: string
  at: string
  enabled: boolean
  next?: string
  running: boolean
  warning?: string
  reports: Report[]
}

function reportName(r: Report) {
  return formatTime(r.started) + ' · ' + (r.trigger === 'scheduled' ? '每日' : '手动')
}

function exportReport(r: Report) {
  const lines = [
    'DataDeck · ' + engines[r.kind] + ' 巡检报告',
    '健康分 ' +
      r.health.score +
      '/100 · 异常 ' +
      r.health.critical +
      ' · 关注 ' +
      r.health.warning +
      ' · 未采集 ' +
      r.health.missing,
    reportName(r) + ' · 耗时 ' + duration(r.duration),
    '',
    ...r.items.map((i) =>
      ['【' + levels[i.status][0] + '】' + i.name + ' · ' + i.value, i.note, ''].join('\n'),
    ),
    '仅反映当前账号在采集时刻可见的指标。未采集的项目需另行核实。',
  ]
  const url = URL.createObjectURL(
    new Blob(['\uFEFF' + lines.join('\n')], { type: 'text/plain;charset=UTF-8' }),
  )
  const a = document.createElement('a')
  a.href = url
  a.download = 'DataDeck-' + r.kind + '-' + r.started.slice(0, 19).replaceAll(':', '-') + '.txt'
  a.click()
  setTimeout(() => URL.revokeObjectURL(url), 2000)
}

function Findings({ report: r, previous }: { report: Report; previous?: Report }) {
  const [filter, setFilter] = useState<Level | 'all'>('all')
  const delta = previous ? r.health.score - previous.health.score : undefined
  const items = r.items.filter((i) => filter === 'all' || i.status === filter)
  return (
    <>
      <div className="inspect-score">
        <div
          className={
            'inspect-grade ' +
            (r.health.critical ? 'bad' : r.health.warning || r.health.missing ? 'warn' : '')
          }
        >
          <strong>{r.health.score}</strong> / 100
        </div>
        <div>
          <b>健康评分</b>{' '}
          {delta !== undefined && (
            <span>
              较上次同类报告 {delta > 0 ? '+' : ''}
              {delta} 分
            </span>
          )}
          <p>
            连接失败为 0 分。每项异常扣 30 分，需关注扣 10 分，未采集扣 5 分。
            {r.delivery === 'sent'
              ? '钉钉日报已发送。'
              : r.delivery === 'failed'
                ? '钉钉日报发送失败，请检查机器人配置和限流。'
                : ''}
          </p>
        </div>
      </div>
      <div className="inspect-summary" role="group" aria-label="筛选巡检结果">
        {(['all', ...Object.keys(levels)] as (Level | 'all')[]).map((k) => {
          const n = k === 'all' ? r.items.length : r.items.filter((i) => i.status === k).length
          const name = k === 'all' ? '全部项目' : levels[k][0]
          return (
            <button
              key={k}
              type="button"
              aria-label={name}
              aria-pressed={filter === k}
              disabled={!n}
              onClick={() => setFilter(k)}
            >
              <span>{name}</span>
              <strong className={n ? 'inspect-' + k : ''}>{n}</strong>
            </button>
          )
        })}
      </div>
      <div className="inspection-grid">
        <div className="inspect-labels">
          <span>检查项</span>
          <span>结果</span>
          <span>观测值</span>
          <span>范围与建议</span>
        </div>
        {items.map((i) => (
          <div key={i.name}>
            <strong>{i.name}</strong>
            <span className={'status ' + levels[i.status][1]}>
              <i />
              {levels[i.status][0]}
            </span>
            <span>{i.value}</span>
            <span className="inspection-note">{i.note}</span>
          </div>
        ))}
      </div>
      <p className="inspect-footer">
        <ShieldCheck size={15} />
        报告仅反映当前账号采集时可见的指标。未采集项目不计为正常，导出始终包含全部检查项。
      </p>
    </>
  )
}

type Props = {
  initialSource?: string
  sources: Source[]
  connect: () => void
  toast: (message: string) => void
}
export function InspectionPage({ initialSource, sources, connect, toast }: Props) {
  const [selected, choose] = useState(initialSource || 'shop_demo')
  const src = sources.find((s) => s.id === selected)
  return (
    <main className="page sync-page inspection-page">
      <div className="page-inner">
        <div className="page-title">
          <div>
            <h1>DBA 巡检</h1>
            <p>只读检查实例状态，保存每日巡检报告。</p>
          </div>
          <button className="outline" onClick={connect}>
            <Plus size={16} />
            新建连接
          </button>
        </div>
        {src ? (
          <InspectConnection key={src.id} src={src} sources={sources} choose={choose} toast={toast} />
        ) : (
          <Picker
            title="巡检连接"
            options={sources}
            value=""
            change={choose}
            disabled={false}
            placeholder="连接已断开，请重新选择"
          />
        )}
      </div>
    </main>
  )
}

function InspectConnection({
  src,
  sources,
  choose,
  toast,
}: {
  src: Source
  sources: Source[]
  choose: (id: string) => void
  toast: Props['toast']
}) {
  const [history, setHistory] = useState<HistoryState>()
  const [notify, send] = useState(false)
  const [at, setAt] = useState('')
  const [selected, setSelected] = useState('')
  const [busy, setBusy] = useState<'run' | 'schedule'>()
  const [error, setError] = useState('')
  const seq = useRef(0)
  const path = 'inspection/' + src.id
  const refresh = useCallback(async () => {
    const n = ++seq.current
    try {
      const state = await api<HistoryState>(path)
      if (seq.current === n) {
        setHistory(state)
        setError('')
      }
    } catch (e) {
      if (seq.current === n) setError((e as Error).message)
    }
  }, [path])
  useEffect(() => {
    void refresh()
    return () => {
      seq.current++
    }
  }, [refresh])
  useEffect(() => {
    if (busy || !history) return
    const timer = setInterval(refresh, history.running ? 1500 : 10000)
    return () => clearInterval(timer)
  }, [refresh, busy, history])
  const report = history?.reports.find((r) => r.started === selected) || history?.reports[0]
  const running = busy === 'run' || history?.running
  const enabled = !!history?.enabled
  const time = enabled ? history.at : at || history?.at || '08:00'
  async function submit(action: 'run' | 'schedule') {
    if (busy) return
    const n = ++seq.current
    setBusy(action)
    setError('')
    try {
      if (action === 'run') {
        await api<Report>(path + '/run', {})
        if (n !== seq.current) return
        setSelected('')
        await refresh()
      } else {
        const next = await api<HistoryState>(path + '/schedule', {
          enabled: !enabled,
          at: time,
          notify: !enabled && notify,
        })
        if (n !== seq.current) return
        setHistory(next)
        setAt('')
        toast(enabled ? '每日巡检已暂停' : '每日巡检已启用')
      }
    } catch (e) {
      if (n === seq.current) setError((e as Error).message)
    } finally {
      setBusy(undefined)
    }
  }
  return (
    <>
      <div className="sync-card inspect-config">
        <div className="inspect-form">
          <Picker title="巡检连接" options={sources} value={src.id} change={choose} disabled={!!busy} />
          <button
            className="primary"
            disabled={!history || !!running || !!busy}
            onClick={() => submit('run')}
          >
            {running ? <LoaderCircle className="spin" size={15} /> : <Activity size={16} />}
            {running ? '巡检中…' : '立即巡检'}
          </button>
          <span className="inspect-separator" />
          <label className="sync-field">
            每日巡检时间
            <input
              type="time"
              aria-label="每日巡检时间"
              value={time}
              disabled={enabled || !!busy}
              onChange={(e) => setAt(e.target.value)}
            />
          </label>
          <button
            className="outline"
            disabled={!history || !!busy || !time}
            onClick={() => submit('schedule')}
          >
            {enabled ? <Pause size={15} /> : <Play size={15} />}
            {enabled ? '暂停每日巡检' : '启用每日巡检'}
          </button>
        </div>
        <div className="inspect-delivery">
          <label>
            <input
              type="checkbox"
              checked={enabled ? history.notify : notify}
              disabled={enabled || !!busy || !history?.configured}
              onChange={(e) => send(e.target.checked)}
            />
            钉钉巡检日报
          </label>
          <span>
            {history?.configured ? '仅定时巡检发送评分与计数。' : '未配置钉钉机器人。'}连接编号{' '}
            {history?.code}
          </span>
        </div>
        <div className="db-note">
          <CalendarClock size={15} />
          {enabled && history.next ? '下次巡检 ' + formatTime(history.next) + ' · ' : ''}
          按服务端本地时间执行，断开连接或重启服务后需重新启用。
        </div>
      </div>
      {error && (
        <div className="query-error" role="alert">
          {error}
          <button className="plain" onClick={refresh}>
            重新加载
          </button>
        </div>
      )}
      {history?.warning && <div className="warning">{history.warning}</div>}
      <section className="sync-card inspection-report">
        <div className="inspect-header">
          <ClipboardCheck size={18} />
          <h2>巡检报告</h2>
          {report && (
            <span className="inspect-time">
              <Clock3 size={14} />
              {duration(report.duration)}
            </span>
          )}
          <div className="grow" />
          {report && history && (
            <>
              <label className="inspect-history">
                <History size={15} />
                <select
                  aria-label="历史巡检报告"
                  value={report.started}
                  onChange={(e) => setSelected(e.target.value)}
                >
                  {history.reports.map((r) => (
                    <option key={r.started} value={r.started}>
                      {reportName(r)}
                    </option>
                  ))}
                </select>
              </label>
              <button className="outline" onClick={() => exportReport(report)}>
                <Download size={15} />
                导出报告
              </button>
            </>
          )}
          <button className="icon" title="刷新巡检报告" disabled={!!busy} onClick={refresh}>
            <RefreshCw size={16} />
          </button>
        </div>
        {report ? (
          <Findings
            key={report.started}
            report={report}
            previous={history?.reports.find(
              (r) => r.trigger === report.trigger && Date.parse(r.started) < Date.parse(report.started),
            )}
          />
        ) : (
          <div className="inspection-empty">
            <div>{running ? <LoaderCircle className="spin" size={28} /> : <ClipboardCheck size={28} />}</div>
            <h2>{running ? '正在采集只读指标…' : !history ? '正在加载报告…' : '尚无巡检报告'}</h2>
            <p>
              {src.kind === 'sqlite'
                ? '示例库检查存储完整性、外键、主键、索引和数据库大小。'
                : src.kind === 'redis'
                  ? '检查连接与内存占用、阻塞客户端、复制链路和慢日志条数。'
                  : src.kind === 'clickhouse'
                    ? '检查连接、运行中查询、慢查询、内存和 MergeTree 活跃 Parts。'
                    : src.kind === 'doris'
                      ? '检查连接、会话、慢查询和集群 FE 节点健康状态。'
                      : src.kind === 'kafka'
                        ? '检查连接、Broker、主题、分区、副本状态与消息写入速率。'
                        : src.kind === 'elasticsearch'
                          ? '检查集群健康、节点、分片、JVM 堆与磁盘占用；不读取文档内容。'
                          : src.kind === 'mongodb'
                            ? '检查连接、副本集与节点状态、慢操作（≥5s）、连接使用率与数据占用；不读取文档内容。'
                            : src.kind === 'rabbitmq'
                              ? '检查节点健康、资源告警、队列积压、连接与通道使用情况；不读取消息内容。'
                              : src.kind === 'rocketmq'
                                ? '检查 Broker、Topic、消费组、消息积压与写入速率；不读取消息内容。'
                                : '检查连接、锁等待、长事务、慢 SQL、大表、索引和复制状态。'}
            </p>
          </div>
        )}
      </section>
      <p className="sync-footnote">
        每个连接保留最近 30 个巡检日期，每天分别保存最新一份手动报告和定时报告。
        {src.kind === 'elasticsearch' ||
        src.kind === 'mongodb' ||
        src.kind === 'rabbitmq' ||
        src.kind === 'rocketmq'
          ? '报告仅包含集群级指标，不读取文档内容。'
          : '报告可能包含表名，导出后请妥善保存。'}
      </p>
    </>
  )
}
