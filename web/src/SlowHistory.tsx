import { useEffect, useState } from 'react'
import { ChartNoAxesColumn, RefreshCw } from 'lucide-react'
import { api, Source } from './model'
import { number } from './live'
import { Modal, SearchBox } from './ui'
import { QueryPlan } from './QueryPlan'

type Row = {
  fingerprint: string
  shape: string
  calls: number
  ms: number
  peakMs: number
  intervals: number
  last: string
}

type Report = {
  enabled: boolean
  samples: number
  intervals: number
  unkeyed: number
  latest?: string
  warning?: string
  matched: number
  rows: Row[]
}

const when = (at: string) => new Date(at).toLocaleString('zh-CN', { hour12: false })

export default function SlowHistory({ source, configure }: { source: Source; configure: () => void }) {
  const [range, period] = useState('24h')
  const [sort, order] = useState('total')
  const [minMs, threshold] = useState('1000')
  const [query, search] = useState('')
  const [report, setReport] = useState<Report>()
  const [error, fail] = useState('')
  const [retry, refresh] = useState(0)
  const [selected, inspect] = useState<Row>()
  useEffect(() => {
    const ctrl = new AbortController()
    const params = new URLSearchParams({ range, sort, minMs })
    setReport(undefined)
    fail('')
    api<Report>('performance/' + encodeURIComponent(source.id) + '/slow?' + params, undefined, ctrl.signal)
      .then((data) => {
        if (!ctrl.signal.aborted) setReport(data)
      })
      .catch((e) => {
        if (!ctrl.signal.aborted) fail((e as Error).message)
      })
    return () => ctrl.abort()
  }, [source.id, range, sort, minMs, retry])
  const filter = query.trim().toLowerCase()
  const rows = report?.rows.filter(
    (row) => row.fingerprint.includes(filter) || row.shape.toLowerCase().includes(filter),
  )
  return (
    <section className="sync-card perf-block">
      <div className="perf-line">
        <h2>
          <ChartNoAxesColumn size={17} />慢 SQL 指纹排行
        </h2>
        {report && (
          <span className={'live-state ' + (report.enabled ? '' : 'paused')}>
            <i />
            {report.enabled ? '每 5 分钟' : '已停用'}
          </span>
        )}
        <span className="grow" />
        <button className="outline" onClick={configure}>
          采样设置
        </button>
        <button
          className="icon"
          title="刷新指纹排行"
          disabled={!report && !error}
          onClick={() => refresh((n) => n + 1)}
        >
          <RefreshCw size={16} />
        </button>
      </div>
      <p>
        复用{source.kind === 'mysql' ? ' Performance Schema' : ' pg_stat_statements'} 的前 20
        条摘要。仅「开启记录」后相邻两次均上榜、计数连续且有新增调用的指纹参与排行。首次出现、掉榜和重置会漏计。脱敏摘要可能含表名和列名。
      </p>
      <div className="perf-line">
        <label>
          时间范围
          <select aria-label="指纹时间范围" value={range} onChange={(e) => period(e.target.value)}>
            <option value="24h">24 小时</option>
            <option value="7d">7 天</option>
            <option value="30d">30 天</option>
          </select>
        </label>
        <label>
          平均耗时
          <select aria-label="指纹平均耗时" value={minMs} onChange={(e) => threshold(e.target.value)}>
            <option value="0">不限</option>
            {[100, 500, 1000, 5000].map((t) => (
              <option key={t} value={t}>
                ≥ {t} ms
              </option>
            ))}
          </select>
        </label>
        <select aria-label="指纹排序" value={sort} onChange={(e) => order(e.target.value)}>
          <option value="total">总耗时优先</option>
          <option value="avg">平均耗时优先</option>
          <option value="peak">区间峰值优先</option>
          <option value="calls">调用次数优先</option>
        </select>
        <span className="grow" />
        <SearchBox label="在本页搜指纹或摘要" value={query} change={search} />
      </div>
      {error && (
        <div className="live-message" role="alert">
          {error}
        </div>
      )}
      {!report && !error && (
        <div className="perf-empty" role="status">
          正在汇总历史采样…
        </div>
      )}
      {report && (
        <>
          <div className="perf-line perf-summary">
            <strong>匹配 {report.matched} 个指纹</strong>
            <span>
              {report.samples} 个样本 · {report.intervals} 个区间有增量
            </span>
            {report.latest && <small>最近采样 {when(report.latest)}</small>}
          </div>
          {report.warning && (
            <div role="status" className="live-message">
              {report.warning}
            </div>
          )}
          {!!report.unkeyed && (
            <p>
              已跳过 {report.unkeyed} 条无指纹增量。旧版本记录和停用期间的手动采样仍可在「历史与容量」查看。
            </p>
          )}
          {rows?.length ? (
            <>
              <div className="perf-scroll">
                <table>
                  <thead>
                    <tr>
                      <th>指纹 / 脱敏摘要</th>
                      <th>调用次数</th>
                      <th>平均耗时</th>
                      <th>总耗时</th>
                      <th>区间峰值</th>
                      <th>有增量的区间</th>
                      <th>最近增量</th>
                      <th>诊断</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rows.map((row) => (
                      <tr key={row.fingerprint}>
                        <td>
                          <small>{row.fingerprint}</small>
                          <code>{row.shape}</code>
                        </td>
                        <td>{number(row.calls)}</td>
                        <td>{number(row.ms / row.calls)} ms</td>
                        <td>{number(row.ms)} ms</td>
                        <td>{number(row.peakMs)} ms</td>
                        <td>{row.intervals}</td>
                        <td>{when(row.last)}</td>
                        <td>
                          <button className="outline" onClick={() => inspect(row)}>
                            对比计划
                          </button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <p>
                按所选条件返回前 100
                项。平均耗时按调用次数加权，区间峰值为各采样区间平均耗时的最大值，无法反映最慢单次调用。
              </p>
            </>
          ) : (
            <div className="perf-empty">
              {report.rows.length
                ? '本页没有匹配的指纹或摘要'
                : !report.samples
                  ? '此时段暂无采样，请先检查采样设置。'
                  : !report.intervals
                    ? '此时段暂无连续指纹增量，请检查采样开关、统计权限和榜单变化。'
                    : '没有达到平均耗时下限的指纹，可调低阈值。'}
            </div>
          )}
        </>
      )}
      {selected && (
        <Modal title="执行计划对比" close={() => inspect(undefined)} wide>
          <div className="perf-line">
            <small>
              参考指纹 {selected.fingerprint} · {selected.shape}
            </small>
          </div>
          <p>请手动输入同一业务查询的两个版本。指纹无法还原 SQL，平台不会自动执行摘要或校验指纹是否匹配。</p>
          <QueryPlan source={source} />
        </Modal>
      )}
    </section>
  )
}
