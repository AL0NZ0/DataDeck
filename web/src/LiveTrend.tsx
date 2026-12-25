import { useId, useState } from 'react'
import { Kind } from './model'
import { clock, metrics, metricUnit, nameFor, Point, valueFor } from './live'

interface Props {
  side: '左' | '右'
  kind: Kind
  metric: string
  change: (key: string) => void
  points: Point[]
  step?: number
  color: string
}
export function LiveTrend({ side, kind, metric, change, points, color, step }: Props) {
  const [hover, setHover] = useState<number>()
  const gradient = useId().replaceAll(':', '')
  const labelTime = (value: string) =>
    step
      ? new Date(value).toLocaleString('zh-CN', {
          month: '2-digit',
          day: '2-digit',
          hour: '2-digit',
          minute: '2-digit',
          hour12: false,
        })
      : clock(value)
  const hasCapacity = points.some((p) => p.values.capacity !== undefined)
  const showCapacity =
    kind !== 'redis' &&
    kind !== 'kafka' &&
    kind !== 'rabbitmq' &&
    kind !== 'rocketmq' &&
    ((kind !== 'doris' && kind !== 'elasticsearch' && kind !== 'mongodb') || hasCapacity)
  const extras: string[] = []
  if (!step && kind === 'mongodb' && points.some((p) => p.values.dataBytes !== undefined))
    extras.push('dataBytes')
  const options = step
    ? [
        ...metrics[kind],
        ...(showCapacity ? ['capacity'] : []),
        ...(['mysql', 'postgres'].includes(kind) ? ['deadlockDelta', 'longTx', 'oldestTx'] : []),
      ]
    : [...metrics[kind], ...extras]
  const times = points.map((p) => Date.parse(p.at))
  const first = times[0]
  const last = times[times.length - 1]
  const data = points.map((p) => p.values[metric])
  const values = data.filter((v): v is number => v != null)
  const peak = Math.max(0, ...values)
  const top = metricUnit(metric, kind) === '%' ? 100 : peak === 0 ? 1 : peak
  const x = (index: number) => (last > first ? (100 * (times[index] - first)) / (last - first) : 100)
  const y = (index: number) => 98 - (96 * (data[index] ?? 0)) / top
  const groups: number[][] = []
  data.forEach((value, i) => {
    if (value == null) return
    if (!i || data[i - 1] == null || times[i] - times[i - 1] > (step ? step * 1500 : 75000)) groups.push([])
    groups[groups.length - 1].push(i)
  })
  const current = hover === undefined ? points.length - 1 : Math.min(hover, points.length - 1)
  const rate = metric === 'qps' || metric === 'tps' || (metric === 'messages' && kind === 'kafka')
  const unit = metricUnit(metric, kind)
  const label = nameFor(metric, kind)
  return (
    <article className="live-trend">
      <div className="live-line">
        <span className="live-dot" style={{ background: color }} />
        <select
          aria-label={side + '侧趋势指标'}
          value={metric}
          onChange={(e) => {
            change(e.target.value)
            setHover(undefined)
          }}
        >
          {options.map((key) => (
            <option key={key} value={key}>
              {nameFor(key, kind)}
            </option>
          ))}
        </select>
        <span className="grow" />
        <span className="live-peak">
          峰值 {valueFor(metric, values.length ? peak : undefined)} {unit}
        </span>
      </div>
      <div
        className="live-plot"
        aria-label={label + '趋势，' + values.length + ' 个有效采样点'}
        role="img"
        onPointerLeave={() => setHover(undefined)}
        onPointerMove={(e) => {
          const rect = e.currentTarget.getBoundingClientRect()
          const at = first + ((last - first) * (e.clientX - rect.left)) / rect.width
          setHover(
            times.reduce((best, v, i) => (Math.abs(v - at) < Math.abs(times[best] - at) ? i : best), 0),
          )
        }}
      >
        {[0, 0.5, 1].map((p) => (
          <span key={p} className="live-guide" style={{ top: p * 100 + '%' }}>
            <span>{valueFor(metric, top * (1 - p))}</span>
          </span>
        ))}
        {groups.length > 0 && (
          <svg aria-hidden viewBox="0 0 100 100" preserveAspectRatio="none">
            <defs>
              <linearGradient id={gradient} x1="0" x2="0" y1="0" y2="1">
                <stop offset="0%" stopColor={color} stopOpacity=".16" />
                <stop offset="100%" stopColor={color} stopOpacity=".01" />
              </linearGradient>
            </defs>
            {groups.map((indices) => {
              const d = indices.map((i, j) => (j === 0 ? 'M' : 'L') + x(i) + ',' + y(i)).join(' ')
              const end = indices[indices.length - 1]
              return (
                <g key={indices[0]}>
                  <path
                    d={d + 'L' + x(end) + ',100 L' + x(indices[0]) + ',100Z'}
                    fill={'url(#' + gradient + ')'}
                  />
                  <path
                    d={d}
                    fill="none"
                    stroke={color}
                    strokeWidth={2}
                    vectorEffect="non-scaling-stroke"
                    strokeLinejoin="round"
                  />
                </g>
              )
            })}
          </svg>
        )}
        {groups.map((g) =>
          g.length === 1 && g[0] !== current ? (
            <i
              key={g[0]}
              className="live-marker"
              style={{ left: x(g[0]) + '%', top: y(g[0]) + '%', background: color }}
            />
          ) : null,
        )}
        {data[current] != null && (
          <i
            className="live-marker"
            style={{ left: x(current) + '%', top: y(current) + '%', background: color }}
          />
        )}
        {hover !== undefined ? (
          <div className="live-pointer" style={{ left: x(current) + '%' }}>
            <span className={x(current) > 55 ? 'left' : ''}>
              {labelTime(points[current].at)}
              <strong>
                {valueFor(metric, data[current])} {unit}
              </strong>
            </span>
          </div>
        ) : (
          values.length < 2 && (
            <span className="live-wait">
              {values.length === 0 ? (rate ? '速率需要连续两次采样' : '未采集到该指标') : '等待更多采样点'}
            </span>
          )
        )}
        <div className="live-times">
          <span>{first === last ? '' : labelTime(points[0].at)}</span>
          <span>{labelTime(points[points.length - 1].at)}</span>
        </div>
      </div>
    </article>
  )
}
