import { useState } from 'react'

export type Scope = {
  group?: string
  topic?: string
  vhost?: string
  queue?: string
  node?: string
  deadLetters?: boolean
}
export type Trend = { at: string; value: number | null }[]
const groupKeys = ['groupLag', 'groupStalled', 'deadLetters']
const queueKeys = ['queueReady', 'queueUnacked', 'queueConsumers', 'queueDeadLetters']
const nodeKeys = ['nodeDiskUsedPercent', 'nodeJvmHeapUsedPercent']
export function readScope(metric: string, f: FormData): Scope | undefined {
  const value = (key: string) => String(f.get(key) ?? '')
  if (groupKeys.includes(metric))
    return {
      group: value('group'),
      ...(metric === 'deadLetters' ? { deadLetters: true } : { topic: value('topic') }),
    }
  if (queueKeys.includes(metric)) return { vhost: value('vhost'), queue: value('queue') }
  if (nodeKeys.includes(metric)) return { node: value('node') }
}
export function scopeLabel(s?: Scope) {
  if (s?.group)
    return s.deadLetters
      ? '死信队列 %DLQ%' + s.group
      : '消费组 ' + s.group + ' · ' + (s.topic || '全部已提交 Topic')
  if (s?.queue) return 'vhost ' + s.vhost + ' · 队列 ' + s.queue
  if (s?.node) return '节点 ' + s.node
  return ''
}
export function ScopeFields({ metric, scope }: { metric: string; scope?: Scope }) {
  if (groupKeys.includes(metric))
    return (
      <>
        <div className="alert-pair">
          <label className="sync-field">
            消费组
            <input name="group" required maxLength={249} defaultValue={scope?.group} placeholder="精确组名" />
          </label>
          {metric !== 'deadLetters' && (
            <label className="sync-field">
              Topic（可选）
              <input
                name="topic"
                maxLength={249}
                defaultValue={scope?.topic}
                placeholder="全部已提交 Topic"
              />
            </label>
          )}
        </div>
        {metric === 'groupStalled' && (
          <p>存在积压且连续两次采样的分区和提交位点均未变化时命中。首轮只记录基线。</p>
        )}
        {metric === 'deadLetters' && <p>监控该消费组对应的 %DLQ% 死信队列。</p>}
      </>
    )
  if (queueKeys.includes(metric))
    return (
      <>
        <div className="alert-pair">
          <label className="sync-field">
            vhost
            <input name="vhost" required maxLength={255} defaultValue={scope?.vhost ?? '/'} />
          </label>
          <label className="sync-field">
            {metric === 'queueDeadLetters' ? '死信队列名称' : '队列名称'}
            <input name="queue" required maxLength={255} defaultValue={scope?.queue} />
          </label>
        </div>
        {metric === 'queueDeadLetters' && (
          <p>请指定实际接收死信的队列。统计就绪和未确认消息总数，包含该队列收到的其他消息。</p>
        )}
      </>
    )
  if (nodeKeys.includes(metric))
    return (
      <label className="sync-field">
        节点名称或 ID
        <input
          name="node"
          maxLength={255}
          required
          defaultValue={scope?.node}
          placeholder="精确匹配单个节点"
        />
      </label>
    )
  return null
}

const clock = (t: string) => new Date(t).toLocaleTimeString('zh-CN', { hour12: false })
export function ScopeTrend({ points, threshold, unit }: { points: Trend; threshold: number; unit: string }) {
  const [hover, inspect] = useState<number>()
  const samples = points.map((p) => p.value).filter((v): v is number => v != null)
  if (!samples.length) return null
  const peak = Math.max(...samples)
  const top = Math.max(1, peak, threshold <= peak * 2 ? threshold : 0)
  const y = (v: number) => 36 - (v / top) * 32
  const w = 520
  const times = points.map((p) => Date.parse(p.at))
  const x = (i: number) =>
    2 + ((w - 4) * (times[i] - times[0])) / Math.max(1, times[times.length - 1] - times[0])
  const point = points[hover ?? points.length - 1] ?? points[points.length - 1]
  const value = (v: number | null) =>
    v === null ? '缺样' : v.toLocaleString('zh-CN', { maximumFractionDigits: 2 }) + unit
  const path = points
    .map(({ value }, i) =>
      value == null
        ? ''
        : (i === 0 || points[i - 1].value == null || times[i] - times[i - 1] > 20000 ? 'M' : 'L') +
          x(i) +
          ' ' +
          y(value),
    )
    .join(' ')
  return (
    <div className="scope-trend">
      <div>
        <span>
          {clock(points[0].at)} 起 · 峰值 {value(peak)}
        </span>
        <strong>
          {clock(point.at)}　{value(point.value)}
        </strong>
      </div>
      <svg
        viewBox="0 0 520 40"
        preserveAspectRatio="none"
        role="img"
        aria-label={'最近趋势，' + samples.length + ' 个有效采样点'}
        onPointerLeave={() => inspect(undefined)}
        onPointerMove={(e) => {
          const box = e.currentTarget.getBoundingClientRect()
          const target = ((e.clientX - box.left) * w) / box.width
          inspect(
            points.reduce(
              (best, _, i) => (Math.abs(x(i) - target) < Math.abs(x(best) - target) ? i : best),
              0,
            ),
          )
        }}
      >
        {threshold <= top && (
          <line x1="0" x2={w} y1={y(threshold)} y2={y(threshold)} stroke="#d97706" strokeDasharray="5 4" />
        )}
        <path
          d={path}
          fill="none"
          stroke="currentColor"
          vectorEffect="non-scaling-stroke"
          strokeWidth="1.8"
        />
        {points.map((p, i) =>
          p.value === null ? null : (
            <circle key={p.at} cx={x(i)} cy={y(p.value)} r={p === point ? 2.8 : 1.3} fill="currentColor" />
          ),
        )}
      </svg>
    </div>
  )
}
