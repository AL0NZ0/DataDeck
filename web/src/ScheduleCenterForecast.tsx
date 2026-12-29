type Props = {
  hours: string[]
  limited?: boolean
  selected: number | null
  select: (index: number | null) => void
  forecasts: { starts: number[]; overlaps?: Record<number, unknown> }[]
}

const clock = (s: string) => s.slice(11, 16)
const boundary = (s: string) =>
  s.slice(5, 10) + ' ' + clock(s) + ' ' + (s.endsWith('Z') ? 'UTC' : s.slice(-6))

export function ScheduleForecast({ hours, limited, selected, select, forecasts }: Props) {
  const slots = hours.slice(0, -1).map((at, i) => ({
    at,
    label: boundary(at) + ' 至 ' + boundary(hours[i + 1]),
    starts: forecasts.reduce((sum, f) => sum + f.starts[i], 0),
    risk: forecasts.filter((f) => f.overlaps?.[i]).length,
  }))
  const total = slots.reduce((sum, s) => sum + s.starts, 0)
  const max = Math.max(1, ...slots.map((s) => s.starts))
  return (
    <section className="forecast-panel" aria-label="未来 24 小时预测">
      <div className="forecast-header">
        <strong>未来 24 小时</strong>
        <span>
          预计启动 {total} 次 · {forecasts.filter((f) => f.overlaps).length} 项时间重叠
        </span>
        <span className="forecast-legend">启动次数</span>
        <span className="forecast-legend risk">同库重叠</span>
      </div>
      {limited && (
        <p role="alert">已达到 10 万次预测上限。仅展示按时间顺序推演的部分结果，后续时段可能缺失。</p>
      )}
      <div className="forecast-slots">
        {slots.map(({ at, label, starts, risk }, i) => {
          const hint = label + '，启动 ' + starts + ' 次，重叠 ' + risk + ' 项'
          return (
            <button
              key={at}
              className={risk ? 'risk' : ''}
              aria-label={hint}
              title={hint}
              aria-pressed={selected === i}
              disabled={!starts && !risk}
              onClick={() => select(selected === i ? null : i)}
            >
              <b>
                {risk > 0 && '! '}
                {starts}
              </b>
              <span aria-hidden="true">
                <i style={{ height: starts ? Math.max(8, (100 * starts) / max) + '%' : '0%' }} />
              </span>
              <small>{clock(at)}</small>
            </button>
          )
        })}
      </div>
      <div className="forecast-caption" role="status">
        {selected === null ? (
          <span>服务器时间 · 点击时段筛选在该小时启动或重叠的任务</span>
        ) : (
          <>
            <span>
              {slots[selected].label} · 预计启动 {slots[selected].starts} 次 · {slots[selected].risk} 项重叠
            </span>
            <button className="plain" onClick={() => select(null)}>
              全部时段
            </button>
          </>
        )}
        <details>
          <summary>估算依据</summary>
          <p>
            仅推演待执行计划，按服务器时区计算。间隔计划从预计完成时刻起算，过期未启动的计划从当前时刻起算。
            同一数据库的执行区间相交即提示，每项每小时列出一个示例。筛选仅改变展示范围，仍与所有计划比较。
          </p>
          <p>
            同步、自动化及巡检取最近最多 10 次有效耗时的 P90，备份取最近成功计划的归档开始至完成耗时。
            无历史时，同步和备份按 5 分钟、自动化 10 秒、巡检 1 分钟、预约工单 30 秒估算。
            实际时间受负载、排队及失败影响，预测不会修改调度。
          </p>
        </details>
      </div>
    </section>
  )
}
