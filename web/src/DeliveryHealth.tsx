export type NoticeStats = {
  pending: number
  retrying: number
  inFlight: number
  capacity: number
  rejected: number
  sent: number
  failed: number
  unknown: number
  oldestSeconds: number
  lastSent?: string
}

export function DeliveryHealth({ queue: q }: { queue: NoticeStats }) {
  if (q.sent === undefined) return null
  const total = q.sent + q.failed + q.unknown
  const rate = total ? ((100 * q.sent) / total).toFixed(1) + '%' : '暂无回执'
  const age = q.oldestSeconds
  return (
    <p className={q.unknown || q.failed || age >= 120 ? 'warn' : ''}>
      钉钉告警 · 启动后成功率 {rate}（成功 {q.sent} / 失败 {q.failed} / 未知 {q.unknown}）
      {q.pending > 0 && (
        <>
          {' '}
          · 最老待发 {age >= 60 && Math.floor(age / 60) + ' 分 '}
          {age % 60} 秒
        </>
      )}
      {q.lastSent && <> · 最近成功 {new Date(q.lastSent).toLocaleString('zh-CN', { hour12: false })}</>}
    </p>
  )
}
