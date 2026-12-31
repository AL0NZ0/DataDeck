import { api, duration, type Source } from './model'
import { pending as pendingWrite } from './useReviewHistory'
import type { Alerts } from './AlertForm'
import type { BackupState } from './BackupPage'
import type { Order } from './Changes'
import { label, targetSchema, type Selection, type Snapshot, type WriteRun } from './sync'

export type OverviewItem = { id: string; name: string; detail: string; status: string }
export type PendingWrite = {
  id: string
  kind: WriteRun['kind'] | 'sync' | 'restore' | 'change'
  target: string
  scope: string
  started: string
}

function tableScope(tables: Selection[], dst?: Source) {
  if (!tables?.length || tables.some((t) => !t.name)) return '整库保护'
  const names = tables.slice(0, 2).map((t) => label(dst ? { ...t, namespace: targetSchema(t, dst) } : t))
  return names.join('、') + (tables.length > names.length ? ` 等 ${tables.length} 张表` : '')
}

export type Summary = {
  pendingWrites?: PendingWrite[]
  missingHistory?: boolean
  // An unknown count must not look like an observed zero.
  count?: number
  items: OverviewItem[]
  note?: string
  empty: string
}

export function alertSummary({ rules, warning }: Alerts): Summary {
  const active = rules.filter((r) => r.enabled)
  const missing = active.filter((r) => r.missing || !r.last).length
  const fired = active
    .filter((r) => r.fired)
    .sort((a, b) => Number(b.severity === 'critical') - Number(a.severity === 'critical'))
  const instances = new Set(fired.map((r) => r.source || r.id))
  return {
    count: fired.length || active.length > missing ? instances.size : undefined,
    items: fired.map((r) => ({
      id: r.id,
      name: r.sourceName,
      detail: r.name + (r.missing ? ' · 当前缺样' : ''),
      status: r.severity === 'critical' ? '严重' : '警告',
    })),
    note: [missing && `${missing} 条规则缺样或待采集`, warning && '部分告警状态需核实']
      .filter(Boolean)
      .join(' · '),
    empty: !active.length
      ? '暂无启用的规则'
      : missing === active.length
        ? '等待有效采样'
        : '当前没有触发中的规则',
  }
}

export function syncSummary({ jobs, writes }: Snapshot, sources: Source[]): Summary {
  const pendingWrites: PendingWrite[] = []
  for (const job of jobs) {
    const last = job.runs[0]
    if (!last?.uncertain || last.review) continue
    const dst = sources.find((s) => s.id === job.target)
    pendingWrites.push({
      id: job.id,
      kind: 'sync',
      target: job.targetName,
      started: last.started,
      scope: tableScope(job.tables, dst) + (!dst && job.tables?.length ? '（按任务选表显示）' : ''),
    })
  }
  for (const r of writes ?? []) {
    if (!pendingWrite(r)) continue
    pendingWrites.push({
      id: r.id,
      kind: r.kind,
      target: r.targetName,
      scope: tableScope(r.tables),
      started: r.started,
    })
  }
  const failed = jobs
    .filter((j) => ['failed', 'interrupted'].includes(j.runs[0]?.status))
    .sort((a, b) => Date.parse(b.runs[0].started) - Date.parse(a.runs[0].started))
  const pending = jobs.filter((j) => !j.runs.length || j.runs[0].status === 'running').length
  return {
    pendingWrites,
    missingHistory: !Array.isArray(writes),
    count: pending < jobs.length ? failed.length : undefined,
    items: failed.map((j) => ({
      id: j.id,
      name: j.name,
      detail: j.sourceName + ' → ' + j.targetName,
      status: j.runs[0].uncertain
        ? '待核实'
        : j.runs[0].review
          ? '已核实'
          : j.runs[0].status === 'failed'
            ? '失败'
            : '中断',
    })),
    note: pending ? `${pending} 个任务正在运行或尚未执行` : undefined,
    empty: !jobs.length
      ? '暂无同步任务'
      : pending === jobs.length
        ? '等待执行结果'
        : '最近一次执行未发现失败或中断',
  }
}

export function backupSummary({
  plans,
  backups,
  restores,
  serverTime,
  store,
  checkSaveFailed,
}: BackupState): Summary {
  const now = Date.parse(serverTime)
  if (!Number.isFinite(now)) throw new Error('无法判断备份时间')
  // Names are mutable and manual backups may cover a different set of tables.
  const latest = new Map<string, number>()
  const pending = new Set<string>()
  const damaged = new Set<string>()
  for (const b of backups) {
    if (!b.planId) continue
    const created = Date.parse(b.created)
    if (!(created > 0 && created <= now)) continue
    const statuses = [
      ...(b.local ? [b.localCheck?.status] : []),
      ...(b.remote || b.remoteCheck ? [store?.configured ? b.remoteCheck?.status : 'unknown'] : []),
    ]
    if (statuses.some((s) => s === 'missing' || s === 'corrupt' || s === 'unknown')) damaged.add(b.planId)
    if (statuses.some((s) => !s || s === 'unchecked')) pending.add(b.planId)
    if (statuses.includes('verified') && created > (latest.get(b.planId) ?? 0)) latest.set(b.planId, created)
  }
  const enabled = plans.filter((p) => p.enabled)
  const expired: OverviewItem[] = []
  const other: OverviewItem[] = []
  let absent = 0
  for (const p of enabled) {
    const last = latest.get(p.id)
    const row = { id: p.id, name: p.sourceName, detail: '每天 ' + p.at }
    const issue = damaged.has(p.id) ? '副本异常' : pending.has(p.id) ? '待核验' : undefined
    if (!last) {
      absent++
      other.push({ ...row, status: p.error ? '执行失败' : (issue ?? (p.last ? '无可用归档' : '待首备')) })
    } else if (now - last > 24 * 3600000) {
      expired.push({
        ...row,
        detail: '距上次归档 ' + Math.floor((now - last) / 3600000) + ' 小时',
        status: '过期',
      })
    } else if (p.error || issue) {
      other.push({ ...row, status: p.error ? '执行失败' : issue! })
    }
  }
  return {
    missingHistory: !Array.isArray(restores),
    pendingWrites: (restores ?? []).filter(pendingWrite).map((r) => ({
      id: r.id,
      kind: 'restore',
      target: r.targetName,
      scope: tableScope(r.tables),
      started: r.started,
    })),
    count: enabled.length > absent ? expired.length : undefined,
    items: [...expired, ...other],
    note: [
      checkSaveFailed && '核验结果未能落盘',
      absent && `${absent} 个计划没有已核验的归档`,
      plans.length > enabled.length && `${plans.length - enabled.length} 个已暂停`,
    ]
      .filter(Boolean)
      .join(' · '),
    empty: enabled.length ? '各计划在 24 小时内均有已核验归档' : '暂无启用的每日计划',
  }
}

export function changeSummary({ orders }: { orders: Order[] }): Summary {
  const labels = new Map([
    ['unknown', '待核实'],
    ['pending', '待审批'],
    ['approved', '待执行'],
  ])
  const pending = orders
    .filter((o) => labels.has(o.status))
    .sort(
      (a, b) =>
        Number(b.status === 'unknown') - Number(a.status === 'unknown') ||
        Date.parse(a.expires) - Date.parse(b.expires),
    )
  return {
    pendingWrites: orders
      .filter((o) => o.status === 'unknown')
      .map((o) => ({
        id: o.id,
        kind: 'change',
        target: o.name,
        scope: o.wholeDatabase || !o.table ? '整库保护' : o.table,
        started: o.events?.at(-1)?.at || '',
      })),
    count: pending.length,
    items: pending.map((o) => ({
      id: o.id,
      name: o.name,
      detail: (o.risk === 'high' ? '高风险' : '中风险') + ' · ' + o.id,
      status: labels.get(o.status)!,
    })),
    empty: '没有待处理的工单',
  }
}

type SlowCounts = {
  hasData: boolean
  unkeyed: number
  matched: number
  worstAvgMs: number
  hasWarning: boolean
}

const minMs = 1000

// SQLite demos have no engine fingerprints. Only use their existing history
// when there is no MySQL/PostgreSQL connection to report.
async function readSlowCounts(src: Source, signal: AbortSignal): Promise<SlowCounts> {
  const path = 'performance/' + encodeURIComponent(src.id)
  if (src.kind !== 'sqlite') {
    type Fingerprints = Omit<SlowCounts, 'hasData'> & { intervals: number }
    const { intervals, ...summary } = await api<Fingerprints>(
      path + `/slow?range=24h&minMs=${minMs}&summary=1`,
      undefined,
      signal,
    )
    return { ...summary, hasData: intervals > 0 }
  }
  type History = { top: { calls: number; ms: number }[]; warning?: string }
  const report = await api<History>(path + '?range=24h', undefined, signal)
  const values = report.top.filter((r) => r.calls > 0 && Number.isFinite(r.ms)).map((r) => r.ms / r.calls)
  const matches = values.filter((v) => v >= minMs)
  return {
    hasData: values.length > 0,
    unkeyed: 0,
    matched: matches.length,
    worstAvgMs: Math.max(0, ...matches),
    hasWarning: !!report.warning,
  }
}

// Bound concurrency even with all 32 sources open. Keep neither SQL text nor
// statement shapes in component state.
export async function slowSummary(sources: Source[], signal: AbortSignal): Promise<Summary> {
  const engines = sources.filter((s) => s.kind === 'mysql' || s.kind === 'postgres')
  const eligible = engines.length ? engines : sources.filter((s) => s.kind === 'sqlite')
  const unit = engines.length ? '个指纹' : '条示例摘要'
  const slow: (OverviewItem & { worst: number })[] = []
  let index = 0,
    failed = 0,
    missing = 0,
    unkeyed = 0,
    warnings = 0,
    count = 0
  async function worker() {
    while (!signal.aborted && index < eligible.length) {
      const src = eligible[index++]
      try {
        const report = await readSlowCounts(src, signal)
        if (report.hasWarning) warnings++
        unkeyed += report.unkeyed
        if (!report.hasData) {
          missing++
          continue
        }
        if (!report.matched) continue
        count += report.matched
        slow.push({
          id: src.id,
          name: src.name,
          detail: `${report.matched} ${unit} · 最高均值`,
          status: duration(report.worstAvgMs),
          worst: report.worstAvgMs,
        })
      } catch {
        failed++
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(3, eligible.length) }, worker))
  if (failed && failed === eligible.length) throw new Error('无法读取历史摘要')
  return {
    count: eligible.length > missing + failed ? count : undefined,
    items: slow.sort((a, b) => b.worst - a.worst),
    note: [
      failed && `${failed} 个实例读取失败`,
      missing && `${missing} 个实例${engines.length ? '无有效指纹增量' : '无耗时样本'}`,
      unkeyed && `已跳过 ${unkeyed} 条无指纹增量`,
      warnings && `${warnings} 个实例有采集提示`,
    ]
      .filter(Boolean)
      .join(' · '),
    empty: !eligible.length
      ? '暂无支持的在线实例'
      : eligible.length === missing + failed
        ? '等待相邻采样产生增量'
        : '已采集的' + (engines.length ? '指纹' : '示例摘要') + '均未达到阈值',
  }
}
