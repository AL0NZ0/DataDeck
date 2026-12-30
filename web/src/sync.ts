import { Source, Table } from './model'
export type Mode = 'full' | 'incremental'
export type Schedule = { type: 'manual' | 'interval' | 'daily'; minutes?: number; at?: string }
export type Selection = { name: string; namespace: string; cursor?: string }
export interface SyncPolicy {
  maxRetries: number
  retryDelay: number
  notifyFailure: boolean
}
export interface Spec extends SyncPolicy {
  name: string
  source: string
  target: string
  mode: Mode
  schedule: Schedule
  tables: Selection[]
}
export interface Run {
  status: 'running' | 'success' | 'failed' | 'interrupted' | 'canceled'
  started: string
  finished: string
  rows: number
  trigger: 'manual' | 'scheduled'
  error?: string
  attempts?: number
  durationMs?: number
  rowsPerSecond?: number
  safety?: { attempt: number; id: string }[]
  failures?: { attempt: number; at: string; error: string }[]
  uncertain?: boolean
  review?: { actor: string; at: string; outcome: 'consistent' | 'rolled_back' | 'reconciled'; note: string }
  notification?: 'pending' | 'sent' | 'failed' | 'unavailable' | 'interrupted'
  notificationError?: string
  details?: { table: string; rows: number; cursor?: string }[]
}
export interface Monitor {
  stage: 'preparing' | 'counting' | 'clearing' | 'copying' | 'verifying' | 'committing' | 'retrying'
  attempt: number
  tableIndex: number
  total?: number
  tableRows: number
  tableTotal: number
  rowsPerSecond: number
  etaSeconds?: number
  elapsedMs: number
  retryAt?: string
  error?: string
}
export interface Job extends Spec {
  id: string
  sourceName: string
  targetName: string
  connected: boolean
  running: boolean
  current?: string
  processed: number
  monitor?: Monitor
  runs: Run[]
  cursors: string[]
  blocked?: string
  warning?: string
  next?: string
}
export const writeKinds = { create: '建表', schema: '结构修复', data: '数据修复' }
export interface WriteRun {
  id: string
  version: string
  kind: keyof typeof writeKinds
  sourceName: string
  targetName: string
  actor: string
  tables: Selection[]
  started: string
  finished?: string
  status: 'running' | 'success' | 'failed' | 'unknown'
  message?: string
  safetyId?: string
  review?: Run['review']
}
export interface Snapshot {
  writes?: WriteRun[]
  jobs: Job[]
  serverTime: string
  timezone: string
  dingTalk: { configured: boolean; error?: string }
}
export const retryDelays = (policy: SyncPolicy) =>
  Array.from({ length: policy.maxRetries || 0 }, (_, i) => Math.min(300, (policy.retryDelay || 10) * 2 ** i))
export const scheduleLabel = (s: Schedule) =>
  s.type === 'manual' ? '手动执行' : s.type === 'daily' ? '每天 ' + s.at : '每 ' + s.minutes + ' 分钟'
export const formatTime = (v: string) => v.slice(0, 19).replace('T', ' ')
export const label = (s: Selection) => (s.namespace ? s.namespace + '.' + s.name : s.name)
export const key = (s: Selection) => JSON.stringify([s.namespace, s.name])
export function targetSchema(s: Selection, dest?: Source) {
  return dest?.kind === 'postgres' ? s.namespace || 'public' : ''
}
export const fullWarning = '全量会先删除所选目标表的全部数据，再写入源表内容。目标库独有的数据也会被删除。'
export const incrWarning = '首次合并全部存量，后续按游标读取、按主键写入。源库删除不会传递到目标库。'
export const cursorFields = (table: Table) =>
  table.fields.filter((f) =>
    /^(smallint|int|mediumint|tinyint|bigint|integer|int2|int4|int8|date|timestamp|datetime|timestamptz)\b/i.test(
      f.type,
    ),
  )
export function defaultCursor(t: Table) {
  const fields = cursorFields(t)
  return (
    fields.find((f) => /^(updated_at|modified_at|update_time|updated_time|modified_time)$/i.test(f.name)) ||
    fields.find((f) => f.primary) ||
    fields.find((f) => /time|date/i.test(f.type))
  )?.name
}
