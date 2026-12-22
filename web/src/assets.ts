import { Kind } from './model'

export type Environment = 'production' | 'staging' | 'development'

export const environmentLabel: Record<Environment, string> = {
  production: '生产',
  staging: '测试',
  development: '开发',
}

export const environmentOrder: Environment[] = ['production', 'staging', 'development']

export type Asset = {
  id: string
  name: string
  kind: Kind
  environment: Environment
  host: string
  port: number
  user: string
  database: string
  tls: boolean
  writable: boolean
  tags: string[]
  owner: string
  note: string
  autoConnect: boolean
  createdAt: string
  updatedAt: string
  lastCheck?: string
  lastError?: string
  lastLatencyMs?: number
  connected: boolean
  sourceId?: string
  hasSecret: boolean
  secretStale: boolean
}

export type RestoreReport = {
  at: string
  total: number
  ok: number
  skipped: number
  failed?: { asset: string; error: string }[]
}

export type AssetBook = {
  assets: Asset[]
  groups: { key: Environment; name: string; order: number }[]
  warning?: string
  restore?: RestoreReport
  serverTime: string
}

export type AssetDraft = {
  name: string
  kind: Exclude<Kind, 'sqlite'>
  environment: Environment
  host: string
  port: number
  user: string
  database: string
  tls: boolean
  writable: boolean
  tags: string[]
  owner: string
  note: string
  autoConnect: boolean
}

export const blankAsset: AssetDraft = {
  name: '',
  kind: 'mysql',
  environment: 'development',
  host: '',
  port: 3306,
  user: '',
  database: '',
  tls: true,
  writable: false,
  tags: [],
  owner: '',
  note: '',
  autoConnect: true,
}

export const defaultPorts: Record<string, number> = { mysql: 3306, postgres: 5432, redis: 6379 }

export const assetToDraft = (a: Asset): AssetDraft => ({
  name: a.name,
  kind: a.kind as Exclude<Kind, 'sqlite'>,
  environment: a.environment,
  host: a.host,
  port: a.port,
  user: a.user,
  database: a.database,
  tls: a.tls,
  writable: a.writable,
  tags: a.tags ?? [],
  owner: a.owner,
  note: a.note,
  autoConnect: a.autoConnect,
})