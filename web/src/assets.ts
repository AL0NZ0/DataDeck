import { Kind } from './model'

export type Environment = 'production' | 'staging' | 'testing' | 'development'

export const environmentLabel: Record<Environment, string> = {
  production: '生产',
  staging: '预发',
  testing: '测试',
  development: '开发',
}

// Order matches the server so grouping is stable everywhere.
export const environmentOrder: Environment[] = ['production', 'staging', 'testing', 'development']

// Production is red on purpose: it is the only group where a mistake is
// customer visible, and the colour has to survive a quick scan.
export const environmentColor: Record<Environment, string> = {
  production: '#d44743',
  staging: '#dd8f1c',
  testing: '#2365ed',
  development: '#14966f',
}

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
  business: string
  project: string
  owner: string
  note: string
  version?: string
  health: 'online' | 'offline' | 'error'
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
  business: string
  project: string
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
  business: '',
  project: '',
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
  business: a.business ?? '',
  project: a.project ?? '',
  owner: a.owner,
  note: a.note,
  autoConnect: a.autoConnect,
})