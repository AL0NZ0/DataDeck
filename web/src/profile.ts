import { Config, Source } from './model'

export const environments = { prod: '生产', stage: '预发', test: '测试', dev: '开发' }
export type Environment = keyof typeof environments
export type Attributes = {
  environment: Environment
  business: string
  project: string
  owner: string
  tags: string
  note: string
  startup: boolean
  restoreAlerts: boolean
}
export type Profile = Omit<Config, 'password'> &
  Attributes & {
    id: string
    version: string
    hasPassword: boolean
    busy: boolean
    check?: { at: string; ms: number; error?: string; version?: string }
  }
export function attributes(p?: Profile): Attributes {
  return {
    environment: p?.environment ?? 'dev',
    business: p?.business ?? '',
    project: p?.project ?? '',
    owner: p?.owner ?? '',
    tags: p?.tags ?? '',
    note: p?.note ?? '',
    startup: p?.startup ?? false,
    restoreAlerts: p?.restoreAlerts ?? false,
  }
}
export function parameters(p: Profile): Config {
  const { name, kind, protocol, host, port, user, database, tls, writable, sasl } = p
  return { name, kind, protocol, host, port, user, database, tls, writable, sasl, password: '' }
}
export type Destination = 'live' | 'alerts' | 'inspection' | 'backup'

// Other engines can accept an empty password depending on server policy.
export function credentialMode(p: Pick<Config, 'kind' | 'user' | 'sasl'>) {
  switch (p.kind) {
    case 'kafka':
      return p.sasl && p.sasl !== 'none' ? 'required' : 'anonymous'
    case 'rabbitmq':
      return 'required'
    case 'elasticsearch':
    case 'mongodb':
    case 'rocketmq':
      return p.user ? 'required' : 'anonymous'
    default:
      return 'optional'
  }
}

export function assetScope(p: Pick<Source, 'kind' | 'database' | 'sasl'>) {
  switch (p.kind) {
    case 'kafka':
      return 'SASL ' + (p.sasl ?? 'none')
    case 'elasticsearch':
      return p.database || '全部索引'
    case 'mongodb':
      return p.database || 'test'
    case 'rabbitmq':
      return 'Vhost 标记 ' + (p.database || '/') + '（显示全部可见队列）'
    case 'rocketmq':
      return (p.database ? '命名空间标记 ' + p.database + ' · ' : '') + '全部可见主题'
    default:
      return p.database
  }
}
