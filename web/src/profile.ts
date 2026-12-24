import { Config } from './model'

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
