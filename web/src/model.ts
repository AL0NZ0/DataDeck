export type Kind =
  | 'mysql'
  | 'postgres'
  | 'redis'
  | 'sqlite'
  | 'clickhouse'
  | 'kafka'
  | 'doris'
  | 'elasticsearch'
  | 'mongodb'
  | 'rabbitmq'
  | 'rocketmq'
export type Sasl = 'none' | 'plain' | 'scram-sha-256' | 'scram-sha-512'
export const engines: Record<Kind, string> = {
  mysql: 'MySQL',
  postgres: 'PostgreSQL',
  redis: 'Redis',
  sqlite: 'SQLite',
  clickhouse: 'ClickHouse',
  kafka: 'Kafka',
  doris: 'SelectDB / Doris',
  elasticsearch: 'Elasticsearch',
  mongodb: 'MongoDB',
  rabbitmq: 'RabbitMQ',
  rocketmq: 'RocketMQ',
}
export interface Source {
  profileId?: string
  environment?: string
  id: string
  kind: Kind
  protocol?: 'native' | 'http'
  name: string
  database: string
  demo: boolean
  syncOnly?: boolean
  writable: boolean
  tls: boolean
  sasl?: Sasl
}
export interface Config {
  kind: Exclude<Kind, 'sqlite'>
  protocol?: 'native' | 'http'
  name: string
  host: string
  port: number
  database: string
  user: string
  password: string
  tls: boolean
  writable: boolean
  sasl?: Sasl
}
export interface Field {
  primary?: boolean
  generated?: boolean
  name: string
  type: string
}
export interface Table {
  namespace: string
  name: string
  fields: Field[]
  view?: boolean
  engine?: string
}
export interface Schema {
  tables?: Table[]
  error?: string
  loading?: boolean
}
export type Value = string | number | boolean | null
export interface Result {
  changeRequired?: boolean
  columns: Field[]
  rows: Value[][]
  elapsed: number
  truncated: boolean
  affected?: number
  token?: string
}
export interface Tab {
  id: string
  source: string
  title: string
  text: string
  table?: string
  running?: boolean
  result?: Result
  error?: string
  lastText?: string
  time?: string
  dirty?: boolean
}
export interface RecordItem {
  id: string
  sourceName: string
  kind: Kind
  title: string
  text: string
  time: string
  success?: boolean
  elapsed?: number
}
export const defaults = { font: 15, limit: 500, timeout: 15, pageSize: 50, wrap: true }
export type Prefs = typeof defaults
export const quickRedis = ['PING', 'INFO server', 'INFO memory', 'DBSIZE', 'SCAN 0 COUNT 50', 'TIME']
export const quickKafka = ['TOPICS', 'BROKERS', 'GROUPS', 'LAG', 'MESSAGES orders LIMIT 10']
export const quickElasticsearch = [
  'CLUSTER',
  'NODES',
  'CAT INDICES LIMIT 20',
  'HELP',
  'COUNT orders',
  'SEARCH orders LIMIT 10',
]
export const quickMongodb = [
  'show dbs',
  'show collections',
  'db.stats()',
  'db.serverStatus()',
  'db.currentOp()',
  'db.getCollectionNames()',
  'help',
]
export const quickRabbitmq = [
  'LIST QUEUES',
  'LIST CONNECTIONS',
  'LIST CHANNELS',
  'LIST EXCHANGES',
  'LIST NODES',
  'OVERVIEW',
  'HELP',
]
export const quickRocketmq = ['TOPICS', 'GROUPS', 'BROKERS', 'HELP']
export const primaryQuery = [
  '-- 查询最近的订单记录',
  'SELECT',
  '    id, order_no, customer, product,',
  '    amount, status, created_at',
  'FROM orders',
  "WHERE created_at >= datetime('now', 'localtime', '-7 days')",
  'ORDER BY created_at DESC',
  'LIMIT 100;',
].join('\n')
export function makeTab(source: string, title: string, text = '', table?: string): Tab {
  return { id: crypto.randomUUID(), source, title, text, table }
}
export const initialTabs = [
  makeTab('shop_demo', '订单查询', primaryQuery, 'orders'),
  makeTab(
    'shop_demo',
    '销售统计',
    '-- 按商品统计销售额\nSELECT product, total, revenue\nFROM top_products\nORDER BY revenue DESC;',
    'top_products',
  ),
]
export function tableLabel(t: Table) {
  return t.namespace && t.namespace !== 'public' ? t.namespace + '.' + t.name : t.name
}
export function preview(src: Source, t: Table, limit = 100) {
  if (src.kind === 'elasticsearch') return 'SEARCH ' + t.name + ' LIMIT ' + Math.min(limit, 100)
  if (src.kind === 'mongodb')
    return 'db.getCollection(' + JSON.stringify(t.name) + ').find({}).limit(' + Math.min(limit, 100) + ')'
  if (src.kind === 'rabbitmq') {
    // QUEUE /orders 表示默认 vhost "/"；其它 vhost 使用 QUEUE <vhost>/<queue>
    const vhost = t.namespace || '/'
    return 'QUEUE ' + (vhost === '/' ? '/' : vhost + '/') + t.name
  }
  if (src.kind === 'rocketmq') return 'TOPIC ' + t.name
  const mark = src.kind === 'mysql' || src.kind === 'doris' ? String.fromCharCode(96) : '"'
  const name = [t.namespace, t.name]
    .filter(Boolean)
    .map((v) => mark + v.replaceAll(mark, mark + mark) + mark)
    .join('.')
  return 'SELECT *\nFROM ' + name + '\nLIMIT ' + limit + ';'
}
let selector = ''
try {
  selector = sessionStorage.getItem('dd:session') || ''
} catch {}
export function setSessionID(value: string) {
  selector = value
  try {
    if (value) sessionStorage.setItem('dd:session', value)
    else sessionStorage.removeItem('dd:session')
  } catch {}
}
export async function apiFetch(path: string, init: RequestInit) {
  const id = selector
  const headers = new Headers(init.headers)
  headers.set('X-DataDeck', '1')
  if (id) headers.set('X-DataDeck-Session', id)
  const response = await fetch(path, { ...init, headers })
  if (response.status === 401 && path !== '/api/team/login' && selector === id) {
    window.dispatchEvent(new Event('dd:expired'))
  }
  return response
}
export async function api<T>(
  path: string,
  data?: unknown,
  signal?: AbortSignal,
  method = data ? 'POST' : 'GET',
): Promise<T> {
  const response = await apiFetch('/api/' + path, {
    method,
    signal,
    headers: { 'X-DataDeck': '1', 'Content-Type': 'application/json' },
    body: data ? JSON.stringify(data) : undefined,
  }).catch((err) => {
    if (err.name === 'AbortError') throw err
    throw new Error('本地服务不可用，请检查 DataDeck 是否运行')
  })
  const body = await response.json()
  if (!response.ok) throw new Error(body.error || '请求失败')
  return body
}
export function readLocal<T>(key: string, fallback: T): T {
  try {
    return JSON.parse(localStorage.getItem('dd:' + key) || 'null') ?? fallback
  } catch {
    return fallback
  }
}
export function now() {
  const d = new Date()
  return d.toLocaleDateString('sv-SE') + ' ' + d.toTimeString().slice(0, 8)
}
export function duration(elapsed: number) {
  return elapsed >= 1000 ? (elapsed / 1000).toFixed(2) + ' s' : Number(elapsed.toFixed(2)) + ' ms'
}
export function csvCell(v: Value) {
  let s = v === null ? '' : String(v)
  if (typeof v === 'string' && /^([\t\r\n]|\s*[=+@-])/.test(v)) s = "'" + s
  return '"' + s.replaceAll('"', '""') + '"'
}
export function exportRows(format: 'csv' | 'json', title: string, fields: Field[], rows: Value[][]) {
  const names = fields.map((f) => f.name)
  const used = new Set<string>()
  const keys = names.map((n) => {
    let k = n,
      num = 2
    while (used.has(k)) k = n + '_' + num++
    used.add(k)
    return k
  })
  const csv = format === 'csv'
  const content = csv
    ? '\uFEFF' + [names, ...rows].map((r) => r.map(csvCell).join(',')).join('\r\n')
    : JSON.stringify(
        rows.map((r) => Object.fromEntries(keys.map((n, i) => [n, r[i]]))),
        null,
        2,
      )
  const url = URL.createObjectURL(
    new Blob([content], { type: csv ? 'text/csv;charset=utf-8' : 'application/json' }),
  )
  const a = document.createElement('a')
  a.href = url
  a.download = title + '_' + Date.now() + '.' + format
  a.click()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}
