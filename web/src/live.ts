import type { Kind } from './model'

export interface Point {
  at: string
  values: Partial<Record<string, number>>
}
export interface Session {
  id: string
  state: string
  wait: string
  seconds: number
  sql: string
}
export interface Lock {
  waiting: string
  blocking: string
  seconds: number
  resource: string
}
export interface Statement {
  sql: string
  calls: number
  avgMs: number
  maxMs: number
  totalMs: number
}
export interface Snapshot extends Point {
  history: Point[]
  sessions: Session[]
  locks: Lock[]
  slow: Statement[]
  issues: Record<string, string>
}
export const metricNames: Record<string, string> = {
  capacity: '空间占用',
  deadlockDelta: '新增死锁',
  longTx: '长事务（≥60 秒）',
  oldestTx: '最长事务',
  qps: 'QPS',
  tps: 'TPS',
  latency: '探测延迟',
  cacheHit: '缓存命中率',
  active: '活跃会话',
  connections: '连接数',
  slowActive: '当前慢查询',
  waiting: '锁等待',
  slowTotal: '累计慢查询',
  blocked: '阻塞客户端',
  memory: '已用内存',
  completed: '工作台请求',
  failed: '失败请求',
  avgMs: '平均耗时',
  parts: '活跃 Parts',
  mutations: '未完成 Mutation',
  brokers: 'Broker 数量',
  topics: '主题数量',
  partitions: '分区数量',
  underReplicated: '副本不足分区',
  offlinePartitions: '离线分区',
  messages: '消息写入速率',
  clusterStatus: '集群状态',
  nodes: '节点数量',
  dataNodes: '数据节点',
  indices: '索引数量',
  docs: '文档数量',
  activeShards: '活跃分片',
  unassignedShards: '未分配分片',
  relocatingShards: '重定位分片',
  initializingShards: '初始化分片',
  pendingTasks: '待处理任务',
  activeShardsPercent: '活跃分片占比',
  storeBytes: '集群存储占用',
  jvmHeapUsedPercent: 'JVM 堆占用',
  diskUsedPercent: '磁盘占用',
  channels: '通道数',
  queues: '队列数量',
  consumers: '消费者数',
  messagesReady: '就绪消息',
  messagesUnacknowledged: '未确认消息',
  alarms: '资源告警',
  replicationLag: '复制延迟',
  consumerGroups: '消费组数量',
  backlog: '消息积压',
  dataBytes: '数据占用（dbStats）',
}
export const metrics: Record<Kind, string[]> = {
  mysql: ['latency', 'connections', 'active', 'waiting', 'qps', 'tps', 'slowTotal', 'cacheHit'],
  postgres: ['latency', 'connections', 'active', 'waiting', 'tps', 'slowActive', 'cacheHit'],
  redis: ['latency', 'connections', 'blocked', 'memory', 'qps', 'slowTotal', 'cacheHit'],
  sqlite: ['latency', 'connections', 'active', 'completed', 'failed', 'qps', 'avgMs', 'slowTotal'],
  clickhouse: ['latency', 'qps', 'active', 'connections', 'slowActive', 'memory', 'parts', 'mutations'],
  kafka: ['latency', 'brokers', 'topics', 'partitions', 'underReplicated', 'offlinePartitions', 'messages'],
  doris: ['latency', 'connections', 'slowActive', 'active'],
  elasticsearch: [
    'latency',
    'clusterStatus',
    'nodes',
    'unassignedShards',
    'jvmHeapUsedPercent',
    'diskUsedPercent',
    'indices',
    'docs',
    'activeShards',
    'relocatingShards',
    'initializingShards',
    'pendingTasks',
    'activeShardsPercent',
    'storeBytes',
    'dataNodes',
  ],
  mongodb: ['latency', 'connections', 'active', 'slowActive', 'qps', 'replicationLag'],
  rabbitmq: [
    'latency',
    'connections',
    'channels',
    'queues',
    'consumers',
    'messagesReady',
    'messagesUnacknowledged',
    'messages',
    'alarms',
  ],
  rocketmq: ['latency', 'brokers', 'topics', 'consumerGroups', 'backlog', 'tps'],
}
export function nameFor(key: string, kind: Kind) {
  if (kind === 'redis' && key === 'slowTotal') return '慢日志条数'
  if (kind === 'redis' && key === 'qps') return '命令速率'
  if (kind === 'sqlite' && key === 'active') return '执行中'
  if (kind === 'sqlite' && key === 'slowTotal') return '慢请求数'
  if (kind === 'sqlite' && key === 'qps') return '请求速率'
  if (kind === 'mysql' && key === 'tps') return '显式事务 TPS'
  if (kind === 'mysql' && key === 'active') return '运行线程'
  if (kind === 'clickhouse' && key === 'qps') return '查询速率'
  if (kind === 'clickhouse' && key === 'connections') return '当前连接'
  if (kind === 'clickhouse' && key === 'active') return '运行中查询'
  if (kind === 'clickhouse' && key === 'slowActive') return '慢查询 ≥5s'
  if (kind === 'clickhouse' && key === 'parts') return '活跃 Parts'
  if (kind === 'clickhouse' && key === 'mutations') return '未完成 Mutation'
  if (kind === 'doris' && key === 'latency') return '查询耗时'
  if (kind === 'doris' && key === 'connections') return '当前连接'
  if (kind === 'doris' && key === 'active') return '运行中查询'
  if (kind === 'doris' && key === 'slowActive') return '慢查询 ≥5s'
  if (kind === 'elasticsearch' && key === 'latency') return '集群探测延迟'
  if (kind === 'mongodb' && key === 'active') return '运行中操作'
  if (kind === 'mongodb' && key === 'slowActive') return '慢操作 ≥5s'
  if (kind === 'mongodb' && key === 'qps') return '操作速率'
  if ((kind === 'mongodb' || kind === 'rabbitmq') && key === 'connections') return '当前连接'
  if (kind === 'rabbitmq' && key === 'messages') return '消息总数'
  if (kind === 'rocketmq' && key === 'topics') return 'Topic 数量'
  if (kind === 'rocketmq' && key === 'tps') return '写入 TPS'
  return metricNames[key]
}
export function metricUnit(key: string, kind?: Kind) {
  if (key === 'latency' || key === 'avgMs') return 'ms'
  if (key === 'qps' || key === 'tps' || (key === 'messages' && kind !== 'rabbitmq')) return '/s'
  if (key === 'oldestTx') return 's'
  if (key === 'replicationLag') return '秒'
  if (key === 'backlog' || key === 'messagesReady' || key === 'messagesUnacknowledged') return '条'
  if (key === 'messages' && kind === 'rabbitmq') return '条'
  if (key === 'memory' || key === 'capacity') return 'MiB'
  if (
    key === 'cacheHit' ||
    key === 'jvmHeapUsedPercent' ||
    key === 'diskUsedPercent' ||
    key === 'activeShardsPercent'
  )
    return '%'
  return ''
}
export function number(n?: number) {
  if (n == null || !Number.isFinite(n) || n < 0) return '—'
  if (n > 0 && n < 0.001) return '<0.001'
  return n.toLocaleString('zh-CN', { maximumFractionDigits: n < 1 ? 3 : 2 })
}
export function valueFor(key: string, n?: number) {
  if (key === 'storeBytes' || key === 'dataBytes') return bytes(n)
  return number((key === 'memory' || key === 'capacity') && n !== undefined ? n / 1048576 : n)
}
export function bytes(n?: number) {
  if (n == null || !Number.isFinite(n) || n < 0) return '—'
  if (n >= 1073741824) return number(n / 1073741824) + ' GiB'
  if (n >= 1048576) return number(n / 1048576) + ' MiB'
  if (n >= 1024) return number(n / 1024) + ' KiB'
  return number(n) + ' B'
}
export function clock(at: string) {
  return new Date(at).toLocaleTimeString('zh-CN', { hour12: false })
}

export interface Chain {
  ids: string[]
  cycle: boolean
  edge: Lock
}

// Walk from each leaf to every visible upstream holder. Cap the number of
// paths as joins can otherwise expand exponentially. Include rootless cycles.
export function chainsFor(locks: Lock[]) {
  const parents = new Map<string, Lock[]>()
  const holders = new Set<string>()
  for (const edge of locks) {
    const same = parents.get(edge.waiting) || []
    if (!same.some((l) => l.blocking === edge.blocking)) same.push(edge)
    parents.set(edge.waiting, same)
    holders.add(edge.blocking)
  }
  const chains: Chain[] = []
  const seen = new Set<string>()
  let capped = false
  const visit = (id: string, path: string[], leaf: Lock) => {
    if (chains.length >= 100) {
      capped = true
      return
    }
    const cycle = path.includes(id)
    seen.add(id)
    const ids = [id, ...path]
    const above = parents.get(id)
    if (cycle || !above?.length) {
      chains.push({ ids, cycle, edge: leaf })
      return
    }
    for (const next of above) {
      visit(next.blocking, ids, leaf)
      if (capped) break
    }
  }
  function start(id: string, edges: Lock[]) {
    seen.add(id)
    for (const edge of edges) visit(edge.blocking, [id], edge)
  }
  for (const [id, edges] of parents) if (!holders.has(id)) start(id, edges)
  for (const [id, edges] of parents) if (!seen.has(id)) start(id, edges)
  return { chains: chains.sort((a, b) => b.edge.seconds - a.edge.seconds), capped }
}
