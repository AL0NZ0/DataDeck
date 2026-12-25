import { useState } from 'react'
import { ArrowRight, Cable, ChartNoAxesColumn, CircleCheck, Info, Rows3 } from 'lucide-react'
import { Kind } from './model'
import { chainsFor, number, Session, Snapshot } from './live'
import { SearchBox } from './ui'

type View = 'sessions' | 'locks' | 'slow'
type Sort = 'avgMs' | 'maxMs' | 'totalMs' | 'calls'

function shape(text: string) {
  return text ? <code>{text}</code> : <span className="live-muted">无可见语句</span>
}
function waitingForLock(wait: string) {
  return /^Lock\s*\//.test(wait) || wait.includes('数据锁')
}
function Empty({ label }: { label: string }) {
  return (
    <div className="live-empty">
      <CircleCheck size={18} />
      {label}
    </div>
  )
}
function SessionTable({
  rows,
  kind,
  showLocks,
}: {
  rows: Session[]
  kind: Kind
  showLocks?: (id: string) => void
}) {
  return (
    <div className="live-overflow">
      <table className="live-sessions">
        <thead>
          <tr>
            <th>{kind === 'postgres' ? 'PID' : kind === 'rabbitmq' ? '连接' : 'ID'}</th>
            <th>状态</th>
            <th>{kind === 'redis' ? '空闲时间' : '持续时间'}</th>
            <th>{kind === 'rabbitmq' ? 'Vhost / 用户' : '等待事件'}</th>
            <th>
              {kind === 'redis'
                ? '最近命令'
                : kind === 'sqlite'
                  ? '请求类型'
                  : kind === 'mongodb'
                    ? '操作摘要'
                    : kind === 'rabbitmq'
                      ? '连接信息'
                      : 'SQL 摘要'}
            </th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={row.id}>
              <td>
                <strong>{kind === 'rabbitmq' ? row.id : '#' + row.id}</strong>
              </td>
              <td>
                <span
                  className={'live-tag ' + (waitingForLock(row.wait) || row.state === '阻塞' ? 'warn' : '')}
                >
                  {row.state}
                </span>
              </td>
              <td data-label={kind === 'redis' ? '空闲' : '持续'}>
                {row.seconds < 0 ? '—' : number(row.seconds) + ' s'}
              </td>
              <td data-label={kind === 'rabbitmq' ? 'Vhost / 用户' : '等待'}>
                {showLocks && waitingForLock(row.wait) ? (
                  <button className="live-link" onClick={() => showLocks(row.id)}>
                    {row.wait}
                    <ArrowRight size={13} />
                  </button>
                ) : (
                  row.wait || '—'
                )}
              </td>
              <td>{shape(row.sql)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
const notes: Record<Kind, Record<View, string>> = {
  mysql: {
    sessions: '当前库活跃连接和相关阻塞会话。持续时间为当前状态时长，Sleep 也可能持锁。',
    locks: '当前库 InnoDB 数据锁。箭头从阻塞方指向等待方，点击连接 ID 可定位会话。',
    slow: '当前库 Performance Schema 按累计平均耗时选出前 20 条摘要。排序和筛选只作用于这批记录。',
  },
  postgres: {
    sessions: '当前库活跃会话及事务内空闲会话。空闲时显示闲置时长和上一条语句。',
    locks: '按 pg_blocking_pids 追溯直接阻塞者。箭头从阻塞方指向等待方，点击 PID 可定位会话。',
    slow: '当前库 pg_stat_statements 按累计平均执行时间选出前 20 条记录。不同角色的同一语句可能分列。',
  },
  sqlite: {
    sessions: '仅展示在工作台执行中的示例请求。SQLite 没有独立的数据库服务进程。',
    locks: 'SQLite 示例库不提供服务端锁链。',
    slow: '服务启动以来，工作台已结束的请求按语句类别汇总，包含失败请求。',
  },
  redis: {
    sessions: '普通客户端按阻塞优先展示。空闲时间来自 CLIENT LIST 的 idle，命令不含参数。',
    locks: 'Redis 不提供 SQL 锁链。',
    slow: '按 INFO commandstats 的平均 CPU 耗时选出前 20 类命令，排除常用监控命令。此处不读取慢日志原文。',
  },
  clickhouse: {
    sessions: '运行中查询来自 system.processes，展示当前查询状态、持续时间和 SQL 摘要。',
    locks: 'ClickHouse 不提供传统行锁等待信息。',
    slow: 'ClickHouse 未聚合历史慢 SQL，请在运行中查询查看耗时。',
  },
  kafka: {
    sessions: 'Kafka 不提供会话列表，集群状态请查看 Broker、主题与分区指标。',
    locks: 'Kafka 不提供锁阻塞链。',
    slow: 'Kafka 不聚合语句耗时，请结合消息写入速率和分区指标查看集群状态。',
  },
  doris: {
    sessions: '会话列表来自 SHOW FULL PROCESSLIST，仅展示当前 FE、当前用户权限范围内的连接。',
    locks: 'SelectDB / Doris 不提供锁阻塞链。',
    slow: '运行 ≥ 5 秒的慢查询（当前 FE、当前用户权限范围），未聚合历史 SQL 耗时。',
  },
  elasticsearch: {
    sessions: 'Elasticsearch 不提供会话列表，集群状态请查看集群健康、节点与分片指标。',
    locks: 'Elasticsearch 不提供锁阻塞链。',
    slow: 'Elasticsearch 不聚合语句耗时，也不采集慢查询表。',
  },
  mongodb: {
    sessions: '活跃操作来自当前节点的 currentOp 输出，展示操作 ID、状态、持续时长与命令摘要。',
    locks: 'MongoDB 不提供 SQL 锁阻塞链。',
    slow: '慢操作按 currentOp 中运行 ≥ 5 秒的操作展示，仅代表当前采样时刻。',
  },
  rabbitmq: {
    sessions: '连接列表来自 RabbitMQ Management HTTP API，展示连接名称、状态与持续时长。',
    locks: 'RabbitMQ 不提供 SQL 锁阻塞链。',
    slow: 'RabbitMQ 管理接口不提供语句级慢查询。',
  },
  rocketmq: {
    sessions: 'RocketMQ 不提供会话列表，请查看 Broker、Topic 与消费组指标。',
    locks: 'RocketMQ 不提供锁阻塞链。',
    slow: 'RocketMQ 不聚合语句耗时。',
  },
}
function sessionMatches(row: Session, q: string) {
  if (/^#\d+$/.test(q)) return '#' + row.id === q
  return ['#' + row.id, row.state, row.wait, row.sql].join(' ').toLowerCase().includes(q)
}
export function LiveDetails({
  kind,
  data,
  locksFirst,
}: {
  kind: Kind
  data: Snapshot
  locksFirst?: boolean
}) {
  const relational = kind === 'mysql' || kind === 'postgres'
  const kafka = kind === 'kafka'
  const [tab, setTab] = useState<View>(
    locksFirst ? 'locks' : kind === 'sqlite' || kafka ? 'slow' : 'sessions',
  )
  const [search, setSearch] = useState('')
  const [sort, setSort] = useState<Sort>('avgMs')
  const [threshold, setThreshold] = useState(0)
  const { chains, capped } = chainsFor(data.locks)
  const byId = new Map(data.sessions.map((v) => [v.id, v]))
  const views: [View, string, typeof Rows3, number][] = [
    [
      'sessions',
      kind === 'redis'
        ? '客户端'
        : kind === 'sqlite'
          ? '正在执行'
          : kind === 'clickhouse'
            ? '运行中查询'
            : kind === 'mongodb'
              ? '活跃操作'
              : kind === 'rabbitmq'
                ? '连接'
                : '会话列表',
      Rows3,
      data.sessions.length,
    ],
    ['locks', '锁阻塞链', Cable, chains.length],
    [
      'slow',
      relational
        ? '慢 SQL'
        : kind === 'redis'
          ? '命令耗时'
          : kind === 'mongodb'
            ? '慢操作 ≥5s'
            : kind === 'rabbitmq'
              ? '慢操作'
              : kind === 'clickhouse' || kind === 'doris'
                ? '查询耗时'
                : '请求耗时',
      ChartNoAxesColumn,
      data.slow.length,
    ],
  ]
  function change(v: View, q = '') {
    setTab(v)
    setSearch(q)
  }
  const query = search.trim().toLowerCase()
  const sessions = data.sessions.filter((v) => sessionMatches(v, query))
  const visibleChains = chains.filter(
    (chain) =>
      chain.ids.some((id) => {
        const row = byId.get(id)
        return row ? sessionMatches(row, query) : ('#' + id).includes(query)
      }) || chain.edge.resource.toLowerCase().includes(query),
  )
  const stats = data.slow
    .filter((v) => v.sql.toLowerCase().includes(query) && v.avgMs >= threshold)
    .sort((a, b) => b[sort] - a[sort])
  const running = sessions.filter(
    (s) =>
      s.seconds >= 5 &&
      (kind === 'postgres'
        ? s.state === 'active'
        : kind === 'mysql'
          ? ['query', 'execute'].includes(s.state.toLowerCase())
          : false),
  )
  const issue = data.issues[tab] || data.issues.connection
  return (
    <section className="sync-card live-details">
      <div className="live-detail-head">
        <div className="live-tabs">
          {views.map(([id, title, Icon, count]) =>
            id === 'locks' && !relational ? null : id === 'sessions' && kafka ? null : (
              <button key={id} aria-pressed={tab === id} aria-label={title} onClick={() => change(id)}>
                <Icon size={16} />
                {title}
                <span>{(data.issues[id] || data.issues.connection) && !count ? '—' : count}</span>
              </button>
            ),
          )}
        </div>
        <SearchBox
          label={
            kind === 'mongodb'
              ? '筛选操作或命令'
              : kind === 'rabbitmq'
                ? '筛选连接'
                : kafka
                  ? '筛选管理命令'
                  : '筛选会话或 SQL'
          }
          value={search}
          change={setSearch}
        />
      </div>
      <div className="live-detail-info">
        <span>{notes[kind][tab]}</span>
        {tab === 'slow' && (
          <div className="live-selects">
            <select
              aria-label="平均耗时下限"
              value={threshold}
              onChange={(e) => setThreshold(Number(e.target.value))}
            >
              <option value={0}>全部耗时</option>
              {[1, 10, 100, 1000].map((n) => (
                <option key={n} value={n}>
                  平均 ≥ {n} ms
                </option>
              ))}
            </select>
            <select aria-label="耗时排序" value={sort} onChange={(e) => setSort(e.target.value as Sort)}>
              <option value="avgMs">平均耗时 ↓</option>
              <option value="totalMs">总耗时 ↓</option>
              {kind !== 'redis' && <option value="maxMs">最大耗时 ↓</option>}
              <option value="calls">调用次数 ↓</option>
            </select>
          </div>
        )}
      </div>
      {data.issues[tab] && (
        <div className="live-message">
          <Info size={15} />
          {data.issues[tab]}
        </div>
      )}
      {tab === 'sessions' &&
        (sessions.length ? (
          <SessionTable
            rows={sessions}
            kind={kind}
            showLocks={relational ? (id) => change('locks', '#' + id) : undefined}
          />
        ) : !issue || query ? (
          <Empty
            label={
              query
                ? '没有匹配的会话'
                : kind === 'redis'
                  ? '暂无普通客户端'
                  : kind === 'clickhouse'
                    ? '当前没有运行中的查询'
                    : kind === 'doris'
                      ? '当前没有会话'
                      : kind === 'mongodb'
                        ? '当前没有活跃操作'
                        : kind === 'rabbitmq'
                          ? '当前没有连接'
                          : '当前没有执行中的请求'
            }
          />
        ) : null)}
      {tab === 'locks' && (
        <>
          {capped && <div className="live-message">阻塞路径过多，仅显示前 100 条。</div>}
          {!visibleChains.length && (!issue || query) && (
            <Empty label={query ? '没有匹配的阻塞链' : '本次采样未发现阻塞链'} />
          )}
          {visibleChains.map(({ ids, cycle }, index) => (
            <div className="live-chain" key={index}>
              <div className="live-chain-path">
                <span className={'live-tag ' + (cycle ? 'warn' : '')}>{cycle ? '循环依赖' : '上游阻塞'}</span>
                {ids.map((id, i) => (
                  <span key={i} className="live-hop">
                    {!!i && <ArrowRight size={16} />}
                    <button
                      className="live-link"
                      onClick={() => change('sessions', '#' + id)}
                      disabled={!byId.has(id)}
                    >
                      #{id}
                    </button>
                  </span>
                ))}
              </div>
              {ids.map((id, i) => {
                const edge = i ? data.locks.find((l) => l.waiting === id && l.blocking === ids[i - 1]) : null
                const session = byId.get(id)
                return (
                  <div className="live-hop-detail" key={i}>
                    <strong>#{id}</strong>
                    <span>
                      {edge
                        ? '等待 ' +
                          (edge.seconds < 0 ? '时长未知' : number(edge.seconds) + ' s') +
                          ' · ' +
                          (edge.resource || '锁')
                        : session?.state || '状态未知'}
                    </span>
                    {session ? shape(session.sql) : <span className="live-muted">本轮未取得该会话详情</span>}
                  </div>
                )
              })}
            </div>
          ))}
        </>
      )}
      {tab === 'slow' && (
        <>
          {relational && (
            <div className="live-running">
              <strong>{kind === 'mysql' ? '当前查询状态 ≥ 5 秒' : '当前执行 ≥ 5 秒'}</strong>
              {running.length ? (
                <SessionTable rows={running} kind={kind} />
              ) : (
                <span>
                  {data.issues.sessions || data.issues.connection
                    ? '会话明细不完整'
                    : query
                      ? '当前筛选无匹配'
                      : '当前采样未发现'}
                </span>
              )}
            </div>
          )}
          {stats.length ? (
            <div className="live-overflow">
              <table className="live-statements">
                <thead>
                  <tr>
                    <th>
                      {kind === 'redis'
                        ? '命令'
                        : kind === 'sqlite'
                          ? '语句类别'
                          : kind === 'kafka'
                            ? '管理命令'
                            : kind === 'mongodb' || kind === 'rabbitmq'
                              ? '操作摘要'
                              : 'SQL 摘要'}
                    </th>
                    <th>调用次数</th>
                    <th>平均耗时</th>
                    {kind !== 'redis' && <th>最大耗时</th>}
                    <th>总耗时</th>
                  </tr>
                </thead>
                <tbody>
                  {stats.map((v, i) => (
                    <tr key={i}>
                      <td>{shape(v.sql)}</td>
                      <td data-label="调用次数">{number(v.calls)}</td>
                      <td data-label="平均耗时">
                        <strong>{number(v.avgMs)} ms</strong>
                      </td>
                      {kind !== 'redis' && <td data-label="最大耗时">{number(v.maxMs)} ms</td>}
                      <td data-label="总耗时">{number(v.totalMs)} ms</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : !issue || data.slow.length ? (
            <Empty
              label={
                threshold || query
                  ? '没有匹配的耗时记录'
                  : kind === 'doris'
                    ? '暂无查询耗时记录'
                    : kind === 'rabbitmq'
                      ? 'RabbitMQ 管理接口不提供语句级慢查询'
                      : kind === 'mongodb'
                        ? '当前没有慢操作（≥5s）'
                        : kind === 'rocketmq'
                          ? 'RocketMQ 不提供耗时聚合数据'
                          : '暂无耗时统计'
              }
            />
          ) : null}
        </>
      )}
    </section>
  )
}
