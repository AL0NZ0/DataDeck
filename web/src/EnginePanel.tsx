import { KafkaTopic, type TopicDraft } from './KafkaTopic'
import { MongoBrowser } from './MongoBrowser'
import { ESLogs } from './ESLogs'
import { EngineTable } from './EngineTable'
import { useEffect, useState, type ReactNode } from 'react'
import { ArrowLeft, RefreshCw } from 'lucide-react'
import { api, type Source, type Kind, type Value, type Result } from './model'
import './engine.css'

type View = { id: string; label: string; hint: string; command?: string }
const views: Partial<Record<Kind, View[]>> = {
  kafka: [
    {
      id: 'topics',
      label: 'Topic 管理',
      command: 'TOPICS',
      hint: '按主题查看分区、副本和配置，管理操作需要预览并输入连接名确认。',
    },
    {
      id: 'groups',
      label: '消费组',
      command: 'GROUPS',
      hint: '按消费组查看已提交位点、末端偏移和 Lag。不会加入消费组。',
    },
  ],
  rabbitmq: [
    {
      id: 'queues',
      label: '队列积压',
      command: 'LIST QUEUES',
      hint: '列出当前账号可见队列，重点看就绪消息、未确认消息与消费者数。',
    },
    {
      id: 'exchanges',
      label: '交换机',
      command: 'LIST EXCHANGES',
      hint: '浏览账号可见的交换机和类型，可按 vhost 精确筛选。',
    },
    {
      id: 'bindings',
      label: '绑定关系',
      command: 'LIST BINDINGS',
      hint: '按 vhost 和源交换机精确查询，最多返回 500 条绑定。空来源表示默认交换机。',
    },
  ],
  rocketmq: [
    {
      id: 'groups',
      label: '消费组',
      command: 'GROUPS',
      hint: '按消费组查看各 Broker 和 Topic 的消费进度。部分响应请核对 note 列。',
    },
    {
      id: 'topics',
      label: 'Topic 与死信',
      command: 'TOPICS',
      hint: '按 %DLQ% 筛选死信队列，消息量按可用位点范围估算。',
    },
  ],
  clickhouse: [
    {
      id: 'slow',
      label: '慢查询排行',
      hint: '本节点当前库近一小时已刷入 query_log 的初始查询，耗时至少 5 秒，按查询指纹聚合、总耗时排序。',
    },
    {
      id: 'merges',
      label: 'Merge 积压',
      hint: '当前库各表正在执行的合并与本节点副本队列中等待的 MERGE_PARTS。',
    },
    {
      id: 'mutations',
      label: 'Mutation 异常',
      hint: '优先显示当前库有失败记录的任务，包含未完成的 Mutation。',
    },
    { id: 'capacity', label: '表容量', hint: '当前库本节点活跃 Parts 使用的磁盘字节，按占用从高到低排列。' },
  ],
  doris: [
    { id: 'frontends', label: 'FE 健康', hint: '当前 FE 看到的前端节点，不返回节点地址和原始异常文本。' },
    { id: 'backends', label: 'BE 健康', hint: '当前 FE 看到的后端节点及存活状态。' },
    { id: 'tablets', label: 'Tablet 健康', hint: '按库汇总 Tablet 状态，排除集群总计。' },
    { id: 'loads', label: '导入任务', hint: '当前库的导入任务，按创建时间倒序排列。' },
  ],
  elasticsearch: [
    { id: 'nodes', label: '节点用量', hint: '按节点检查磁盘和 JVM 堆占用。创建告警可用节点名或节点 ID。' },
    { id: 'shards', label: '异常分片', hint: '查看非正常分片及未分配原因，不修改分片分配。' },
    { id: 'capacity', label: '索引容量', hint: '按存储空间排序，容量列以字节计。' },
  ],
  mongodb: [
    { id: 'replica', label: '副本集健康', hint: '查看副本角色、成员健康及复制延迟，单机不提供副本集信息。' },
    { id: 'slow', label: '慢操作', hint: '当前库运行至少 5 秒的操作摘要，只看当前活动，不打开 profiling。' },
    {
      id: 'indexes',
      label: '索引使用',
      hint: '当前库前 20 个普通集合的 $indexStats，最多 200 行。计数从各索引统计起始时间算起。',
    },
    { id: 'documents', label: '集合与文档', hint: '选择集合后查看文档和索引。所有查询均为只读。' },
  ],
}
type RabbitScope = { vhost: string; exchange?: string }

function rabbitCommand(command: string, { vhost, exchange }: RabbitScope) {
  if (!vhost && exchange === undefined) return command
  return (
    command + ' ' + JSON.stringify(vhost) + (exchange === undefined ? '' : ' ' + JSON.stringify(exchange))
  )
}

function RabbitFilter({
  bindings,
  scope,
  apply,
}: {
  bindings: boolean
  scope: RabbitScope
  apply: (next: RabbitScope) => void
}) {
  const [mode, select] = useState(
    !bindings || scope.exchange === undefined ? 'all' : scope.exchange === '' ? 'default' : 'named',
  )
  return (
    <form
      className="engine-actions"
      onSubmit={(e) => {
        e.preventDefault()
        const fields = new FormData(e.currentTarget)
        apply({
          vhost: String(fields.get('vhost')),
          exchange: mode === 'named' ? String(fields.get('exchange')) : mode === 'default' ? '' : undefined,
        })
      }}
    >
      <input
        aria-label="限定 vhost"
        name="vhost"
        defaultValue={scope.vhost}
        maxLength={255}
        required={mode !== 'all'}
        placeholder={mode === 'all' ? '全部可见 vhost' : '输入 vhost，如 /'}
      />
      {bindings && (
        <select aria-label="源交换机范围" value={mode} onChange={(e) => select(e.target.value)}>
          <option value="all">全部交换机</option>
          <option value="named">指定交换机</option>
          <option value="default">默认交换机</option>
        </select>
      )}
      {mode === 'named' && (
        <input
          aria-label="源交换机名称"
          name="exchange"
          required
          defaultValue={scope.exchange}
          maxLength={255}
          placeholder="输入完整交换机名"
        />
      )}
      <button className="outline" type="submit">
        {bindings ? '查询绑定' : '按 vhost 查询'}
      </button>
      {scope.vhost && (
        <button className="outline" type="button" onClick={() => apply({ vhost: '' })}>
          清除范围
        </button>
      )}
    </form>
  )
}

type Props = { src: Source; openCommand: (src: Source, command: string) => void }
export default function EnginePanel({ src, openCommand }: Props) {
  const tabs = views[src.kind] ?? []
  const [tab, setTab] = useState(tabs[0])
  const [detail, show] = useState<View>()
  const [reload, refresh] = useState(0)
  const [draft, manage] = useState<TopicDraft>()
  const [message, notify] = useState('')
  const [scope, setScope] = useState<RabbitScope>({ vhost: '' })
  const writable = src.kind === 'kafka' && src.writable && src.environment !== 'prod'
  if (!tab) return null
  const view =
    detail ??
    (src.kind === 'rabbitmq' && tab.command
      ? {
          ...tab,
          command: rabbitCommand(tab.command, tab.id === 'bindings' ? scope : { vhost: scope.vhost }),
        }
      : tab)
  const objectTable =
    ['topics', 'groups', 'queues', 'exchanges'].includes(view.id) ||
    (src.kind === 'elasticsearch' && view.id === 'capacity')
  const tableKey = JSON.stringify([src.id, view.id, view.command, view.label, reload])

  function drill(id: string, label: string, command: string, hint: string) {
    show({ id, label, command, hint })
  }
  function actions(row: Value[]) {
    const name = String(row[0])
    if (src.kind === 'elasticsearch' && view.id === 'capacity')
      return (
        <>
          <button onClick={() => drill('mapping', name, 'MAPPING ' + name, '查看字段类型及嵌套映射。')}>
            Mapping
          </button>
          <button
            onClick={() =>
              show({ id: 'logs', label: name, hint: '选择时间窗口和查询条件，以浏览器本地时间输入。' })
            }
          >
            日志
          </button>
        </>
      )
    if (view.id === 'exchanges')
      return (
        <button
          onClick={() =>
            show({
              id: 'bindings',
              label: row[1] + ' · ' + (name || '默认交换机'),
              command: rabbitCommand('LIST BINDINGS', { vhost: String(row[1]), exchange: name }),
              hint: '只显示该 vhost 下从此交换机发出的绑定，最多返回 500 条。',
            })
          }
        >
          查看绑定
        </button>
      )
    if (src.kind === 'kafka' && view.id === 'topics')
      return (
        <>
          <button
            onClick={() =>
              drill('partitions', name, 'DESCRIBE ' + name, '按分区查看 Leader、ISR 和偏移信息。')
            }
          >
            分区
          </button>
          <button
            onClick={() => drill('configs', name, 'CONFIGS TOPIC ' + name, '当前 Topic 的配置和来源。')}
          >
            配置
          </button>
          <button
            onClick={() =>
              drill(
                'messages',
                name,
                'MESSAGES ' + name + ' LIMIT 20',
                '最近 20 条消息样本，只读，不提交消费位点。',
              )
            }
          >
            消息
          </button>
          {writable && !name.startsWith('__') && row[3] !== true && row[3] !== '是' && (
            <button
              onClick={() => {
                notify('')
                manage({ name, partitions: Number(row[1]) })
              }}
            >
              管理
            </button>
          )}
        </>
      )
    if (view.id === 'groups')
      return (
        <button
          onClick={() =>
            drill(
              'lag',
              name,
              'LAG ' + (src.kind === 'kafka' ? JSON.stringify(name) : name),
              '按 Topic 和分区或 Broker 查看积压。没有有效位点的数据不能作为恢复依据。',
            )
          }
        >
          消费进度
        </button>
      )
    if (src.kind === 'rocketmq' && view.id === 'topics')
      return (
        <button
          onClick={() => drill('topic', name, 'TOPIC ' + name, '显示各 Broker 中可用的队列和位点统计。')}
        >
          详情
        </button>
      )
    if (src.kind === 'rabbitmq' && view.id === 'queues')
      return (
        <button
          onClick={() =>
            drill(
              'queue',
              name,
              'SHOW QUEUE ' + JSON.stringify(row[1]) + ' ' + JSON.stringify(name),
              '当前队列的管理接口统计，不读取消息正文。',
            )
          }
        >
          队列详情
        </button>
      )
    return null
  }
  return (
    <section className="engine-panel sync-card">
      <div className="engine-toolbar">
        <div className="engine-tabs">
          {tabs.map((item) => (
            <button
              key={item.id}
              aria-pressed={tab.id === item.id}
              onClick={() => {
                setTab(item)
                notify('')
                show(undefined)
              }}
            >
              {item.label}
            </button>
          ))}
        </div>
        <div className="engine-actions">
          {view.id === 'topics' && writable && (
            <button
              className="primary"
              onClick={() => {
                notify('')
                manage({ name: '', partitions: 0 })
              }}
            >
              新建 Topic
            </button>
          )}
          {view.command && (
            <button className="outline" onClick={() => openCommand(src, view.command!)}>
              转到命令行
            </button>
          )}
          <button className="outline" onClick={() => refresh((v) => v + 1)}>
            <RefreshCw size={14} />
            刷新数据
          </button>
        </div>
      </div>
      {message && (
        <p className="engine-notice" role="status">
          {message}
        </p>
      )}
      {draft && (
        <KafkaTopic
          src={src}
          topic={draft}
          close={() => manage(undefined)}
          done={(msg) => {
            manage(undefined)
            notify(msg)
            refresh((v) => v + 1)
          }}
        />
      )}
      {src.kind === 'rabbitmq' && !detail && (
        <RabbitFilter
          key={JSON.stringify([tab.id, scope])}
          bindings={tab.id === 'bindings'}
          scope={scope}
          apply={(next) => {
            setScope(next)
            refresh((v) => v + 1)
          }}
        />
      )}
      {detail && (
        <div className="engine-selection">
          <button className="outline" onClick={() => show(undefined)}>
            <ArrowLeft size={14} />
            返回{tab.label}
          </button>
          <strong>{detail.label}</strong>
        </div>
      )}
      <p className="engine-hint">{view.hint}</p>
      {view.id === 'documents' ? (
        <MongoBrowser key={tableKey} src={src} />
      ) : view.id === 'logs' ? (
        <ESLogs key={tableKey} src={src} index={view.label} />
      ) : (
        <EngineResult key={tableKey} src={src} view={view} actions={objectTable ? actions : undefined} />
      )}
    </section>
  )
}

export function EngineResult({
  src,
  view,
  actions,
}: {
  src: Source
  view: View
  actions?: (row: Value[]) => ReactNode
}) {
  const [data, set] = useState<Result>()
  const [error, fail] = useState('')
  useEffect(() => {
    const ctrl = new AbortController()
    const req = view.command
      ? api<Result>('query', { source: src.id, text: view.command, timeout: 10, limit: 500 }, ctrl.signal)
      : api<Result>('diagnostics/' + encodeURIComponent(src.id) + '/' + view.id, undefined, ctrl.signal)
    req
      .then((res) => {
        if (!ctrl.signal.aborted) set(res)
      })
      .catch((err) => {
        if (!ctrl.signal.aborted) fail(err.message)
      })
    return () => ctrl.abort()
  }, [src.id, view.id, view.command])
  if (error)
    return (
      <p role="alert" className="query-error">
        {error}
      </p>
    )
  if (!data)
    return (
      <div className="engine-empty" role="status">
        正在读取{view.label}…
      </div>
    )
  return <EngineTable data={data} actions={actions} />
}
