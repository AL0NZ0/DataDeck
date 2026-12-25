import { useEffect, useRef, useState } from 'react'
import {
  ChevronDown,
  ChevronRight,
  ChevronsDownUp,
  Columns3,
  Download,
  Eye,
  Folder,
  FolderOpen,
  Plus,
  RefreshCw,
  Table2,
  Terminal,
} from 'lucide-react'
import {
  engines,
  Kind,
  quickElasticsearch,
  quickKafka,
  quickMongodb,
  quickRabbitmq,
  quickRedis,
  quickRocketmq,
  Schema,
  Source,
  Tab,
  Table,
  tableLabel,
} from './model'
import { DbIcon, SearchBox } from './ui'

interface Props {
  sources: Source[]
  schemas: Record<string, Schema>
  tab: Tab
  visible: boolean
  onRefresh: (id: string) => void
  onPreview: (s: Source, t: Table) => void
  onInsert: (v: string, kind: Kind) => void
  onExport: (s: Source, t: Table) => void
  onCreate: () => void
  onRedis: (src: Source, cmd: string) => void
}
export function Explorer({
  sources,
  schemas,
  tab,
  onRefresh,
  onPreview,
  onInsert,
  onCreate,
  onRedis,
  onExport,
  visible,
}: Props) {
  const [search, setSearch] = useState('')
  const [open, setOpen] = useState<Record<string, boolean>>({ shop_demo: true, 'shop_demo:tables': true })
  const input = useRef<HTMLInputElement>(null)
  const term = search.trim().toLowerCase()
  const matches = (s: string) => s.toLowerCase().includes(term)
  useEffect(() => {
    setOpen((old) => ({ ...old, [tab.source]: true, [tab.source + ':tables']: true }))
    onRefresh(tab.source)
  }, [tab.source])
  useEffect(() => {
    if (term) sources.forEach((s) => onRefresh(s.id))
  }, [!!term, sources])
  useEffect(() => {
    const focus = (e: KeyboardEvent) => {
      if (
        visible &&
        e.key === '/' &&
        !document.querySelector('dialog[open]') &&
        !(e.target as HTMLElement).closest('input,textarea,select,[contenteditable]')
      ) {
        e.preventDefault()
        input.current?.focus()
      }
    }
    document.addEventListener('keydown', focus)
    return () => document.removeEventListener('keydown', focus)
  }, [visible])
  const toggle = (key: string) => setOpen((old) => ({ ...old, [key]: !old[key] }))
  const Arrow = ({ active }: { active: boolean }) =>
    active ? <ChevronDown className="tree-arrow" /> : <ChevronRight className="tree-arrow" />
  const groups = sources.map((s) => {
    const state = schemas[s.id]
    const all = matches(s.name)
    const tables = (state?.tables || []).filter(
      (t) => all || matches(tableLabel(t)) || t.fields.some((f) => matches(f.name)),
    )
    const commands =
      s.kind === 'redis'
        ? quickRedis.filter((c) => all || matches(c))
        : s.kind === 'kafka'
          ? quickKafka.filter((c) => all || matches(c))
          : s.kind === 'elasticsearch'
            ? quickElasticsearch.filter((c) => all || matches(c))
            : s.kind === 'mongodb'
              ? quickMongodb.filter((c) => all || matches(c))
              : s.kind === 'rabbitmq'
                ? quickRabbitmq.filter((c) => all || matches(c))
                : s.kind === 'rocketmq'
                  ? quickRocketmq.filter((c) => all || matches(c))
                  : []
    if (term && !all && !tables.length && !commands.length) return null
    const expanded = !!term || open[s.id]
    return (
      <div className="db-group" key={s.id}>
        <button
          className="tree-row db-row"
          aria-expanded={!!expanded}
          onClick={() => {
            toggle(s.id)
            onRefresh(s.id)
          }}
        >
          <Arrow active={expanded} />
          <span className="source-symbol">
            <DbIcon kind={s.kind} size={18} />
            <i className={state?.error ? 'dot error' : 'dot'} />
          </span>
          <b className="ellipsis">{s.name}</b>
          <span className="kind">{engines[s.kind]}</span>
        </button>
        {expanded && (
          <div className="branch">
            {s.kind === 'redis' ? (
              commands.map((cmd) => (
                <button className="tree-row command" key={cmd} onClick={() => onRedis(s, cmd)}>
                  <Terminal size={15} />
                  {cmd}
                </button>
              ))
            ) : s.kind === 'kafka' ? (
              <>
                {commands.map((cmd) => (
                  <button className="tree-row command" key={'cmd:' + cmd} onClick={() => onRedis(s, cmd)}>
                    <Terminal size={15} />
                    {cmd}
                  </button>
                ))}
                {state?.error ? (
                  <div className="schema-state error">{state.error}</div>
                ) : state?.loading || !state?.tables ? (
                  <div className="schema-state">正在读取主题…</div>
                ) : !tables.length ? (
                  term && !all ? null : (
                    <div className="schema-state">未找到主题</div>
                  )
                ) : (
                  tables.map((t) => {
                    const name = tableLabel(t),
                      command = 'MESSAGES ' + name + ' LIMIT 10'
                    return (
                      <button
                        className="tree-row command"
                        key={'topic:' + name}
                        title={'抽样 ' + name + ' 最近 10 条消息'}
                        onClick={() => onRedis(s, command)}
                      >
                        <Terminal size={15} />
                        <span className="ellipsis">{name}</span>
                      </button>
                    )
                  })
                )}
              </>
            ) : s.kind === 'elasticsearch' ? (
              <>
                {commands.map((cmd) => (
                  <button className="tree-row command" key={'cmd:' + cmd} onClick={() => onRedis(s, cmd)}>
                    <Terminal size={15} />
                    {cmd}
                  </button>
                ))}
                {state?.error ? (
                  <div className="schema-state error">{state.error}</div>
                ) : state?.loading || !state?.tables ? (
                  <div className="schema-state">正在读取索引…</div>
                ) : !tables.length ? (
                  term && !all ? null : (
                    <div className="schema-state">未找到索引</div>
                  )
                ) : (
                  tables.map((t) => {
                    const name = tableLabel(t),
                      full = s.id + ':index:' + name,
                      selected = tab.source === s.id && tab.table === name
                    const fields = open[full] || (!!term && !all && !matches(name))
                    return (
                      <div className="table-wrap" key={full}>
                        <div className={'tree-row table-row' + (selected ? ' selected' : '')}>
                          <button
                            className="reveal"
                            title={(fields ? '收起' : '展开') + name + ' 字段'}
                            aria-expanded={!!fields}
                            onClick={() => toggle(full)}
                          >
                            <Arrow active={fields} />
                          </button>
                          <button
                            className="table-name"
                            title={'抽样查看 ' + name + ' 文档'}
                            onClick={() => onPreview(s, t)}
                          >
                            <Table2 size={16} />
                            <span className="ellipsis">{name}</span>
                          </button>
                        </div>
                        {fields &&
                          t.fields.map((f) => (
                            <button
                              className="tree-row field"
                              key={f.name}
                              title={'复制字段名 ' + f.name}
                              onClick={() => onInsert(f.name, s.kind)}
                            >
                              <Columns3 size={13} />
                              <span className="ellipsis">{f.name}</span>
                              <small className="ellipsis">{f.type}</small>
                            </button>
                          ))}
                      </div>
                    )
                  })
                )}
              </>
            ) : s.kind === 'mongodb' ? (
              <>
                {commands.map((cmd) => (
                  <button className="tree-row command" key={'cmd:' + cmd} onClick={() => onRedis(s, cmd)}>
                    <Terminal size={15} />
                    {cmd}
                  </button>
                ))}
                {state?.error ? (
                  <div className="schema-state error">{state.error}</div>
                ) : state?.loading || !state?.tables ? (
                  <div className="schema-state">正在读取集合…</div>
                ) : !tables.length ? (
                  term && !all ? null : (
                    <div className="schema-state">未找到集合</div>
                  )
                ) : (
                  tables.map((t) => {
                    const name = t.name,
                      full = s.id + ':collection:' + name,
                      selected = tab.source === s.id && tab.table === name
                    const fields = open[full] || (!!term && !all && !matches(name))
                    return (
                      <div className="table-wrap" key={full}>
                        <div className={'tree-row table-row' + (selected ? ' selected' : '')}>
                          <button
                            className="reveal"
                            title={(fields ? '收起' : '展开') + name + ' 字段'}
                            aria-expanded={!!fields}
                            onClick={() => toggle(full)}
                          >
                            <Arrow active={fields} />
                          </button>
                          <button
                            className="table-name"
                            title={'预览 ' + name + ' 前 100 条文档'}
                            onClick={() => onPreview(s, t)}
                          >
                            <Table2 size={16} />
                            <span className="ellipsis">{name}</span>
                          </button>
                        </div>
                        {fields &&
                          t.fields.map((f) => (
                            <button
                              className="tree-row field"
                              key={f.name}
                              title={'插入字段名 ' + f.name}
                              onClick={() => onInsert(f.name, s.kind)}
                            >
                              <Columns3 size={13} />
                              <span className="ellipsis">{f.name}</span>
                              <small className="ellipsis">{f.type}</small>
                            </button>
                          ))}
                      </div>
                    )
                  })
                )}
              </>
            ) : s.kind === 'rabbitmq' ? (
              <>
                {commands.map((cmd) => (
                  <button className="tree-row command" key={'cmd:' + cmd} onClick={() => onRedis(s, cmd)}>
                    <Terminal size={15} />
                    {cmd}
                  </button>
                ))}
                {state?.error ? (
                  <div className="schema-state error">{state.error}</div>
                ) : state?.loading || !state?.tables ? (
                  <div className="schema-state">正在读取队列…</div>
                ) : !tables.length ? (
                  term && !all ? null : (
                    <div className="schema-state">未找到队列</div>
                  )
                ) : (
                  tables.map((t) => {
                    const name = t.name,
                      vhost = t.namespace || '/'
                    // 后端约定 `QUEUE /orders` 表示 vhost=/、队列 orders；显式 vhost 形如 prod/orders。
                    const command = 'QUEUE ' + (vhost === '/' ? '/' : vhost + '/') + name
                    return (
                      <button
                        className={
                          'tree-row command' + (tab.source === s.id && tab.table === name ? ' selected' : '')
                        }
                        key={s.id + ':queue:' + vhost + '/' + name}
                        title={'查看队列 ' + vhost + '/' + name}
                        onClick={() => onRedis(s, command)}
                      >
                        <Terminal size={15} />
                        <span className="ellipsis">{name}</span>
                        {vhost !== '/' && <small className="ellipsis">{vhost}</small>}
                      </button>
                    )
                  })
                )}
              </>
            ) : s.kind === 'rocketmq' ? (
              <>
                {commands.map((cmd) => (
                  <button className="tree-row command" key={'cmd:' + cmd} onClick={() => onRedis(s, cmd)}>
                    <Terminal size={15} />
                    {cmd}
                  </button>
                ))}
                {state?.error ? (
                  <div className="schema-state error">{state.error}</div>
                ) : state?.loading || !state?.tables ? (
                  <div className="schema-state">正在读取主题…</div>
                ) : !tables.length ? (
                  term && !all ? null : (
                    <div className="schema-state">未找到主题</div>
                  )
                ) : (
                  tables.map((t) => {
                    const name = t.name
                    return (
                      <button
                        className={
                          'tree-row command' + (tab.source === s.id && tab.table === name ? ' selected' : '')
                        }
                        key={'topic:' + name}
                        title={'查看 Topic ' + name}
                        onClick={() => onRedis(s, 'TOPIC ' + name)}
                      >
                        <Terminal size={15} />
                        <span className="ellipsis">{name}</span>
                      </button>
                    )
                  })
                )}
              </>
            ) : state?.error ? (
              <div className="schema-state error">{state.error}</div>
            ) : state?.loading || !state?.tables ? (
              <div className="schema-state">正在读取结构…</div>
            ) : !tables.length ? (
              <div className="schema-state">未找到表或视图</div>
            ) : (
              [false, true].map((view) => {
                const items = tables.filter((t) => t.view === view)
                const key = s.id + (view ? ':views' : ':tables'),
                  show = !!term || open[key]
                if (term && !items.length) return null
                const Icon = show ? FolderOpen : Folder
                return (
                  <div key={key}>
                    <button className="tree-row folder" onClick={() => toggle(key)} aria-expanded={!!show}>
                      <Arrow active={show} />
                      <Icon size={17} />
                      {view ? '视图' : '表'}
                      <span className="count">{items.length}</span>
                    </button>
                    {show &&
                      items.map((t) => {
                        const name = tableLabel(t),
                          full = key + ':' + name,
                          selected = tab.source === s.id && tab.table === name
                        const fields = open[full] || (!!term && !all && !matches(name))
                        const Icon = view ? Eye : Table2
                        return (
                          <div className="table-wrap" key={full}>
                            <div className={'tree-row table-row' + (selected ? ' selected' : '')}>
                              <button
                                className="reveal"
                                title={(fields ? '收起' : '展开') + name + ' 字段'}
                                aria-expanded={!!fields}
                                onClick={() => toggle(full)}
                              >
                                <Arrow active={fields} />
                              </button>
                              <button
                                className="table-name"
                                title={'预览 ' + name + ' 前 100 行'}
                                onClick={() => onPreview(s, t)}
                              >
                                <Icon size={16} />
                                <span className="ellipsis">{name}</span>
                              </button>
                              <button
                                className="table-export"
                                title={'导出整表 ' + name}
                                onClick={() => onExport(s, t)}
                              >
                                <Download size={14} />
                              </button>
                            </div>
                            {fields &&
                              t.fields.map((f) => (
                                <button
                                  className="tree-row field"
                                  key={f.name}
                                  title={'插入字段 ' + f.name}
                                  onClick={() => onInsert(f.name, s.kind)}
                                >
                                  <Columns3 size={13} />
                                  <span className="ellipsis">{f.name}</span>
                                  <small className="ellipsis">{f.type}</small>
                                </button>
                              ))}
                          </div>
                        )
                      })}
                  </div>
                )
              })
            )}
          </div>
        )}
      </div>
    )
  })
  return (
    <aside className={visible ? 'explorer' : 'explorer hidden'}>
      <div className="explorer-top">
        <h2>资源管理器</h2>
        <button className="icon" title="刷新数据库结构" onClick={() => onRefresh('*')}>
          <RefreshCw className={Object.values(schemas).some((v) => v.loading) ? 'spin' : ''} />
        </button>
        <button
          className="icon"
          title="全部折叠"
          onClick={() => {
            setSearch('')
            setOpen({})
          }}
        >
          <ChevronsDownUp />
        </button>
      </div>
      <SearchBox label="搜索库、表、主题或命令" value={search} change={setSearch} inputRef={input} />
      <div className="tree">
        {groups.some(Boolean) ? groups : <div className="nothing">没有匹配的资源</div>}
      </div>
      <div className="add-source">
        <button className="outline" onClick={onCreate}>
          <Plus size={17} />
          新建连接
        </button>
      </div>
    </aside>
  )
}
