import { createContext, useContext, useEffect, useState, useCallback, useRef, ReactNode } from 'react'
import {
  UserRound,
  ShieldCheck,
  LogOut,
  Plus,
  Activity,
  RefreshCw,
  Play,
  Square,
  Users,
  ClipboardList,
} from 'lucide-react'
import {
  api,
  defaults,
  engines,
  makeTab,
  preview,
  Result,
  setSessionID,
  Source,
  Table,
  tableLabel,
} from './model'
import { Modal, SearchBox } from './ui'
import { Editor, EditorHandle } from './Editor'
import { Results } from './Results'
import { nameFor, metricUnit, valueFor, Point } from './live'
import './team.css'

const roles = { admin: '管理员', analyst: '查询员', observer: '观察员' }
type Role = keyof typeof roles
export type Identity = {
  personal?: boolean
  enabled: boolean
  name: string
  role: Role
  until: string
  session?: string
}
const TeamMode = createContext(false)
export const useTeamMode = () => useContext(TeamMode)
const Actor = createContext('')
export const useActor = () => useContext(Actor)
type Member = { name: string; role: Role; grants: string[]; disabled: boolean }
type Asset = { key: string; name: string; kind: Source['kind']; environment: string; online: boolean }
type Book = { users: Member[]; assets: Asset[] }
type Entry = { id: number; at: string; actor: string; route: string; target: string; status: number }
const time = (v: string) => new Date(v).toLocaleString('zh-CN', { hour12: false })
const exit = () => window.dispatchEvent(new Event('dd:expired'))

function Login({ personal, done }: { personal: boolean; done: (u: Identity) => void }) {
  const [error, fail] = useState('')
  const [busy, set] = useState(false)
  return (
    <main className="team-login">
      <form
        className="team-form"
        onSubmit={async (e) => {
          e.preventDefault()
          const data = new FormData(e.currentTarget)
          set(true)
          fail('')
          try {
            const u = await api<Identity>('team/login', {
              name: data.get('name'),
              password: data.get('password'),
            })
            setSessionID(u.session!)
            done(u)
          } catch (e) {
            fail((e as Error).message)
          } finally {
            set(false)
          }
        }}
      >
        <div className="team-line">
          <img src="/logo.svg" width="36" alt="" />
          DataDeck
        </div>
        <h1>{personal ? '登录个人工作台' : '登录团队工作区'}</h1>
        <label>
          账号
          <input
            autoFocus={!personal}
            readOnly={personal}
            defaultValue={personal ? 'admin' : ''}
            required
            name="name"
            autoComplete="username"
            maxLength={32}
          />
        </label>
        <label>
          密码
          <input
            autoFocus={personal}
            required
            type="password"
            name="password"
            autoComplete="current-password"
          />
        </label>
        {error && (
          <div role="alert" className="query-error">
            {error}
          </div>
        )}
        <button className="primary" disabled={busy}>
          {busy ? '登录中…' : '登录'}
        </button>
        <small>{personal ? '请输入管理员密码。' : '使用管理员分配的账号。'}登录有效期为 8 小时。</small>
      </form>
    </main>
  )
}

export function LoginGate({ children }: { children: (u: Identity) => ReactNode }) {
  const [user, set] = useState<Identity>()
  const [error, fail] = useState('')
  useEffect(() => {
    const ctrl = new AbortController()
    api<Identity>('team/session', undefined, ctrl.signal)
      .then((u) => {
        if (!ctrl.signal.aborted) set(u)
      })
      .catch((e) => fail(e.message))
    const expire = () => {
      setSessionID('')
      set((prev) => ({ personal: prev?.personal, enabled: true, name: '', role: 'observer', until: '' }))
    }
    window.addEventListener('dd:expired', expire)
    return () => {
      ctrl.abort()
      window.removeEventListener('dd:expired', expire)
    }
  }, [])
  useEffect(() => {
    if (!user?.name) return
    const ctrl = new AbortController()
    const check = () => {
      if (!document.hidden)
        api<Identity>('team/session', undefined, ctrl.signal)
          .then((u) => {
            if (!ctrl.signal.aborted && (u.name !== user.name || u.role !== user.role)) exit()
          })
          .catch(() => {})
    }
    const timer = setInterval(check, 15000)
    document.addEventListener('visibilitychange', check)
    return () => {
      ctrl.abort()
      clearInterval(timer)
      document.removeEventListener('visibilitychange', check)
    }
  }, [user])
  if (error)
    return (
      <div className="startup">
        {error}
        <button className="outline" onClick={() => location.reload()}>
          重试
        </button>
      </div>
    )
  if (!user) return <div className="startup">正在打开工作区…</div>
  if (user.enabled && !user.name) return <Login personal={!!user.personal} done={set} />
  return (
    <TeamMode.Provider value={user.enabled && !user.personal}>
      <Actor.Provider value={user.name || ''}>
        {!user.enabled || user.role === 'admin' ? children(user) : <MemberWorkspace user={user} />}
      </Actor.Provider>
    </TeamMode.Provider>
  )
}

export function Account({ user }: { user: Identity }) {
  const [open, show] = useState(false)
  const [busy, set] = useState(false)
  const [error, fail] = useState('')
  async function send(data?: FormData) {
    fail('')
    set(true)
    try {
      if (data && data.get('password') !== data.get('confirm')) throw new Error('两次新密码不一致')
      await api(
        'team/' + (data ? 'password' : 'logout'),
        data ? { old: data.get('old'), password: data.get('password') } : {},
      )
      exit()
    } catch (e) {
      fail((e as Error).message)
    } finally {
      set(false)
    }
  }
  return (
    <>
      <button
        className="team-account"
        title="我的账号"
        onClick={() => {
          fail('')
          show(true)
        }}
      >
        <UserRound size={16} />
        <span>{user.name}</span>
      </button>
      {open && (
        <Modal title="我的账号" close={() => show(false)}>
          <form
            onSubmit={(e) => {
              e.preventDefault()
              send(new FormData(e.currentTarget))
            }}
          >
            <div className="modal-body team-form">
              <div className="team-line">
                <b>
                  {user.name} · {roles[user.role]}
                </b>
                <span className="grow" />
                <button type="button" className="outline" disabled={busy} onClick={() => send()}>
                  <LogOut size={14} />
                  退出登录
                </button>
              </div>
              <small>登录有效至 {time(user.until)}。修改密码会退出全部会话。</small>
              <label>
                当前密码
                <input type="password" name="old" autoComplete="current-password" required />
              </label>
              <label>
                新密码
                <input
                  type="password"
                  name="password"
                  autoComplete="new-password"
                  minLength={12}
                  required
                  placeholder="至少 12 个字符"
                />
              </label>
              <label>
                再次输入新密码
                <input type="password" name="confirm" autoComplete="new-password" required />
              </label>
              {error && (
                <div role="alert" className="query-error">
                  {error}
                </div>
              )}
            </div>
            <div className="modal-footer">
              <button className="primary" disabled={busy}>
                修改密码
              </button>
            </div>
          </form>
        </Modal>
      )}
    </>
  )
}

function MemberEditor({
  initial,
  assets,
  close,
  done,
}: {
  initial: Member
  assets: Asset[]
  close: () => void
  done: () => void
}) {
  const create = !initial.name
  const [role, choose] = useState<Role>(initial.role)
  const [grants, grant] = useState((initial.grants || []).filter((g) => assets.some((a) => a.key === g)))
  const [error, fail] = useState('')
  const [busy, set] = useState(false)
  const [confirmed, confirm] = useState(false)
  const [query, search] = useState('')
  return (
    <Modal title={create ? '添加成员' : '编辑成员'} close={() => !busy && close()}>
      <form
        onSubmit={async (e) => {
          e.preventDefault()
          const data = new FormData(e.currentTarget)
          fail('')
          set(true)
          try {
            await api(
              'team/users' + (create ? '' : '/' + initial.name),
              {
                name: data.get('name'),
                role,
                disabled: data.has('disabled'),
                grants: role === 'admin' ? [] : grants,
                password: data.get('password'),
              },
              undefined,
              create ? 'POST' : 'PUT',
            )
            done()
          } catch (e) {
            fail((e as Error).message)
          } finally {
            set(false)
          }
        }}
      >
        <div className="modal-body team-form">
          <label>
            成员账号
            <input
              required
              name="name"
              defaultValue={initial.name}
              readOnly={!create}
              placeholder="小写字母开头，3 至 32 位"
              maxLength={32}
              autoComplete="off"
            />
          </label>
          <label>
            {create ? '初始密码' : '重置密码'}
            <input
              type="password"
              minLength={12}
              name="password"
              autoComplete="new-password"
              required={create}
              placeholder={create ? '至少 12 个字符' : '留空保持不变'}
            />
          </label>
          <label>
            成员角色
            <select
              value={role}
              onChange={(e) => {
                choose(e.target.value as Role)
                confirm(false)
              }}
            >
              {Object.entries(roles).map(([k, n]) => (
                <option key={k} value={k}>
                  {n}
                </option>
              ))}
            </select>
          </label>
          {role === 'admin' ? (
            <label className="team-check">
              <input
                type="checkbox"
                required
                checked={confirmed}
                onChange={(e) => confirm(e.target.checked)}
              />
              确认授予全部数据源、写操作和账号管理权限
            </label>
          ) : (
            <>
              <small>
                {role === 'analyst'
                  ? '允许执行只读查询与只读命令（含 Elasticsearch 只读命令）、查看表结构或索引、下载查询结果和查看汇总监控。'
                  : '仅查看汇总监控。'}
                只可授权只读资产和示例源。成员需等待管理员连接资产。
              </small>
              <div className="team-line">
                <b>授权数据源 · {grants.length}</b>
                <span className="grow" />
                <SearchBox label="搜索数据源" value={query} change={search} />
              </div>
              {(initial.grants || []).some((g) => !assets.some((a) => a.key === g)) && (
                <small>失效授权将在保存时移除。</small>
              )}
              <div className="team-grants">
                {assets
                  .filter((a) => a.name.toLowerCase().includes(query.toLowerCase()))
                  .map((a) => (
                    <label className="team-check" key={a.key}>
                      <input
                        type="checkbox"
                        checked={grants.includes(a.key)}
                        onChange={(e) =>
                          grant(e.target.checked ? [...grants, a.key] : grants.filter((g) => g !== a.key))
                        }
                      />
                      {a.name}
                      <small>
                        {engines[a.kind]} · {a.environment} · {a.online ? '在线' : '离线'} ·{' '}
                        {a.key.slice(0, 12)}
                      </small>
                    </label>
                  ))}
              </div>
            </>
          )}
          {!create && (
            <label className="team-check">
              <input type="checkbox" name="disabled" defaultChecked={initial.disabled} />
              停用账号
            </label>
          )}
          {!create && (
            <small>
              保存后该成员的会话失效。管理员停用或降级将使其参与的待执行工单失效，平台级周期任务仍继续运行。
            </small>
          )}
          {error && (
            <div role="alert" className="query-error">
              {error}
            </div>
          )}
        </div>
        <div className="modal-footer">
          <button className="outline" type="button" onClick={close}>
            取消
          </button>
          <button disabled={busy} className="primary">
            保存成员
          </button>
        </div>
      </form>
    </Modal>
  )
}

export function TeamPage({ user }: { user: Identity }) {
  const [book, set] = useState<Book>({ users: [], assets: [] })
  const [events, load] = useState<Entry[]>([])
  const [editing, edit] = useState<Member>()
  const [error, fail] = useState('')
  const [audit, toggle] = useState(!!user.personal)
  const [query, search] = useState('')
  const [limit, more] = useState(50)
  const controller = useRef<AbortController>()
  const refresh = useCallback(async () => {
    if (!user.enabled) return
    controller.current?.abort()
    const ctrl = (controller.current = new AbortController())
    try {
      if (audit) {
        const v = await api<Entry[]>('team/audit', undefined, ctrl.signal)
        if (!ctrl.signal.aborted) load(v)
      } else {
        const v = await api<Book>('team', undefined, ctrl.signal)
        if (!ctrl.signal.aborted) set(v)
      }
      if (!ctrl.signal.aborted) fail('')
    } catch (e) {
      if (!ctrl.signal.aborted) fail((e as Error).message)
    }
  }, [user.enabled, audit])
  useEffect(() => {
    refresh()
    return () => controller.current?.abort()
  }, [refresh])
  const matches = (list: string[]) => list.join(' ').toLowerCase().includes(query.trim().toLowerCase())
  const visible = events.filter((e) => matches([e.actor, e.target, e.route, String(e.status)]))
  return (
    <main className="page">
      <div className="page-inner team-page">
        <div className="page-title">
          <div>
            <h1>{user.personal ? '操作审计' : '团队权限'}</h1>
            <p>
              {user.personal
                ? '查看 admin 的登录、查询、导出和变更记录。'
                : user.enabled
                  ? '管理员可访问全部数据源。查询员和观察员只能访问获授权的只读资产。'
                  : '当前为本地单人模式。请按部署文档启用团队登录。'}
            </p>
          </div>
          {user.enabled && !audit && (
            <button
              className="primary"
              onClick={() => edit({ name: '', role: 'observer', disabled: false, grants: [] })}
            >
              <Plus size={16} />
              添加成员
            </button>
          )}
        </div>
        {user.enabled && (
          <>
            <div className="team-line team-tools">
              {!user.personal &&
                [false, true].map((v) => (
                  <button
                    className={audit === v ? 'team-selected' : 'plain'}
                    aria-pressed={audit === v}
                    key={String(v)}
                    onClick={() => {
                      toggle(v)
                      more(50)
                      search('')
                    }}
                  >
                    {v ? (
                      <>
                        <ClipboardList size={16} />
                        操作审计
                      </>
                    ) : (
                      <>
                        <Users size={16} />
                        成员管理
                      </>
                    )}
                  </button>
                ))}
              <span className="grow" />
              <SearchBox
                value={query}
                change={(v) => {
                  search(v)
                  more(50)
                }}
                label={audit ? '搜索账号、接口、状态码' : '搜索成员或角色'}
              />
              <button className="icon" title="刷新列表" onClick={refresh}>
                <RefreshCw size={15} />
              </button>
            </div>
            {error && (
              <div role="alert" className="query-error">
                {error}
              </div>
            )}
            {audit ? (
              <>
                <div className="sync-card team-scroll">
                  <table>
                    <thead>
                      <tr>
                        {['时间', '账号', '接口', '对象', 'HTTP 结果'].map((text) => (
                          <th key={text}>{text}</th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {visible.slice(0, limit).map((e) => (
                        <tr key={e.id}>
                          <td>{time(e.at)}</td>
                          <td>{e.actor}</td>
                          <td>{e.route}</td>
                          <td>{e.target || '—'}</td>
                          <td>
                            <span className={'team-badge ' + (e.status >= 400 ? 'bad' : '')}>
                              {e.status || '待核实'}
                            </span>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                <p>
                  显示 {Math.min(limit, visible.length)} / {visible.length} 条。保留最近 5000
                  条请求记录，后台执行结果请查任务历史。
                </p>
                {limit < visible.length && (
                  <button className="outline" onClick={() => more(limit + 50)}>
                    加载更多
                  </button>
                )}
              </>
            ) : (
              <div className="sync-card">
                {book.users
                  .filter((u) => matches([u.name, roles[u.role]]))
                  .map((u) => {
                    const assets = book.assets.filter((a) => u.grants?.includes(a.key))
                    return (
                      <div className="team-row" key={u.name}>
                        <div>
                          <b>{u.name}</b>
                          {u.name === user.name && <small> · 当前账号</small>}
                        </div>
                        <span>{roles[u.role]}</span>
                        <span className={'team-badge ' + (u.disabled ? 'bad' : '')}>
                          {u.disabled ? '已停用' : '已启用'}
                        </span>
                        <div>
                          {u.role === 'admin'
                            ? '全部数据源'
                            : assets.map((a) => a.name).join('、') || '未授权'}
                          {!!u.grants && u.grants.length > assets.length && <small> · 有失效授权</small>}
                        </div>
                        {u.name === user.name ? (
                          <ShieldCheck size={17} />
                        ) : (
                          <button className="outline" onClick={() => edit(u)}>
                            编辑
                          </button>
                        )}
                      </div>
                    )
                  })}
              </div>
            )}
            {editing && (
              <MemberEditor
                initial={editing}
                assets={book.assets}
                close={() => edit(undefined)}
                done={() => {
                  edit(undefined)
                  search('')
                  refresh()
                }}
              />
            )}
          </>
        )}
      </div>
    </main>
  )
}

function MemberWorkspace({ user }: { user: Identity }) {
  const [sources, set] = useState<Source[]>([])
  const [chosen, choose] = useState('')
  const [error, fail] = useState('')
  const [refresh, reload] = useState(0)
  const source = sources.find((s) => s.id === chosen) ?? sources[0]
  useEffect(() => {
    const ctrl = new AbortController()
    const load = () =>
      api<Source[]>('sources', undefined, ctrl.signal)
        .then((v) => {
          if (!ctrl.signal.aborted) {
            set(v)
            fail('')
          }
        })
        .catch((e) => {
          if (!ctrl.signal.aborted) fail(e.message)
        })
    load()
    const id = setInterval(load, 15000)
    return () => {
      clearInterval(id)
      ctrl.abort()
    }
  }, [refresh])
  return (
    <>
      <header className="top">
        <div className="brand">
          <img src="/logo.svg" width="33" alt="" />
          DataDeck
        </div>
        <span className="grow" />
        <span>{roles[user.role]}</span>
        <Account user={user} />
      </header>
      <main className="page">
        <div className="page-inner team-page">
          <div className="page-title">
            <div>
              <h1>{user.role === 'analyst' ? '只读工作台' : '监控概览'}</h1>
              <p>仅显示已授权且在线的数据源</p>
            </div>
            {source && (
              <select aria-label="当前数据源" value={source.id} onChange={(e) => choose(e.target.value)}>
                {sources.map((s) => (
                  <option key={s.id} value={s.id}>
                    {s.name} · {engines[s.kind]}
                  </option>
                ))}
              </select>
            )}
            <button className="icon" title="刷新数据源" onClick={() => reload(refresh + 1)}>
              <RefreshCw size={16} />
            </button>
          </div>
          {error && (
            <div role="alert" className="query-error">
              {error}
            </div>
          )}
          {source ? (
            <>
              <MemberMetrics key={source.id} source={source} />
              {user.role === 'analyst' && <MemberQuery key={'q' + source.id} source={source} />}
            </>
          ) : (
            <div className="sync-card team-nothing">没有可用的数据源，请联系管理员核对授权和连接状态。</div>
          )}
        </div>
      </main>
    </>
  )
}
function MemberMetrics({ source }: { source: Source }) {
  const [point, set] = useState<Point & { issues: Record<string, string> }>()
  const [error, fail] = useState('')
  useEffect(() => {
    const ctrl = new AbortController()
    let timer: number
    async function load() {
      try {
        if (!document.hidden) {
          const data = await api<Point & { issues: Record<string, string> }>(
            'live/' + source.id,
            undefined,
            ctrl.signal,
          )
          set(data)
          fail('')
        }
      } catch (e) {
        fail((e as Error).message)
      } finally {
        if (!ctrl.signal.aborted) timer = window.setTimeout(load, 10000)
      }
    }
    load()
    return () => {
      clearTimeout(timer)
      ctrl.abort()
    }
  }, [source.id])
  return (
    <section className="sync-card team-metrics">
      <div className="team-line">
        <Activity size={17} />
        <h2>实时指标</h2>
        <small>{point && time(point.at)}</small>
      </div>
      {error ? (
        <p>{error}</p>
      ) : (
        point && (
          <>
            <div className="team-values">
              {Object.entries(point.values)
                .sort(([a], [b]) => a.localeCompare(b))
                .map(([k, v]) => (
                  <div key={k}>
                    <small>
                      {nameFor(k, source.kind) ||
                        ({ maxConnections: '最大连接数', deadlocks: '死锁总数' } as Record<string, string>)[
                          k
                        ] ||
                        k}
                    </small>
                    <b>
                      {valueFor(k, v)} {metricUnit(k, source.kind)}
                    </b>
                  </div>
                ))}
            </div>
            {Object.values(point.issues).map((text, i) => (
              <p key={i}>{text}</p>
            ))}
          </>
        )
      )}
    </section>
  )
}
function MemberQuery({ source }: { source: Source }) {
  const commandKind = ['redis', 'kafka', 'elasticsearch', 'mongodb', 'rabbitmq', 'rocketmq'].includes(
    source.kind,
  )
  const [tab, set] = useState(() =>
    makeTab(
      source.id,
      commandKind ? '命令' : '查询',
      source.kind === 'redis'
        ? 'PING'
        : source.kind === 'kafka'
          ? 'TOPICS'
          : source.kind === 'elasticsearch'
            ? 'CLUSTER'
            : source.kind === 'mongodb'
              ? 'db.stats()'
              : source.kind === 'rabbitmq'
                ? 'LIST QUEUES'
                : source.kind === 'rocketmq'
                  ? 'TOPICS'
                  : 'SELECT 1;',
    ),
  )
  const [tables, load] = useState<Table[]>([])
  const [size, page] = useState(50)
  const [max, zoom] = useState(false)
  const [message, notify] = useState('')
  const editor = useRef<EditorHandle | null>(null)
  const ctrl = useRef<AbortController>()
  useEffect(() => {
    const c = new AbortController()
    load([])
    if (source.kind !== 'redis')
      api<Table[]>('sources/' + source.id + '/schema', undefined, c.signal)
        .then(load)
        .catch((e) => notify(e.message))
    return () => {
      ctrl.current?.abort()
      c.abort()
    }
  }, [source.id, source.kind])
  async function run() {
    const text = (editor.current?.selection() || tab.text).trim()
    if (tab.running || !text) return
    const resultId = crypto.randomUUID()
    set((v) => ({ ...v, running: true, result: undefined, error: undefined }))
    const c = (ctrl.current = new AbortController())
    notify('')
    try {
      const result = await api<Result>(
        'query',
        { source: source.id, text, limit: 500, timeout: 15 },
        c.signal,
      )
      set((v) => ({ ...v, running: false, resultId, result, lastText: text }))
    } catch (e) {
      set((v) => ({
        ...v,
        running: false,
        resultId,
        lastText: text,
        error: c.signal.aborted ? '已取消' : (e as Error).message,
      }))
    }
  }
  return (
    <section className="sync-card team-work">
      <div className="team-line">
        <h2>{commandKind ? '只读命令' : '只读查询'}</h2>
        {tables.length > 0 && (
          <select
            aria-label="生成查询"
            value=""
            onChange={(e) => {
              if (!e.target.value) return
              const table = tables[Number(e.target.value)]
              set({
                ...tab,
                text:
                  source.kind === 'kafka'
                    ? 'MESSAGES ' + table.name + ' LIMIT 10'
                    : source.kind === 'elasticsearch'
                      ? 'SEARCH ' + table.name + ' LIMIT 10'
                      : preview(source, table),
              })
            }}
          >
            <option value="">
              {source.kind === 'kafka'
                ? '选择主题抽样'
                : source.kind === 'elasticsearch'
                  ? '选择索引抽样'
                  : source.kind === 'mongodb'
                    ? '选择集合生成查询'
                    : source.kind === 'rabbitmq'
                      ? '选择队列生成命令'
                      : source.kind === 'rocketmq'
                        ? '选择主题生成命令'
                        : '选择表生成查询'}
            </option>
            {tables.map((t, i) => (
              <option key={i} value={i}>
                {tableLabel(t)}
              </option>
            ))}
          </select>
        )}
        <span className="grow" />
        {tab.running ? (
          <button className="outline" onClick={() => ctrl.current?.abort()}>
            <Square size={13} />
            取消
          </button>
        ) : (
          <button className="primary" onClick={run}>
            <Play size={14} />
            {commandKind ? '运行命令' : '运行查询'}
          </button>
        )}
      </div>
      <div className="team-code">
        <Editor
          handle={editor}
          kind={source.kind}
          value={tab.text}
          tables={tables}
          prefs={defaults}
          onChange={(text) => set((v) => ({ ...v, text }))}
          onRun={run}
          onSave={() => notify('只读工作台不保存命令')}
          onFormat={() => notify('此处不支持格式化')}
        />
      </div>
      {message && <p>{message}</p>}
      <div className={'team-result ' + (max ? 'wide' : '')}>
        <Results
          key={tab.resultId ?? tab.id}
          tab={tab}
          max={max}
          toggle={() => zoom(!max)}
          pageSize={size}
          setSize={page}
          toast={notify}
        />
      </div>
    </section>
  )
}
