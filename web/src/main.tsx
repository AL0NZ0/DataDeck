import { useSourceRuntime } from './useSourceRuntime'
import { supports } from './capabilities'
import { lazy, Suspense, useEffect, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import {
  Bell,
  AlignLeft,
  GitBranch,
  Archive,
  Activity,
  ArrowRightLeft,
  BookOpenText,
  Braces,
  Check,
  ChevronDown,
  CircleAlert,
  ClipboardCheck,
  CalendarClock,
  CalendarDays,
  Database,
  Eraser,
  FileCode2,
  History,
  Keyboard,
  LayoutDashboard,
  LoaderCircle,
  Maximize,
  Minimize,
  PanelLeft,
  Play,
  Plus,
  RadioTower,
  Settings2,
  ShieldCheck,
  ShieldAlert,
  SplitSquareHorizontal,
  Square,
  SquareTerminal,
  Star,
  X,
} from 'lucide-react'
import {
  Connection,
  Confirm,
  Keys,
  Library,
  NameDialog,
  Settings,
  TableExport,
  WriteConfirm,
} from './Dialogs'
import { Editor, EditorHandle } from './Editor'
import { Explorer } from './Explorer'
import { SyncPage } from './SyncPage'
import { InspectionPage } from './InspectionPage'
import { Sources } from './Sources'
import { LivePage } from './LivePage'
import { ComparePage, CompareSelection } from './ComparePage'
import { Results } from './Results'
import { AutomationPage } from './AutomationPage'
import type { Draft } from './Changes'
import { QueryPlan } from './QueryPlan'
import { DbIcon, Menu, Modal } from './ui'
import {
  api,
  defaults,
  engines,
  initialTabs,
  makeTab,
  now,
  Prefs,
  preview,
  readLocal,
  RecordItem,
  Result,
  Schema,
  Source,
  Tab,
  Table,
  tableLabel,
} from './model'
import commands from './commands.json'
import './style.css'
import { LoginGate, TeamPage, Account, Identity } from './Team'

const Changes = lazy(async () => ({ default: (await import('./Changes')).Changes }))
const AlertsPage = lazy(async () => ({ default: (await import('./AlertsPage')).AlertsPage }))
const BackupPage = lazy(async () => ({ default: (await import('./BackupPage')).BackupPage }))
const OpsHome = lazy(async () => ({ default: (await import('./OpsHome')).OpsHome }))

const ScheduleCenter = lazy(() => import('./ScheduleCenter'))

const isCommandKind = (kind?: Source['kind']) => !!kind && !supports(kind, 'sql')

const navigation = [
  ['overview', '运维首页', LayoutDashboard],
  ['work', '工作台', SquareTerminal],
  ['sources', '数据源', Database],
  ['team', '团队权限', ShieldCheck],
  ['live', '实时监控', RadioTower],
  ['alerts', '告警中心', Bell],
  ['schedules', '调度总览', CalendarDays],
  ['automation', '自动化', CalendarClock],
  ['changes', '变更工单', ClipboardCheck],
  ['sync', '数据同步', ArrowRightLeft],
  ['compare', '数据比对', SplitSquareHorizontal],
  ['backup', '备份恢复', Archive],
  ['inspection', 'DBA 巡检', Activity],
  ['history', '执行历史', History],
  ['favorites', '收藏夹', Star],
] as const
type Page = (typeof navigation)[number][0]
type Dialog = 'settings' | 'keys' | 'connect' | 'rename' | 'favorite' | 'clear' | 'close'
type Confirmation = { tab: Tab; src: Source; text: string; token: string }

function hashPage(): Page {
  if (location.hash === '#schedules') return 'schedules'
  if (location.hash === '#overview') return 'overview'
  if (location.hash === '#team') return 'team'
  if (location.hash === '#automation') return 'automation'
  if (location.hash === '#changes') return 'changes'
  if (location.hash === '#sources') return 'sources'
  if (location.hash === '#alerts') return 'alerts'
  if (location.hash === '#live') return 'live'
  if (location.hash === '#backup') return 'backup'
  if (location.hash === '#inspection') return 'inspection'
  if (location.hash === '#compare') return 'compare'
  return location.hash === '#sync' ? 'sync' : 'work'
}

function App({ identity }: { identity: Identity }) {
  const [page, setPage] = useState<Page>(hashPage)
  const [focus, focusItem] = useState<{ page: Page; id?: string; historyId?: string }>()
  const overviewItem = focus?.page === page ? focus.id : undefined
  const [workStarted, startWork] = useState(page !== 'overview' && page !== 'schedules')
  const [draft, setDraft] = useState<Draft>()
  const [target, setTarget] = useState('')
  const [liveSource, setLiveSource] = useState('')
  const [automationJob, setAutomationJob] = useState('')
  const [comparison, setComparison] = useState<CompareSelection>()
  useEffect(() => {
    const change = () => {
      setTarget('')
      focusItem(undefined)
      setPage(hashPage())
    }
    window.addEventListener('hashchange', change)
    return () => window.removeEventListener('hashchange', change)
  }, [])
  useEffect(() => {
    if (page === 'work') startWork(true)
    if (page === 'overview') focusItem(undefined)
    if (page !== 'changes') setDraft(undefined)
    if (page !== 'automation') setAutomationJob('')
    if (page !== 'compare') setComparison(undefined)
    const showActive = () =>
      document.querySelector('.top nav .active')?.scrollIntoView({ block: 'nearest', inline: 'nearest' })
    showActive()
    window.addEventListener('resize', showActive)
    if (
      page === 'overview' ||
      page === 'schedules' ||
      page === 'team' ||
      page === 'sources' ||
      page === 'changes' ||
      page === 'automation' ||
      page === 'sync' ||
      page === 'compare' ||
      page === 'inspection' ||
      page === 'backup' ||
      page === 'alerts' ||
      page === 'live'
    ) {
      if (hashPage() !== page) window.history.replaceState(null, '', '#' + page)
    } else if (hashPage() !== 'work')
      window.history.replaceState(null, '', location.pathname + location.search)
    return () => window.removeEventListener('resize', showActive)
  }, [page])
  const [dialog, setDialog] = useState<Dialog>()
  const [notice, setNotice] = useState('')
  const noticeTimer = useRef<number>()
  const [fatal, setFatal] = useState('')
  const [schemas, setSchemas] = useState<Record<string, Schema>>({})
  const [tabs, setTabs] = useState<Tab[]>(initialTabs)
  const [active, setActive] = useState(initialTabs[0].id)
  const [history, setHistory] = useState<RecordItem[]>([])
  const [favorites, setFavorites] = useState<RecordItem[]>(() =>
    identity.enabled && !identity.personal ? [] : readLocal('favorites', []),
  )
  const [prefs, setPrefs] = useState<Prefs>(() => ({
    ...defaults,
    ...(identity.enabled && !identity.personal ? {} : readLocal('prefs', {})),
  }))
  const [sidebar, setSidebar] = useState(window.innerWidth > 820)
  const [zoom, setZoom] = useState<'editor' | 'result' | null>(null)
  const [split, setSplit] = useState<number>()
  const [closing, setClosing] = useState('')
  const [plan, showPlan] = useState<{ source: Source; sql: string }>()
  const [exporting, setExporting] = useState<{ src: Source; table: Table }>()
  const [write, setWrite] = useState<Confirmation>()
  const current = tabs.find((t) => t.id === active) || tabs[0]
  const editor = useRef<EditorHandle | null>(null)
  const container = useRef<HTMLDivElement>(null)
  const counter = useRef(1)
  const requests = useRef(new Map<string, { controller: AbortController; source: string }>())
  const { sources, publish, appendSource, forgetSource, isOnline } = useSourceRuntime(page, (removed) => {
    for (const { controller, source } of requests.current.values())
      if (removed.has(source)) controller.abort()
    setSchemas((prev) => Object.fromEntries(Object.entries(prev).filter(([id]) => !removed.has(id))))
    setTabs((prev) =>
      prev.map((tab) => (removed.has(tab.source) ? { ...tab, offline: removed.get(tab.source) } : tab)),
    )
    setWrite((v) => (v && removed.has(v.src.id) ? undefined : v))
    setExporting((v) => (v && removed.has(v.src.id) ? undefined : v))
    showPlan((v) => (v && removed.has(v.source.id) ? undefined : v))
  })
  const connectedSource = sources.find((s) => s.id === current.source)
  const src = connectedSource ?? current.offline
  const offline = !connectedSource
  const loading = useRef(new Set<string>())
  const saved = favorites.find(
    (f) => f.sourceName === src?.name && f.kind === src?.kind && f.text === current.text,
  )
  function toast(message: string) {
    window.clearTimeout(noticeTimer.current)
    setNotice(message)
    noticeTimer.current = window.setTimeout(() => setNotice(''), 2600)
  }
  const close = () => setDialog(undefined)
  function saveLocal(key: string, value: unknown) {
    if (identity.enabled && !identity.personal) return true
    try {
      localStorage.setItem('dd:' + key, JSON.stringify(value))
      return true
    } catch {
      toast('保存失败，请检查浏览器存储空间与权限')
      return false
    }
  }
  function changePrefs(v: Prefs) {
    if (saveLocal('prefs', v)) setPrefs(v)
  }
  function changeFavorites(items: RecordItem[]) {
    if (!saveLocal('favorites', items)) return false
    setFavorites(items)
    return true
  }
  function patch(id: string, props: Partial<Tab>) {
    setTabs((prev) => prev.map((t) => (t.id === id ? { ...t, ...props } : t)))
  }
  function refresh(id: string, force = false) {
    if (id === '*') {
      Object.keys(schemas).forEach((key) => refresh(key, true))
      return
    }
    if (!id || !isOnline(id) || loading.current.has(id) || (!force && schemas[id]?.tables)) return
    loading.current.add(id)
    setSchemas((prev) => ({ ...prev, [id]: { ...prev[id], loading: true } }))
    api<Table[]>('sources/' + id + '/schema')
      .then((tables) => isOnline(id) && setSchemas((prev) => ({ ...prev, [id]: { tables } })))
      .catch((e) => isOnline(id) && setSchemas((prev) => ({ ...prev, [id]: { error: e.message } })))
      .finally(() => loading.current.delete(id))
  }
  async function execute(tab: Tab, source: Source, stmt: string, token?: string) {
    if (!isOnline(source.id)) {
      toast('连接已断开，请重新选择数据源')
      return
    }
    if (requests.current.has(tab.id)) return
    if (!stmt.trim()) {
      toast('请先输入要运行的命令')
      editor.current?.focus()
      return
    }
    const controller = new AbortController()
    requests.current.set(tab.id, { controller, source: source.id })
    patch(tab.id, { running: true, error: undefined })
    const time = now()
    const entry: RecordItem = {
      id: crypto.randomUUID(),
      sourceName: source.name,
      kind: source.kind,
      title: tab.title,
      text: stmt,
      time,
    }
    try {
      const data = await api<Result>(
        'query',
        {
          source: source.id,
          text: stmt,
          limit: prefs.limit,
          timeout: prefs.timeout,
          token,
          confirm: token ? source.name : undefined,
        },
        controller.signal,
      )
      if (!isOnline(source.id)) return
      if (data.changeRequired) {
        setDraft({ source: source.id, sql: stmt })
        setPage('changes')
        return
      }
      if (data.token) {
        setWrite({ tab, src: source, text: stmt, token: data.token })
        return
      }
      patch(tab.id, { resultId: entry.id, result: data, error: undefined, lastText: stmt, time })
      setHistory((prev) => [{ ...entry, success: true, elapsed: data.elapsed }, ...prev].slice(0, 100))
      if (token) refresh(source.id, true)
    } catch (err) {
      const e = err as Error
      const message = e.name === 'AbortError' ? '已取消请求' : e.message
      patch(tab.id, {
        resultId: entry.id,
        result: undefined,
        error: token ? message + '。请核实实际写入状态后再操作。' : message,
        lastText: stmt,
        time,
      })
      setHistory((prev) => [{ ...entry, success: false }, ...prev].slice(0, 100))
    } finally {
      patch(tab.id, { running: false })
      requests.current.delete(tab.id)
    }
  }
  useEffect(() => {
    api<Source[]>('sources')
      .then((list) => {
        publish(list)
        const demo = list.find((s) => s.id === initialTabs[0].source)
        if (demo && workStarted) void execute(initialTabs[0], demo, initialTabs[0].text)
      })
      .catch((e) => setFatal(e.message))
  }, [])
  useEffect(() => {
    document.querySelector('.tab.active')?.scrollIntoView({ inline: 'nearest', block: 'nearest' })
  }, [active, page])
  if (fatal)
    return (
      <div className="startup error">
        <CircleAlert />
        {fatal}
        <button className="outline" onClick={() => location.reload()}>
          重试
        </button>
      </div>
    )
  if (!src)
    return (
      <div className="startup">
        <LoaderCircle className="spin" />
        正在加载工作台…
      </div>
    )
  const run = () => execute(current, src, editor.current?.selection() || current.text)
  function create(t: Tab) {
    if (!isOnline(t.source)) return toast('连接已断开，请重新选择数据源')
    setTabs((old) => [...old, t])
    setActive(t.id)
    setPage('work')
    setZoom(null)
    if (innerWidth <= 820) setSidebar(false)
    requestAnimationFrame(() => editor.current?.focus())
  }
  function openCommand(s: Source, text: string) {
    create(makeTab(s.id, text.split(' ')[0], text))
  }
  function newQuery(s: Source) {
    create(
      makeTab(
        s.id,
        (isCommandKind(s.kind) ? '命令 ' : '查询 ') + counter.current++,
        s.kind === 'redis'
          ? 'PING'
          : s.kind === 'kafka'
            ? 'TOPICS'
            : s.kind === 'elasticsearch'
              ? 'CLUSTER'
              : s.kind === 'mongodb'
                ? 'db.stats()'
                : s.kind === 'rabbitmq'
                  ? 'LIST QUEUES'
                  : s.kind === 'rocketmq'
                    ? 'TOPICS'
                    : '',
      ),
    )
  }
  function changeSource(s: Source) {
    if (s.id === current.source) return
    if ((isCommandKind(s.kind) || (src && isCommandKind(src.kind))) && !(offline && src?.kind === s.kind)) {
      newQuery(s)
      return
    }
    patch(current.id, {
      source: s.id,
      offline: undefined,
      table: undefined,
      resultId: undefined,
      result: undefined,
      error: undefined,
      lastText: undefined,
      time: undefined,
    })
  }
  function showTable(s: Source, t: Table) {
    if (s.kind === 'rabbitmq' || s.kind === 'rocketmq') {
      openCommand(s, preview(s, t))
      return
    }
    if (s.kind === 'kafka') {
      openCommand(s, 'MESSAGES ' + t.name + ' LIMIT 10')
      return
    }
    if (s.kind === 'elasticsearch') {
      const text = 'SEARCH ' + t.name + ' LIMIT 10'
      const title = tableLabel(t)
      const tab = makeTab(s.id, title, text, title)
      create(tab)
      void execute(tab, s, text)
      return
    }
    const title = tableLabel(t)
    const tab = makeTab(s.id, title, preview(s, t), title)
    create(tab)
    void execute(tab, s, tab.text)
  }
  function removeTabs(ids: string[]) {
    for (const id of ids) requests.current.get(id)?.controller.abort()
    const left = tabs.filter((t) => !ids.includes(t.id))
    if (!left.length) left.push(makeTab('shop_demo', '查询 ' + counter.current++))
    if (ids.includes(current.id)) {
      const n = tabs.findIndex((t) => t.id === current.id)
      setActive(left[Math.min(n, left.length - 1)].id)
    }
    setTabs(left)
  }
  function remove(t: Tab) {
    if (t.dirty && t.text.trim()) {
      setClosing(t.id)
      setDialog('close')
    } else removeTabs([t.id])
  }
  async function disconnect(s: Source) {
    try {
      await api('sources/' + s.id, undefined, undefined, 'DELETE')
      forgetSource(s.id)
      toast('已断开连接')
    } catch (e) {
      toast((e as Error).message)
    }
  }
  function openRecord(item: RecordItem) {
    const s = sources.find((s) => s.name === item.sourceName && s.kind === item.kind)
    if (!s) {
      toast('请先重新连接同名数据源 ' + item.sourceName)
      return
    }
    create(makeTab(s.id, item.title, item.text))
  }
  function favorite(shortcut = false) {
    if (!current.text.trim()) {
      toast('当前命令为空')
      return
    }
    if (saved) {
      if (shortcut) {
        toast('此命令已收藏')
        return
      }
      changeFavorites(favorites.filter((f) => f !== saved))
      return
    }
    setDialog('favorite')
  }
  async function format() {
    if ((src && isCommandKind(src.kind)) || !current.text.trim()) return
    try {
      const { format } = await import('sql-formatter')
      const text = format(current.text, {
        language:
          src?.kind === 'postgres'
            ? 'postgresql'
            : src?.kind === 'mysql'
              ? 'mysql'
              : src?.kind === 'clickhouse' || src?.kind === 'doris'
                ? 'sql'
                : 'sqlite',
        keywordCase: 'upper',
        tabWidth: 4,
      })
      setTabs((prev) =>
        prev.map((t) => (t.id === current.id && t.text === current.text ? { ...t, text, dirty: true } : t)),
      )
    } catch {
      toast('格式化失败，请检查 SQL 语法')
    }
  }
  function startDrag(e: React.PointerEvent<HTMLDivElement>) {
    e.preventDefault()
    const area = container.current!.getBoundingClientRect()
    const move = (ev: PointerEvent) =>
      setSplit(Math.min(72, Math.max(22, ((ev.clientY - area.top) * 100) / area.height)))
    document.body.classList.add('dragging')
    function end() {
      document.body.classList.remove('dragging')
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', end)
      window.removeEventListener('pointercancel', end)
    }
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', end)
    window.addEventListener('pointercancel', end)
  }
  const commandOnly = isCommandKind(src.kind)
  const planSupported = !offline && supports(src.kind, 'plan')
  const presets: Record<string, Record<string, string>> = commands
  return (
    <>
      <header className="top">
        <div className="brand">
          <img src="/logo.svg" width="33" height="33" alt="" />
          DataDeck
        </div>
        <nav>
          {navigation
            .filter(
              ([k]) =>
                (k !== 'team' || identity.enabled) &&
                (!['overview', 'schedules'].includes(k) || identity.role === 'admin'),
            )
            .map(([key, label, Icon]) => (
              <button
                key={key}
                className={page === key ? 'active' : ''}
                onClick={() => {
                  setTarget('')
                  focusItem(undefined)
                  setPage(key)
                }}
              >
                <Icon size={17} />
                {key === 'team' && identity.personal ? '操作审计' : label}
              </button>
            ))}
        </nav>
        <div className="grow" />
        <div className="top-actions">
          <button className="icon" title="快捷键" onClick={() => setDialog('keys')}>
            <Keyboard />
          </button>
          <button className="icon" title="工作台设置" onClick={() => setDialog('settings')}>
            <Settings2 />
          </button>
          <span className="divider" />
          {identity.enabled ? (
            <Account user={identity} />
          ) : (
            <span className="avatar" title="本地工作区">
              A
            </span>
          )}
        </div>
      </header>
      <main className={page === 'work' ? 'work' : 'work hidden'}>
        {sidebar && <div className="mobile-cover" onClick={() => setSidebar(false)} />}
        {workStarted && (
          <Explorer
            sources={sources}
            schemas={schemas}
            tab={current}
            visible={sidebar && page === 'work'}
            onRefresh={refresh}
            onExport={(src, table) => setExporting({ src, table })}
            onPreview={showTable}
            onInsert={(text, kind) => {
              if (kind === 'elasticsearch') {
                navigator.clipboard?.writeText(text).then(
                  () => toast('已复制字段名 ' + text),
                  () => toast('复制失败，请手动选择字段名'),
                )
                return
              }
              editor.current?.insert(text)
            }}
            onCreate={() => setDialog('connect')}
            onRedis={openCommand}
          />
        )}
        <div className="workspace">
          <div className="tab-strip">
            <button
              className="icon collapse"
              title={sidebar ? '收起资源管理器' : '展开资源管理器'}
              onClick={() => setSidebar(!sidebar)}
            >
              <PanelLeft />
            </button>
            <div className="tab-scroll">
              {tabs.map((t) => (
                <div key={t.id} className={'tab' + (t === current ? ' active' : '')}>
                  <button
                    className="tab-title"
                    onClick={() => setActive(t.id)}
                    onDoubleClick={() => setDialog('rename')}
                    title={t.title + ' · 双击重命名'}
                  >
                    {t.running ? (
                      <LoaderCircle className="spin" size={15} />
                    ) : isCommandKind(sources.find((s) => s.id === t.source)?.kind) ? (
                      <Braces size={16} />
                    ) : (
                      <FileCode2 size={16} />
                    )}
                    <span className="ellipsis">{t.title}</span>
                    {t.dirty && <i />}
                  </button>
                  <button className="close-tab" title={'关闭 ' + t.title} onClick={() => remove(t)}>
                    <X size={14} />
                  </button>
                </div>
              ))}
            </div>
            <button
              className="icon new-tab"
              title={commandOnly ? '新建命令' : '新建查询'}
              disabled={offline}
              onClick={() => newQuery(src)}
            >
              <Plus />
            </button>
          </div>
          <div className="split-area" ref={container}>
            <div
              className={'editor-pane ' + (zoom === 'editor' ? 'max' : zoom === 'result' ? 'hidden' : '')}
              style={zoom ? undefined : { height: split ? split + '%' : undefined }}
            >
              <div className="toolbar">
                <Menu
                  label="选择数据源"
                  className={'source-picker outline ' + (src.environment === 'prod' ? 'prod-picker' : '')}
                  align="left"
                  disabled={current.running}
                  button={
                    <>
                      <DbIcon kind={src.kind} />
                      <span className="ellipsis">
                        {offline ? '已断开 · ' : ''}
                        {src.environment === 'prod' ? '【生产】' : ''}
                        {src.name}
                      </span>
                      {!offline && src.kind === 'mysql' && (
                        <small title="MySQL 查询、导出和工单均使用 UTC 会话时区">UTC</small>
                      )}
                      <ChevronDown size={14} />
                    </>
                  }
                >
                  {sources.map((s) => (
                    <button key={s.id} onClick={() => changeSource(s)}>
                      <DbIcon kind={s.kind} />
                      <span className="ellipsis">
                        {s.environment === 'prod' ? '【生产】' : ''}
                        {s.name}
                      </span>
                      <small>{engines[s.kind]}</small>
                      {s === src && <Check />}
                    </button>
                  ))}
                  <hr />
                  <button onClick={() => setDialog('connect')}>
                    <Plus />
                    新建连接
                  </button>
                </Menu>
                <span className="divider" />
                {current.running ? (
                  <button
                    key="stop"
                    className="primary danger-bg"
                    onClick={() => requests.current.get(current.id)?.controller.abort()}
                  >
                    <Square size={13} fill="currentColor" />
                    停止
                  </button>
                ) : (
                  <button
                    key="run"
                    disabled={offline}
                    className="primary run"
                    title="运行选中内容或全部命令"
                    onClick={run}
                  >
                    <Play size={14} fill="currentColor" />
                    运行<kbd>{navigator.platform.includes('Mac') ? '⌘' : 'Ctrl'} ↵</kbd>
                  </button>
                )}
                {planSupported && (
                  <button
                    className="tool plan-button"
                    title="分析执行计划"
                    aria-label="分析执行计划"
                    disabled={!current.text || !!current.running}
                    onClick={() =>
                      showPlan({ source: src, sql: editor.current?.selection() || current.text })
                    }
                  >
                    <GitBranch size={16} />
                  </button>
                )}
                {!commandOnly && (
                  <button className="tool" title="格式化 SQL" disabled={!current.text} onClick={format}>
                    <AlignLeft size={17} />
                    <span>格式化</span>
                  </button>
                )}
                <button
                  className={'tool' + (saved ? ' favorited' : '')}
                  title={saved ? '取消收藏' : '收藏'}
                  onClick={() => favorite()}
                >
                  <Star size={17} fill={saved ? 'currentColor' : 'none'} />
                  <span>{saved ? '已收藏' : '收藏'}</span>
                </button>
                <button
                  className="tool"
                  title="清空编辑器"
                  disabled={!current.text}
                  onClick={() => setDialog('clear')}
                >
                  <Eraser size={17} />
                  <span>清空</span>
                </button>
                <Menu
                  label="常用命令"
                  disabled={offline}
                  className="tool templates"
                  button={
                    <>
                      <BookOpenText size={17} />
                      <span>常用命令</span>
                      <ChevronDown size={13} />
                    </>
                  }
                >
                  <div className="menu-title">在新标签打开，手动运行</div>
                  {Object.entries(presets[src.demo ? src.id : src.kind] ?? {}).map(([name, stmt]) => (
                    <button key={name} onClick={() => create(makeTab(src.id, name, stmt))}>
                      {name}
                    </button>
                  ))}
                </Menu>
                <div className="grow" />
                <span
                  className={'mode' + (!offline && src.writable ? ' write' : '')}
                  title={
                    offline
                      ? '已保留草稿，请重新选择数据源'
                      : src.demo
                        ? '本地 SQLite 示例库'
                        : src.writable
                          ? commandOnly
                            ? '每次写入需单独确认'
                            : 'SQL 变更需审批后执行'
                          : '写操作已禁用'
                  }
                >
                  {offline ? (
                    <CircleAlert size={15} />
                  ) : src.writable ? (
                    <ShieldAlert size={15} />
                  ) : (
                    <ShieldCheck size={15} />
                  )}
                  {offline ? '仅保留草稿' : src.writable ? '可写模式' : '只读模式'}
                </span>
                <span className="divider" />
                <button
                  className="icon"
                  title={zoom === 'editor' ? '还原布局' : '最大化编辑器'}
                  onClick={() => setZoom(zoom === 'editor' ? null : 'editor')}
                >
                  {zoom === 'editor' ? <Minimize /> : <Maximize />}
                </button>
              </div>
              <Editor
                key={current.id}
                kind={src.kind}
                tables={schemas[src.id]?.tables}
                prefs={prefs}
                handle={editor}
                value={current.text}
                onChange={(text) => {
                  if (text !== current.text) patch(current.id, { text, dirty: true })
                }}
                onRun={run}
                onSave={() => favorite(true)}
                onFormat={format}
              />
            </div>
            {!zoom && (
              <div
                className="splitter"
                title="拖动调整高度，双击恢复"
                onDoubleClick={() => setSplit(undefined)}
                onPointerDown={startDrag}
              >
                <i />
              </div>
            )}
            <div className={'result-pane' + (zoom === 'editor' ? ' hidden' : '')}>
              {/* Mount each result with fresh column, filter, page and cell state. */}
              <Results
                key={current.resultId ?? current.id}
                tab={current}
                max={zoom === 'result'}
                toggle={() => setZoom(zoom === 'result' ? null : 'result')}
                pageSize={prefs.pageSize}
                setSize={(pageSize) => changePrefs({ ...prefs, pageSize })}
                toast={toast}
              />
            </div>
          </div>
        </div>
      </main>
      {page === 'overview' && identity.role === 'admin' && (
        <Suspense fallback={<p role="status">正在加载运维首页…</p>}>
          <OpsHome
            sources={sources}
            open={(where, id, historyId) => {
              setTarget('')
              focusItem({ page: where, id, historyId })
              if (where === 'live') setLiveSource(id ?? '')
              setPage(where)
            }}
          />
        </Suspense>
      )}
      {page === 'schedules' && identity.role === 'admin' && (
        <Suspense fallback={<p role="status">正在加载调度总览…</p>}>
          <ScheduleCenter
            open={(where, id) => {
              if (where === 'inspection' && !sources.some((s) => s.id === id)) {
                toast('巡检连接已变化，请刷新调度总览')
                return
              }
              setTarget(where === 'inspection' ? id : '')
              if (where === 'automation') setAutomationJob(id)
              focusItem({ page: where, id })
              setPage(where)
            }}
          />
        </Suspense>
      )}
      {page === 'team' && <TeamPage user={identity} />}
      {page === 'changes' && (
        <Suspense fallback={<p role="status">正在加载变更工单…</p>}>
          <Changes
            initialOrder={overviewItem}
            sources={sources}
            initial={draft}
            clear={() => setDraft(undefined)}
          />
        </Suspense>
      )}
      {page === 'automation' && (
        <AutomationPage sources={sources} navigate={setPage} initialJob={automationJob} />
      )}
      {page === 'sync' && (
        <SyncPage
          initialJob={overviewItem}
          initialWrite={focus?.page === 'sync' ? focus.historyId : undefined}
          openAutomation={(id) => {
            setAutomationJob(id)
            setPage('automation')
          }}
          refreshSchema={(id) => refresh(id, true)}
          sources={sources}
          connect={() => setDialog('connect')}
          preview={showTable}
          compare={(selection) => {
            setComparison(selection)
            setPage('compare')
          }}
          toast={toast}
        />
      )}
      {page === 'compare' && (
        <ComparePage
          initial={comparison}
          sources={sources}
          refreshSchema={(id) => refresh(id, true)}
          connect={() => setDialog('connect')}
          sync={() => setPage('sync')}
          toast={toast}
        />
      )}
      {page === 'backup' && (
        <Suspense fallback={<p role="status">正在加载备份与恢复…</p>}>
          <BackupPage
            initialPlan={overviewItem}
            initialRestore={focus?.page === 'backup' ? focus.historyId : undefined}
            initialSource={target}
            sources={sources}
            refreshSchema={(id) => refresh(id, true)}
            connect={() => setDialog('connect')}
            toast={toast}
          />
        </Suspense>
      )}
      {page === 'inspection' && (
        <InspectionPage
          initialSource={target}
          sources={sources}
          connect={() => setDialog('connect')}
          toast={toast}
        />
      )}
      {page === 'alerts' && (
        <Suspense fallback={<p role="status">正在加载告警中心…</p>}>
          <AlertsPage
            initialRule={overviewItem}
            initialSource={target}
            sources={sources}
            connect={() => setDialog('connect')}
            monitor={(id) => {
              setLiveSource(id)
              setPage('live')
            }}
          />
        </Suspense>
      )}
      {page === 'live' && (
        <LivePage
          initialMode={overviewItem === liveSource && liveSource ? 'slow' : undefined}
          openCommand={openCommand}
          sources={sources}
          source={liveSource ? sources.find((s) => s.id === liveSource) : connectedSource}
          change={setLiveSource}
          connect={() => setDialog('connect')}
        />
      )}
      {page === 'sources' && (
        <main className="page">
          <Sources
            sources={sources}
            connect={() => setDialog('connect')}
            open={newQuery}
            go={(where, id) => {
              setTarget(id)
              if (where === 'live') setLiveSource(id)
              setPage(where)
            }}
            toast={toast}
            connected={appendSource}
            remove={disconnect}
          />
        </main>
      )}
      {(page === 'history' || page === 'favorites') && (
        <main className="page">
          <Library
            key={page}
            history={page === 'history'}
            items={page === 'history' ? history : favorites}
            open={openRecord}
            clear={() => setHistory([])}
            remove={(id) =>
              page === 'history'
                ? setHistory(history.filter((r) => r.id !== id))
                : changeFavorites(favorites.filter((r) => r.id !== id))
            }
          />
        </main>
      )}
      {dialog === 'connect' && (
        <Connection
          close={close}
          connected={(s) => {
            appendSource(s)
            close()
            if (page === 'live') setLiveSource(s.id)
            else if (!['sync', 'compare', 'backup', 'inspection'].includes(page)) newQuery(s)
            toast('已连接 ' + s.name)
          }}
        />
      )}
      {plan && supports(plan.source.kind, 'plan') && (
        <Modal title="分析选中或当前 SQL" wide close={() => showPlan(undefined)}>
          <div className="modal-body">
            <QueryPlan source={plan.source} initial={plan.sql} />
          </div>
        </Modal>
      )}
      {dialog === 'settings' && (
        <Settings
          close={close}
          prefs={prefs}
          save={(p) => {
            changePrefs(p)
            close()
          }}
        />
      )}
      {dialog === 'keys' && <Keys close={close} />}
      {dialog === 'close' && (
        <Confirm
          close={close}
          title="关闭标签"
          text="当前标签包含未保存的修改，关闭后将丢失。确认关闭？"
          proceed={() => {
            removeTabs([closing])
            close()
          }}
        />
      )}
      {dialog === 'clear' && (
        <Confirm
          close={close}
          title="清空编辑器"
          text="确认清空当前标签的命令？清空后可在编辑器内撤销。"
          proceed={() => {
            patch(current.id, { text: '', dirty: true })
            close()
            editor.current?.focus()
          }}
        />
      )}
      {(dialog === 'favorite' || dialog === 'rename') && (
        <NameDialog
          name={current.title}
          favorite={dialog === 'favorite'}
          close={close}
          save={(title) => {
            if (dialog === 'favorite') {
              const item = {
                id: crypto.randomUUID(),
                sourceName: src.name,
                kind: src.kind,
                title,
                text: current.text,
                time: now(),
              }
              if (!changeFavorites([item, ...favorites])) return
              patch(current.id, { dirty: false })
            } else patch(current.id, { title })
            close()
          }}
        />
      )}
      {exporting && (
        <TableExport
          {...exporting}
          close={() => setExporting(undefined)}
          done={(n) => {
            setExporting(undefined)
            toast('已导出 ' + n + ' 行')
          }}
        />
      )}
      {write && (
        <WriteConfirm
          src={write.src}
          stmt={write.text}
          close={() => setWrite(undefined)}
          proceed={() => {
            setWrite(undefined)
            void execute(write.tab, write.src, write.text, write.token)
          }}
        />
      )}
      {notice && (
        <div className="toast" role="status">
          {notice}
        </div>
      )}
    </>
  )
}
createRoot(document.getElementById('root')!).render(
  <LoginGate>{(identity) => <App identity={identity} />}</LoginGate>,
)
