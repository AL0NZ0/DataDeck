import { supports, canWrite } from './capabilities'
import { useActor } from './Team'
import { outcomes } from './SyncReview'
import { useCallback, useEffect, useRef, useState } from 'react'
import { ClipboardCheck, History, Plus, RefreshCw, ShieldCheck, Undo2 } from 'lucide-react'
import { api, engines, Source } from './model'
import { Modal, SearchBox } from './ui'
import './changes.css'

const labels: Record<string, string> = {
  pending: '待审批',
  approved: '待执行',
  scheduled: '已预约',
  running: '执行中',
  success: '已执行',
  failed: '执行失败',
  rejected: '已驳回',
  cancelled: '已撤销',
  expired: '已失效',
  restoring: '回滚中',
  rolledback: '已回滚',
  unknown: '结果待核实',
  reviewed: '已核实',
}
const date = (v: string) => new Date(v).toLocaleString('zh-CN', { hour12: false })
const sample = 'UPDATE products SET price = 199 WHERE id = 2;'
type Risk = {
  verb: string
  table: string
  shape: string
  risk: string
  matched: number
  rows: number
  keyed: boolean
  matchColumns?: string
}
export type Order = Risk & {
  wholeDatabase?: boolean
  id: string
  kind: Source['kind']
  name: string
  status: string
  expires: string
  runAt?: string
  events: { at: string; status: string; actor: string; note: string; outcome?: keyof typeof outcomes }[]
  backup?: string
  rollbackSafety?: string
  affected: number
}
type Rollback = {
  token: string
  expires: string
  tables: { targetRows: number; rows: number; statements: string[] }[]
}
type Book = { personal?: boolean; orders: Order[]; keyRequired: boolean }
export type Draft = { source: string; sql: string }
type Props = { sources: Source[]; initial?: Draft; initialOrder?: string; clear: () => void }
function RiskView({ v, kind }: { v: Risk; kind?: Source['kind'] }) {
  const direct = supports(kind, 'direct')
  return (
    <div className="cr-risk">
      <div className={'cr-rank ' + v.risk}>
        <ShieldCheck size={16} />
        {v.risk === 'high' ? '高风险' : '中风险'} · {v.verb}
      </div>
      <div>
        目标表 <b>{v.table}</b>
      </div>
      <div>
        {v.verb === 'INSERT' ? '预计新增' : '条件命中'} <b>{v.matched} 行</b>
      </div>
      <div>
        {direct ? '当前表行数' : '全表备份'} <b>{v.rows} 行</b>
      </div>
      {kind === 'mysql' && (
        <>
          <div>
            SQL 会话时区 <b>UTC (+00:00)</b>
          </div>
          {v.matchColumns && (
            <small>
              命中条件列 <b>{v.matchColumns}</b>
              {v.keyed && ' · 已按完整主键定位'}
            </small>
          )}
        </>
      )}
      {!v.keyed && v.verb !== 'INSERT' && (
        <small>
          {kind === 'clickhouse'
            ? 'ClickHouse 排序键不保证唯一，请核对全部命中行。'
            : kind === 'mysql'
              ? '未按完整主键定位，请在工作台使用相同条件核对命中记录。'
              : '未按完整主键定位，请核对命中范围。'}
        </small>
      )}
      {direct && <small>直写没有事务、自动备份或回滚。请避免其他应用同时写入。</small>}
    </div>
  )
}
function NewOrder({
  draft,
  sources,
  close,
  done,
}: {
  draft: Draft
  sources: Source[]
  close: () => void
  done: (id: string) => void
}) {
  const [source, select] = useState(draft.source)
  const [sql, edit] = useState(draft.sql)
  const account = useActor()
  const [actor, sign] = useState(account)
  const [note, write] = useState('')
  const [risk, set] = useState<Risk & { digest: string }>()
  const [error, fail] = useState('')
  const [busy, block] = useState(false)
  const target = sources.find((s) => s.id === source)
  async function send() {
    block(true)
    fail('')
    try {
      if (!risk) {
        set(await api<Risk & { digest: string }>('changes/preview', { source, sql }))
        return
      }
      const order = await api<Order>('changes', { source, sql, digest: risk.digest, actor, note })
      done(order.id)
    } catch (e) {
      fail((e as Error).message)
      set(undefined)
    } finally {
      block(false)
    }
  }
  return (
    <Modal title="新建变更工单" wide close={() => !busy && close()}>
      <fieldset className="modal-body cr-form" disabled={busy}>
        <label>
          目标连接
          <select
            value={source}
            onChange={(e) => {
              select(e.target.value)
              set(undefined)
              fail('')
              edit('')
            }}
          >
            {sources.map((s) => (
              <option key={s.id} value={s.id}>
                {s.name} · {engines[s.kind]} · {s.database}
                {s.demo ? '（隔离演练）' : ''}
              </option>
            ))}
          </select>
        </label>
        <div className="cr-line">
          <strong>变更 SQL</strong>
          <span className="grow" />
          {target?.syncOnly && (
            <button
              className="plain"
              onClick={() => {
                edit(sample)
                set(undefined)
                fail('')
              }}
            >
              填入演练 SQL
            </button>
          )}
        </div>
        <textarea
          spellCheck={false}
          aria-label="变更 SQL"
          value={sql}
          onChange={(e) => {
            edit(e.target.value)
            set(undefined)
            fail('')
          }}
          placeholder="UPDATE 表名 SET 字段 = 常量 WHERE 主键 = 常量"
        />
        <small>
          {supports(target?.kind, 'direct')
            ? '仅单表 INSERT、UPDATE 或 DELETE。更新和删除会核对命中行内容，上限 1000 行、512 列、16 MiB。直写无事务、无自动备份，不支持回滚。'
            : '仅单表 INSERT、UPDATE 或 DELETE。条件使用等值匹配，可用 AND 连接。最多命中 1000 行。评估会读取整表，执行和回滚会锁表。'}
          {target?.kind === 'mysql' && ' 工作台和工单均按 UTC 解释 TIMESTAMP，DATETIME 不做时区换算。'}
          {target?.kind === 'doris' && ' 更新和删除要求 Unique Key 表，条件须包含完整 Key。'}
          {target?.kind === 'clickhouse' && ' 禁止覆盖整表的更新和删除。'}
          {target?.kind === 'postgres' ? ' 未指定模式时使用 public。' : ''}
        </small>
        {risk && <RiskView v={risk} kind={target?.kind} />}
        <div className="cr-pair">
          <label>
            申请人
            <input value={actor} readOnly={!!account} maxLength={40} onChange={(e) => sign(e.target.value)} />
          </label>
          <label>
            变更原因
            <input
              value={note}
              maxLength={240}
              onChange={(e) => write(e.target.value)}
              placeholder="请勿填写敏感数据"
            />
          </label>
        </div>
        <small>
          工单 30
          分钟内有效。断开连接或服务重启后待办失效。原文只在待审批、待执行时可查看，审计保留参数化语句。
        </small>
        {error && (
          <div role="alert" className="query-error">
            {error}
          </div>
        )}
      </fieldset>
      <div className="modal-footer">
        <button className="outline" disabled={busy} onClick={close}>
          取消
        </button>
        <button
          className="primary"
          disabled={busy || !target || !sql.trim() || (!!risk && (!actor.trim() || !note.trim()))}
          onClick={send}
        >
          {busy ? '处理中…' : risk ? '提交审批' : '评估风险'}
        </button>
      </div>
    </Modal>
  )
}
function Detail({
  v,
  source,
  personal,
  needsKey,
  reload,
}: {
  v: Order
  source?: Source
  personal?: boolean
  needsKey: boolean
  reload: () => void
}) {
  const account = useActor()
  const [actor, sign] = useState(account)
  const [note, comment] = useState('')
  const [outcome, choose] = useState('')
  const [key, credential] = useState('')
  const [confirm, type] = useState('')
  const [sql, show] = useState('')
  const [plan, preview] = useState<Rollback>()
  const [error, fail] = useState('')
  const [busy, block] = useState(false)
  const [when, setWhen] = useState('')
  const path = 'changes/' + v.id
  const direct = supports(v.kind, 'direct')
  const pending = v.status === 'pending',
    approved = v.status === 'approved',
    scheduled = v.status === 'scheduled',
    success = v.status === 'success'
  useEffect(() => {
    if (!pending && !approved && !scheduled) return
    const ctrl = new AbortController()
    api<{ sql: string }>(path, undefined, ctrl.signal)
      .then((data) => {
        if (!ctrl.signal.aborted) show(data.sql)
      })
      .catch((e) => {
        if (!ctrl.signal.aborted) fail(e.message)
      })
    return () => ctrl.abort()
  }, [path, pending, approved, scheduled])
  async function act(action: string) {
    block(true)
    fail('')
    try {
      if (action === 'review') {
        await api(path + '/review', {
          at: v.events[v.events.length - 1].at,
          confirm,
          note: note.trim(),
          outcome,
        })
        reload()
        return
      }
      const body = {
        actor,
        note,
        action,
        confirm,
        source: source?.id,
        key: action === 'approve' || action === 'reject' ? key : undefined,
        token: plan?.token,
        runAt: action === 'schedule' ? new Date(when).toISOString() : undefined,
      }
      if (action === 'rollbackPreview') {
        preview(await api<Rollback>(path, body))
        type('')
      } else {
        await api(path, body)
        reload()
      }
    } catch (e) {
      fail((e as Error).message)
      if (action === 'execute' || action === 'rollback') {
        preview(undefined)
        reload()
      }
    } finally {
      block(false)
      credential('')
    }
  }
  const submit = !actor.trim() || busy
  const noReview = submit || !sql || !note.trim() || ((personal || needsKey) && !key)
  return (
    <section className="sync-card cr-detail">
      <div className="cr-line">
        <h2>
          {v.name} · {v.table}
        </h2>
        <span className={'cr-tag ' + v.status}>{labels[v.status]}</span>
      </div>
      <small>
        {engines[v.kind]} · 工单 {v.id}
      </small>
      <RiskView v={v} kind={v.kind} />
      <h3>{pending || approved || scheduled ? '待执行原文' : '参数化语句'}</h3>
      <pre>{pending || approved || scheduled ? sql || '正在读取…' : v.shape}</pre>
      {v.backup && (
        <p>
          保护备份 <code>{v.backup}</code>
          {(success || v.status === 'rolledback') && ' · 影响 ' + v.affected + ' 行'}
        </p>
      )}
      {v.rollbackSafety && (
        <p>
          回滚前保护备份 <code>{v.rollbackSafety}</code>
        </p>
      )}
      {success && direct && (
        <p>
          <small>直写工单不生成保护备份，也不支持自动回滚；如需修正请新建变更工单。</small>
        </p>
      )}
      {v.status === 'unknown' && (
        <fieldset className="cr-form" disabled={busy}>
          <div role="alert" className="query-error">
            {direct ? '直写可能已生效，请核对目标数据与执行结果。' : '请先核对目标数据和保护备份。'}
            核实前暂停对同一目标表的写入。登记仅记录结论，不会重试或回滚工单。
          </div>
          <label>
            核实结论
            <select aria-label="核实结论" value={outcome} onChange={(e) => choose(e.target.value)}>
              <option value="">选择已确认的结果</option>
              {Object.entries(outcomes).map(([value, label]) => (
                <option key={value} value={value}>
                  {label}
                </option>
              ))}
            </select>
          </label>
          <label>
            核实依据（请勿填写 SQL、凭据或业务数据）
            <input
              aria-label="核实依据"
              maxLength={200}
              value={note}
              onChange={(e) => comment(e.target.value)}
            />
          </label>
          <label>
            输入目标连接名 {v.name} 确认
            <input
              aria-label="核实目标连接名"
              autoComplete="off"
              value={confirm}
              onChange={(e) => type(e.target.value)}
            />
          </label>
          <button
            className="primary"
            disabled={submit || !outcome || !note.trim() || confirm !== v.name}
            onClick={() => act('review')}
          >
            登记核实结果
          </button>
        </fieldset>
      )}
      <h3>
        <History size={15} /> 审计记录
      </h3>
      <ol>
        {v.events.map((event, i) => (
          <li key={i}>
            <time>{date(event.at)}</time>
            <strong>
              {event.actor} · {labels[event.status]}
            </strong>
            <span>
              {event.outcome && outcomes[event.outcome] + ' · '}
              {event.note}
            </span>
          </li>
        ))}
      </ol>
      {(pending || approved) && (
        <small>
          有效期至 {date(v.expires)}。
          {needsKey
            ? '审批须提供独立口令。'
            : personal
              ? '请重新输入 admin 登录密码。'
              : '当前未配置审批口令。'}
          {personal
            ? '个人模式由 admin 二次确认。'
            : account
              ? '使用当前登录账号，申请人不能自行审批。'
              : '人工署名不代表已验证身份。'}
        </small>
      )}
      {success && !plan && !direct && (
        <div className="cr-line">
          <button className="outline" disabled={!source || busy} onClick={() => act('rollbackPreview')}>
            <Undo2 size={15} />
            预览回滚
          </button>
          <small>{!source ? '请重新连接原目标' : '将校验变更后的表结构与数据。'}</small>
        </div>
      )}
      {plan && (
        <div className="cr-danger">
          <strong>回滚会覆盖整表</strong>
          <p>
            当前 {plan.tables[0].targetRows} 行，将写回 {plan.tables[0].rows}{' '}
            行。回滚前另做保护备份。确认有效期至 {date(plan.expires)}。
          </p>
          <pre>{plan.tables[0].statements.join('\n')}</pre>
        </div>
      )}
      {scheduled && v.runAt && (
        <div className="cr-form">
          <strong>预计执行 {date(v.runAt)}</strong>
          <small>仅执行一次，超时不补跑。断开、重启或数据变化时不写入。</small>
          <label>
            操作人
            <input value={actor} readOnly={!!account} maxLength={40} onChange={(e) => sign(e.target.value)} />
          </label>
          <button className="outline" disabled={submit} onClick={() => act('cancel')}>
            撤销预约及工单
          </button>
        </div>
      )}
      {(pending || approved || plan) && (
        <fieldset className="cr-form" disabled={busy}>
          <div className="cr-pair">
            <label>
              {pending ? '审批人' : '操作人'}
              <input
                maxLength={40}
                autoComplete="off"
                value={actor}
                readOnly={!!account}
                onChange={(e) => sign(e.target.value)}
              />
            </label>
            {pending ? (
              <label>
                审批意见
                <input
                  maxLength={240}
                  value={note}
                  onChange={(e) => comment(e.target.value)}
                  placeholder="请勿填写敏感数据"
                />
              </label>
            ) : (
              <label>
                确认连接名称
                <input value={confirm} onChange={(e) => type(e.target.value)} placeholder={v.name} />
              </label>
            )}
          </div>
          {pending && (personal || needsKey) && (
            <label>
              {needsKey ? '审批口令' : '登录密码'}
              <input
                type="password"
                autoComplete="off"
                value={key}
                onChange={(e) => credential(e.target.value)}
              />
            </label>
          )}
          {approved && (
            <>
              <label>
                预约执行时间（可选，本地时间）
                <input
                  type="datetime-local"
                  step="1"
                  value={when}
                  onChange={(e) => setWhen(e.target.value)}
                />
              </label>
              <small>
                {direct
                  ? '留空立即执行。预约仅执行一次，须早于工单失效时间。执行前会复核表结构和命中范围，无法隔离外部并发写入。'
                  : '留空立即执行。预约时间须早于工单失效时间，仅执行一次。自动备份，数据变化或备份失败时停止。'}
              </small>
            </>
          )}
          <div className="cr-line">
            {plan ? (
              <button className="plain" onClick={() => preview(undefined)}>
                取消回滚
              </button>
            ) : (
              <button className="plain" disabled={submit} onClick={() => act('cancel')}>
                撤销工单
              </button>
            )}
            <span className="grow" />
            {pending ? (
              <>
                <button className="outline" disabled={noReview} onClick={() => act('reject')}>
                  驳回
                </button>
                <button className="primary" disabled={noReview} onClick={() => act('approve')}>
                  审批通过
                </button>
              </>
            ) : (
              <button
                className={'primary' + (plan ? ' danger-bg' : '')}
                disabled={submit || !source || confirm !== v.name || (approved && !sql)}
                onClick={() => act(plan ? 'rollback' : when ? 'schedule' : 'execute')}
              >
                {busy
                  ? '处理中…'
                  : plan
                    ? '确认回滚'
                    : direct
                      ? when
                        ? '确认预约执行'
                        : '确认执行'
                      : when
                        ? '确认预约执行'
                        : '备份并执行'}
              </button>
            )}
          </div>
        </fieldset>
      )}
      {error && (
        <div role="alert" className="query-error">
          {error}
        </div>
      )}
    </section>
  )
}
export function Changes({ sources, initial, initialOrder = '', clear }: Props) {
  const targets = sources.filter((s) => supports(s.kind, 'change') && canWrite(s))
  const [draft, compose] = useState(initial)
  const [book, set] = useState<Book>({ orders: [], keyRequired: false })
  const [id, pick] = useState(initialOrder)
  const [q, search] = useState(initialOrder)
  const [filter, select] = useState('')
  const [error, fail] = useState('')
  const request = useRef<AbortController>()
  const get = useCallback(async () => {
    request.current?.abort()
    const ctrl = (request.current = new AbortController())
    try {
      const data = await api<Book>('changes', undefined, ctrl.signal)
      if (!ctrl.signal.aborted) {
        set(data)
        fail('')
      }
    } catch (e) {
      if (!ctrl.signal.aborted) fail((e as Error).message)
    }
  }, [])
  useEffect(() => {
    get()
    const timer = setInterval(() => {
      if (!document.hidden) get()
    }, 15000)
    return () => {
      clearInterval(timer)
      request.current?.abort()
    }
  }, [get])
  const shown = book.orders.filter(
    (o) =>
      (!filter || filter === o.status) &&
      [o.name, o.table, o.id, o.verb, o.events[0].actor, o.events[0].note]
        .join(' ')
        .toLowerCase()
        .includes(q.trim().toLowerCase()),
  )
  const current = shown.find((o) => o.id === id) ?? shown[0]
  const close = () => {
    compose(undefined)
    clear()
  }
  return (
    <main className="page sync-page">
      <div className="page-inner cr-page">
        <div className="page-title cr-line">
          <div>
            <h1>变更工单</h1>
            <p>评估影响范围，复核后执行。生产资产强制只读。</p>
          </div>
          <span className="grow" />
          <button className="outline" onClick={get}>
            <RefreshCw size={15} />
            刷新
          </button>
          <button className="primary" onClick={() => compose({ source: targets[0]?.id || '', sql: '' })}>
            <Plus size={16} />
            新建工单
          </button>
        </div>
        {error && (
          <div role="alert" className="query-error">
            {error}
          </div>
        )}
        <div className="cr-grid">
          <section className="sync-card cr-list">
            <div className="cr-line">
              <SearchBox label="搜索工单、表名或申请人" value={q} change={search} />
              <select aria-label="工单状态" value={filter} onChange={(e) => select(e.target.value)}>
                <option value="">全部状态</option>
                {Object.entries(labels).map(([k, v]) => (
                  <option key={k} value={k}>
                    {v}
                  </option>
                ))}
              </select>
            </div>
            <div className="cr-buttons">
              {shown.map((v) => (
                <button
                  className="cr-row"
                  key={v.id}
                  onClick={() => pick(v.id)}
                  aria-pressed={current?.id === v.id}
                >
                  <span className="cr-line">
                    <strong>
                      {v.verb} · {v.table}
                    </strong>
                    <span className={'cr-tag ' + v.status}>{labels[v.status]}</span>
                  </span>
                  <span>{v.events[0].note}</span>
                  <small>
                    {v.name} · {v.events[0].actor} · {date(v.events[0].at)}
                  </small>
                </button>
              ))}
              {!shown.length && <p>{book.orders.length ? '没有匹配的工单' : '暂无工单'}</p>}
            </div>
          </section>
          {current ? (
            <Detail
              key={current.id + current.status}
              v={current}
              personal={book.personal}
              needsKey={book.keyRequired}
              source={targets.find((s) => s.name === current.name && s.kind === current.kind)}
              reload={get}
            />
          ) : (
            <section className="sync-card cr-empty">
              <ClipboardCheck size={36} />
              <h2>{book.orders.length ? '请选择其他筛选条件' : '先在隔离库演练一次变更'}</h2>
              {!book.orders.length && (
                <>
                  <p>在 sync_demo 修改一行示例数据，体验审批、备份与回滚。</p>
                  <button className="outline" onClick={() => compose({ source: 'sync_demo', sql: sample })}>
                    新建演练工单
                  </button>
                </>
              )}
            </section>
          )}
        </div>
        {draft && (
          <NewOrder
            draft={draft}
            sources={targets}
            close={close}
            done={(id) => {
              close()
              pick(id)
              select('')
              search('')
              get()
            }}
          />
        )}
      </div>
    </main>
  )
}
