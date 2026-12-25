import { useTeamMode } from './Team'
import { apiFetch } from './model'
import { useEffect, useRef, useState } from 'react'
import {
  Check,
  CircleAlert,
  CircleCheck,
  Eye,
  EyeOff,
  LoaderCircle,
  LockKeyhole,
  ShieldCheck,
  Trash2,
} from 'lucide-react'
import { api, Config, defaults, duration, engines, Prefs, RecordItem, Source } from './model'
import { attributes, environments, parameters, Profile, Environment } from './profile'
import { DbIcon, Modal, SearchBox, Toggle } from './ui'

type Close = { close: () => void }
const ports = {
  mysql: 3306,
  postgres: 5432,
  redis: 6379,
  clickhouse: 9000,
  kafka: 9092,
  doris: 9030,
  elasticsearch: 9200,
  mongodb: 27017,
  rabbitmq: 15672,
  rocketmq: 9876,
}
const initial: Config = {
  kind: 'mysql',
  name: '',
  host: '',
  port: 3306,
  user: '',
  database: '',
  password: '',
  writable: false,
  tls: true,
}
export function Connection({
  close,
  connected,
  saved,
  profile,
}: Close & { connected?: (src: Source) => void; saved?: (p: Profile) => void; profile?: Profile }) {
  const [cfg, setCfg] = useState(() => {
    const c = profile ? parameters(profile) : initial
    if (c.kind === 'clickhouse') return { ...c, writable: false }
    if (c.kind === 'doris') return { ...c, writable: false, protocol: undefined, sasl: undefined }
    if (c.kind === 'elasticsearch') return { ...c, writable: false, protocol: undefined, sasl: undefined }
    if (c.kind === 'mongodb' || c.kind === 'rocketmq')
      return { ...c, writable: false, protocol: undefined, sasl: undefined }
    if (c.kind === 'rabbitmq')
      return {
        ...c,
        writable: false,
        protocol: undefined,
        sasl: undefined,
        database: c.database || '/',
      }
    return c
  })
  const [fields, setFields] = useState(attributes(profile))
  const [keep, setKeep] = useState(!!profile?.hasPassword)
  const production = fields.environment === 'prod'
  const persist = !!saved
  const hasSecret = keep && (!!cfg.password || !!profile?.hasPassword)
  const [show, setShow] = useState(false)
  const [feedback, setFeedback] = useState({ ok: false, message: '' })
  const [busy, setBusy] = useState('')
  const request = useRef<AbortController>()
  useEffect(() => () => request.current?.abort(), [])
  function update(p: Partial<Config>) {
    const next = { ...cfg, ...p }
    if (next.kind === 'clickhouse') next.writable = false
    if (next.kind === 'doris') {
      next.writable = false
      next.protocol = undefined
      next.sasl = undefined
    }
    if (next.kind === 'elasticsearch') {
      next.writable = false
      next.protocol = undefined
      next.sasl = undefined
    }
    if (next.kind === 'mongodb' || next.kind === 'rabbitmq' || next.kind === 'rocketmq') {
      next.writable = false
      next.protocol = undefined
      next.sasl = undefined
    }
    setCfg(next)
    setFeedback({ ok: false, message: '' })
  }
  async function submit(test: boolean) {
    const elasticsearch = cfg.kind === 'elasticsearch'
    const mongodb = cfg.kind === 'mongodb'
    const rocketmq = cfg.kind === 'rocketmq'
    const keptPassword = keep && !!profile?.hasPassword
    if (elasticsearch && (cfg.user.trim() !== '') !== (cfg.password !== '' || keptPassword)) {
      setFeedback({ ok: false, message: 'Elasticsearch 请同时填写用户名和密码，或都留空使用无认证接入' })
      return
    }
    if (mongodb && (cfg.user.trim() !== '') !== (cfg.password !== '' || keptPassword)) {
      setFeedback({ ok: false, message: 'MongoDB 请同时填写用户名和密码，或都留空使用无认证接入' })
      return
    }
    if (rocketmq && (cfg.user.trim() !== '') !== (cfg.password !== '' || keptPassword)) {
      setFeedback({
        ok: false,
        message: 'RocketMQ 请同时填写 AccessKey 和 SecretKey，或都留空使用无认证接入',
      })
      return
    }
    setBusy(test ? 'test' : 'save')
    request.current = new AbortController()
    try {
      if (saved && !test) {
        const body = {
          ...cfg,
          ...fields,
          password: keep ? cfg.password : '',
          forget: !keep,
          startup: fields.startup && hasSecret,
        }
        const record = await api<Profile>(
          profile ? 'profiles/' + profile.id : 'profiles',
          body,
          request.current.signal,
          profile ? 'PUT' : 'POST',
        )
        saved(record)
        return
      }
      const src = await api<Source>(test ? 'test' : 'sources', cfg, request.current.signal)
      if (test) setFeedback({ ok: true, message: '连接测试成功' })
      else connected?.(src)
    } catch (e) {
      setFeedback({ ok: false, message: (e as Error).message })
    } finally {
      setBusy('')
    }
  }
  const redis = cfg.kind === 'redis'
  const clickhouse = cfg.kind === 'clickhouse'
  const kafka = cfg.kind === 'kafka'
  const doris = cfg.kind === 'doris'
  const elasticsearch = cfg.kind === 'elasticsearch'
  const mongodb = cfg.kind === 'mongodb'
  const rabbitmq = cfg.kind === 'rabbitmq'
  const rocketmq = cfg.kind === 'rocketmq'
  const managed = mongodb || rabbitmq || rocketmq
  const sasl = cfg.sasl ?? 'none'
  const protocol = cfg.protocol ?? 'native'
  return (
    <Modal
      title={persist ? (profile ? '编辑资产' : '新建资产') : '新建连接'}
      close={() => !busy && close()}
      wide
    >
      <form
        onSubmit={(e) => {
          e.preventDefault()
          submit((e.nativeEvent as SubmitEvent).submitter?.id === 'test')
        }}
        autoComplete="off"
      >
        <fieldset disabled={!!busy} className={'modal-body form-body ' + (persist ? 'profile-editor' : '')}>
          <div className="profile-core">
            <div className="engine-options">
              {(Object.keys(ports) as Config['kind'][]).map((kind) => (
                <button
                  key={kind}
                  type="button"
                  className={cfg.kind === kind ? 'selected' : ''}
                  onClick={() => {
                    if (kind === 'clickhouse') {
                      update({
                        ...initial,
                        kind,
                        protocol: 'native',
                        port: 9000,
                        user: 'default',
                        database: 'default',
                        writable: false,
                        sasl: undefined,
                      })
                    } else if (kind === 'kafka') {
                      update({
                        ...initial,
                        kind,
                        port: 9092,
                        user: '',
                        password: '',
                        database: '',
                        sasl: 'none',
                        writable: false,
                        tls: false,
                        protocol: undefined,
                      })
                    } else if (kind === 'doris') {
                      update({
                        ...initial,
                        kind,
                        port: 9030,
                        user: 'root',
                        database: '',
                        writable: false,
                        protocol: undefined,
                        sasl: undefined,
                      })
                    } else if (kind === 'elasticsearch') {
                      update({
                        ...initial,
                        kind,
                        port: 9200,
                        user: '',
                        password: '',
                        database: '',
                        writable: false,
                        tls: true,
                        protocol: undefined,
                        sasl: undefined,
                      })
                    } else if (kind === 'mongodb') {
                      update({
                        ...initial,
                        kind,
                        port: 27017,
                        user: '',
                        password: '',
                        database: '',
                        writable: false,
                        tls: true,
                        protocol: undefined,
                        sasl: undefined,
                      })
                    } else if (kind === 'rabbitmq') {
                      update({
                        ...initial,
                        kind,
                        port: 15672,
                        user: 'guest',
                        password: 'guest',
                        database: '/',
                        writable: false,
                        tls: false,
                        protocol: undefined,
                        sasl: undefined,
                      })
                    } else if (kind === 'rocketmq') {
                      update({
                        ...initial,
                        kind,
                        port: 9876,
                        user: '',
                        password: '',
                        database: '',
                        writable: false,
                        tls: false,
                        protocol: undefined,
                        sasl: undefined,
                      })
                    } else {
                      update({
                        ...initial,
                        kind,
                        port: ports[kind],
                        database: kind === 'redis' ? '0' : '',
                        protocol: undefined,
                        sasl: undefined,
                      })
                    }
                  }}
                >
                  <DbIcon kind={kind} size={20} />
                  {engines[kind]}
                  {kind === cfg.kind && <Check size={15} />}
                </button>
              ))}
            </div>
            <label>
              连接名称
              <input
                autoFocus
                required
                maxLength={48}
                placeholder="如 开发环境"
                value={cfg.name}
                onChange={(e) => update({ name: e.target.value })}
              />
            </label>
            <div className="form-row address">
              <label>
                主机地址
                <input
                  required
                  placeholder="主机名或 IP"
                  autoCapitalize="none"
                  value={cfg.host}
                  onChange={(e) => update({ host: e.target.value.trim() })}
                />
              </label>
              <label>
                端口
                <input
                  type="number"
                  min="1"
                  max="65535"
                  required
                  value={cfg.port || ''}
                  onChange={(e) => update({ port: +e.target.value })}
                />
              </label>
            </div>
            {clickhouse && (
              <label>
                连接协议
                <select
                  aria-label="连接协议"
                  value={protocol}
                  onChange={(e) => {
                    const value = e.target.value as 'native' | 'http'
                    update({ protocol: value, port: value === 'http' ? 8123 : 9000 })
                  }}
                >
                  <option value="native">Native（默认端口 9000）</option>
                  <option value="http">HTTP（默认端口 8123）</option>
                </select>
              </label>
            )}
            {kafka && (
              <label>
                SASL 认证
                <select
                  aria-label="SASL 认证"
                  value={sasl}
                  onChange={(e) => {
                    const value = e.target.value as NonNullable<Config['sasl']>
                    update({
                      sasl: value,
                      ...(value === 'none' ? { user: '', password: '' } : {}),
                    })
                  }}
                >
                  <option value="none">无认证（PLAINTEXT / TLS）</option>
                  <option value="plain">SASL/PLAIN</option>
                  <option value="scram-sha-256">SCRAM-SHA-256</option>
                  <option value="scram-sha-512">SCRAM-SHA-512</option>
                </select>
              </label>
            )}
            <div className="form-row">
              <label>
                {kafka
                  ? 'Kafka/SASL 用户名'
                  : elasticsearch
                    ? '用户名（可选）'
                    : mongodb
                      ? '用户名（可选）'
                      : rocketmq
                        ? 'AccessKey（可选）'
                        : '用户名'}
                <input
                  required={
                    kafka
                      ? sasl !== 'none'
                      : elasticsearch
                        ? cfg.password !== '' || (keep && !!profile?.hasPassword)
                        : mongodb || rocketmq
                          ? cfg.password !== '' || (keep && !!profile?.hasPassword)
                          : !redis
                  }
                  disabled={kafka && sasl === 'none'}
                  placeholder={
                    kafka
                      ? sasl === 'none'
                        ? '可选（启用 SASL 时填写）'
                        : 'SASL 用户名'
                      : elasticsearch
                        ? 'Basic 认证用户名（可选）'
                        : mongodb
                          ? '用户名（可选）'
                          : rocketmq
                            ? 'AccessKey（可选）'
                            : rabbitmq
                              ? 'RabbitMQ 用户名'
                              : redis
                                ? '可选，默认 default'
                                : '数据库用户'
                  }
                  value={cfg.user}
                  onChange={(e) => update({ user: e.target.value })}
                />
              </label>
              <label>
                {kafka
                  ? 'Kafka/SASL 密码'
                  : elasticsearch
                    ? '密码（可选）'
                    : mongodb
                      ? '密码（可选）'
                      : rocketmq
                        ? 'SecretKey（可选）'
                        : '密码'}
                <div className="password">
                  <input
                    autoComplete="new-password"
                    type={show ? 'text' : 'password'}
                    disabled={kafka && sasl === 'none'}
                    required={
                      kafka
                        ? sasl !== 'none' && !(profile?.hasPassword && keep)
                        : elasticsearch || mongodb || rocketmq
                          ? cfg.user.trim() !== '' && !(profile?.hasPassword && keep)
                          : false
                    }
                    value={cfg.password}
                    placeholder={
                      kafka && sasl === 'none'
                        ? '可选（启用 SASL 时填写）'
                        : profile?.hasPassword && keep
                          ? '留空保留原密码'
                          : kafka
                            ? 'SASL 密码'
                            : elasticsearch
                              ? 'Basic 认证密码（可选）'
                              : mongodb
                                ? 'MongoDB 密码（可选）'
                                : rocketmq
                                  ? 'SecretKey（可选）'
                                  : rabbitmq
                                    ? 'RabbitMQ 密码'
                                    : '数据库密码'
                    }
                    onChange={(e) => update({ password: e.target.value })}
                  />
                  <button
                    type="button"
                    className="icon"
                    title={show ? '隐藏密码' : '显示密码'}
                    onClick={() => setShow(!show)}
                  >
                    {show ? <EyeOff /> : <Eye />}
                  </button>
                </div>
              </label>
            </div>
            {elasticsearch && (
              <p className="hint">认证可选：用户名与密码同时填写时使用 Basic 认证，两者都留空则无认证。</p>
            )}
            {mongodb && (
              <p className="hint">
                认证可选：用户名与密码同时填写或都留空；数据库留空默认使用 test（authSource=admin）。
              </p>
            )}
            {rocketmq && (
              <p className="hint">
                认证可选：AccessKey 与 SecretKey 同时填写或都留空；命名空间留空使用默认命名空间。
              </p>
            )}
            {!kafka && (
              <label>
                {redis
                  ? 'DB 编号'
                  : elasticsearch
                    ? '默认索引或索引模式（可选）'
                    : mongodb
                      ? '数据库名（可选）'
                      : rabbitmq
                        ? 'Vhost'
                        : rocketmq
                          ? '命名空间（可选）'
                          : '数据库名'}
                <input
                  required={!redis && !elasticsearch && !managed}
                  type={redis ? 'number' : 'text'}
                  min={redis ? 0 : undefined}
                  placeholder={
                    elasticsearch
                      ? '如 logs-*；留空表示全部索引'
                      : mongodb
                        ? 'test（留空默认 test）'
                        : rabbitmq
                          ? '/（默认 vhost）'
                          : rocketmq
                            ? '留空使用默认命名空间'
                            : '要连接的数据库'
                  }
                  value={cfg.database}
                  onChange={(e) => update({ database: e.target.value })}
                />
              </label>
            )}
            <div className="switches">
              <div>
                <LockKeyhole size={15} />
                TLS 验证
                <Toggle label="TLS 验证" on={cfg.tls} set={(tls) => update({ tls })} />
              </div>
              <div>
                <ShieldCheck size={16} />
                只读模式
                <Toggle
                  disabled={clickhouse || doris || elasticsearch || managed || (persist && production)}
                  label="只读模式"
                  on={clickhouse || doris || elasticsearch || managed || !cfg.writable}
                  set={(on) => update({ writable: !on })}
                />
              </div>
            </div>
            {clickhouse && (
              <div className="warning">
                ClickHouse
                当前仅支持只读接入：可用于查询、导出、监控、巡检、告警与同步源，不支持写入、变更工单、数据比对与备份恢复。
              </div>
            )}
            {doris && (
              <div className="warning">
                SelectDB / Doris 当前仅支持只读接入：可用于查询、导出、实时监控、巡检、告警与 SQL
                自动化检查，不支持写入、变更工单、数据比对、数据同步与备份恢复。
              </div>
            )}
            {kafka && (
              <div className="warning">
                Kafka
                连接支持命令行管理主题、消费组与消息抽样；写入类管理命令仅在关闭只读模式后可用，且每次执行前需确认。
              </div>
            )}
            {elasticsearch && (
              <>
                <div className="warning">Elasticsearch 当前仅支持只读接入，不支持写入与变更工单</div>
                <p className="hint">
                  支持 HELP、CLUSTER、NODES、CAT INDICES、MAPPING、COUNT、SEARCH 等只读命令；不支持 SQL
                  查询、数据同步、数据比对、备份恢复、变更工单与 SQL 自动化检查。
                </p>
              </>
            )}
            {mongodb && (
              <>
                <div className="warning">MongoDB 当前仅支持只读接入，不支持写入与变更工单</div>
                <p className="hint">
                  支持 show dbs、show collections、db.stats()、db.getCollection("name").find(...).limit(...)
                  等 mongosh 风格只读命令；不支持 SQL 查询、数据同步、数据比对、备份恢复与自动化检查。
                </p>
              </>
            )}
            {rabbitmq && (
              <>
                <div className="warning">RabbitMQ 当前仅支持只读接入，不支持写入与变更工单</div>
                <p className="hint">
                  通过 Management HTTP API（默认端口 15672）只读访问；支持 LIST QUEUES、LIST CONNECTIONS、LIST
                  CHANNELS、OVERVIEW、HELP 等管理命令。
                </p>
              </>
            )}
            {rocketmq && (
              <>
                <div className="warning">RocketMQ 当前仅支持只读接入，不支持写入与变更工单</div>
                <p className="hint">
                  支持 TOPICS、TOPIC、GROUPS、GROUP、BROKERS、LAG、HELP 等只读管理命令；不支持 SQL
                  查询、数据同步、数据比对、备份恢复与自动化检查。
                </p>
              </>
            )}
            {persist && production && <p className="warning">生产资产强制只读，同一目标不能另建可写连接。</p>}
            {cfg.writable && (
              <div className="warning">
                {redis
                  ? 'Redis 写命令需再次确认。'
                  : kafka
                    ? 'Kafka 管理命令需再次确认。'
                    : '工作台 SQL 写入需提交变更工单，执行前自动备份。'}
              </div>
            )}
            {!cfg.tls && <div className="warning">未启用 TLS，请仅在可信网络中连接。</div>}
            {!persist && <p className="hint">这是临时连接，服务停止后清除。长期使用请在数据源中新建资产。</p>}
          </div>
          {persist && (
            <div className="profile-fields">
              <div className="form-row">
                <label>
                  环境分组
                  <select
                    aria-label="环境分组"
                    value={fields.environment}
                    onChange={(e) => {
                      const environment = e.target.value as Environment
                      setFields({ ...fields, environment })
                      if (environment === 'prod') update({ writable: false })
                    }}
                  >
                    {Object.entries(environments).map(([key, label]) => (
                      <option key={key} value={key}>
                        {label}
                      </option>
                    ))}
                  </select>
                </label>
                <label>
                  负责人
                  <input
                    value={fields.owner}
                    maxLength={64}
                    onChange={(e) => setFields({ ...fields, owner: e.target.value })}
                  />
                </label>
              </div>
              <div className="form-row">
                <label>
                  业务系统
                  <input
                    maxLength={64}
                    value={fields.business}
                    onChange={(e) => setFields({ ...fields, business: e.target.value })}
                  />
                </label>
                <label>
                  所属项目
                  <input
                    maxLength={64}
                    value={fields.project}
                    onChange={(e) => setFields({ ...fields, project: e.target.value })}
                  />
                </label>
              </div>
              <label>
                标签
                <input
                  maxLength={240}
                  placeholder="多个标签用逗号分隔"
                  value={fields.tags}
                  onChange={(e) => setFields({ ...fields, tags: e.target.value })}
                />
              </label>
              <label>
                备注
                <input
                  maxLength={240}
                  value={fields.note}
                  onChange={(e) => setFields({ ...fields, note: e.target.value })}
                />
              </label>
              <div className="profile-options">
                <label>
                  <input type="checkbox" checked={keep} onChange={(e) => setKeep(e.target.checked)} />
                  加密保存密码
                </label>
                {profile?.hasPassword && !keep && <span className="warning">保存后清除原密码</span>}
                <label>
                  <input
                    type="checkbox"
                    disabled={!hasSecret}
                    checked={fields.startup && hasSecret}
                    onChange={(e) => setFields({ ...fields, startup: e.target.checked })}
                  />
                  服务启动时自动连接
                </label>
                <label>
                  <input
                    type="checkbox"
                    checked={fields.restoreAlerts}
                    onChange={(e) => setFields({ ...fields, restoreAlerts: e.target.checked })}
                  />
                  连接成功后恢复已启用的告警
                </label>
              </div>
              <p className="hint">
                启动重连需要保存密码。未勾选保存的密码仅用于本次测试。保存资产不会立即连接。
              </p>
            </div>
          )}
          {feedback.message && (
            <div className={feedback.ok ? 'query-success' : 'query-error'}>
              {feedback.ok ? <CircleCheck /> : <CircleAlert />}
              {feedback.message}
            </div>
          )}
        </fieldset>
        <div className="modal-footer">
          <button
            className="outline"
            type="submit"
            id="test"
            title={
              profile?.hasPassword && !cfg.password ? '请重新输入密码，或在资产列表检测保存的连接' : undefined
            }
            disabled={!!busy || (!!profile?.hasPassword && !cfg.password && keep)}
          >
            {busy === 'test' && <LoaderCircle size={15} className="spin" />}测试连接
          </button>
          <div className="grow" />
          <button className="outline" type="button" onClick={close}>
            取消
          </button>
          <button className="primary" type="submit" disabled={!!busy}>
            {busy === 'save' && <LoaderCircle size={15} className="spin" />}
            {persist ? '保存资产' : '连接并打开'}
          </button>
        </div>
      </form>
    </Modal>
  )
}
export function Settings({ prefs, save, close }: Close & { prefs: Prefs; save: (p: Prefs) => void }) {
  const team = useTeamMode()
  const [p, set] = useState(prefs)
  return (
    <Modal title="工作台设置" close={close}>
      <div className="modal-body">
        {(
          [
            ['font', '编辑器字号', [13, 14, 15, 16, 17, 18, 20], ' px'],
            ['limit', '单次返回上限', [100, 500, 1000, 2000, 5000], ' 行'],
            ['timeout', '执行超时', [5, 10, 15, 30, 60], ' 秒'],
            ['pageSize', '每页显示', [10, 20, 50, 100], ' 行'],
          ] as const
        ).map(([key, label, options, suffix]) => (
          <label key={key} className="setting">
            {label}
            <select value={p[key]} onChange={(e) => set({ ...p, [key]: +e.target.value })}>
              {options.map((n) => (
                <option key={n} value={n}>
                  {n}
                  {suffix}
                </option>
              ))}
            </select>
          </label>
        ))}
        <div className="setting">
          编辑器自动换行
          <Toggle label="编辑器自动换行" on={p.wrap} set={(wrap) => set({ ...p, wrap })} />
        </div>
        <p className="hint">
          返回数据另有 8 MiB 预算。{team ? '团队模式下设置仅在当前页面有效。' : '设置仅保存在当前浏览器中。'}
        </p>
      </div>
      <div className="modal-footer">
        <button className="plain" onClick={() => set(defaults)}>
          恢复默认
        </button>
        <div className="grow" />
        <button className="outline" onClick={close}>
          取消
        </button>
        <button className="primary" onClick={() => save(p)}>
          保存设置
        </button>
      </div>
    </Modal>
  )
}
export function Keys({ close }: Close) {
  return (
    <Modal title="快捷键" close={close}>
      <div className="modal-body">
        {[
          ['运行选中内容或全部命令', '⌘ / Ctrl + Enter'],
          ['格式化 SQL', '⌘ / Ctrl + Shift + F'],
          ['收藏当前命令', '⌘ / Ctrl + S'],
          ['代码补全', 'Ctrl + Space'],
          ['搜索资源', '/'],
          ['查看单元格详情', '双击 / Enter'],
          ['复制选中单元格', '⌘ / Ctrl + C'],
        ].map(([a, b]) => (
          <div className="setting" key={a}>
            {a}
            <kbd>{b}</kbd>
          </div>
        ))}
      </div>
    </Modal>
  )
}
interface LibraryProps {
  history: boolean
  items: RecordItem[]
  open: (item: RecordItem) => void
  remove: (id: string) => void
  clear: () => void
}
export function Library({ history, items, open, remove, clear }: LibraryProps) {
  const team = useTeamMode()
  const [q, set] = useState('')
  const [confirm, setConfirm] = useState(false)
  const filtered = items.filter((i) =>
    (i.title + i.text + i.sourceName).toLowerCase().includes(q.toLowerCase()),
  )
  return (
    <div className="page-inner">
      <div className="page-title">
        <div>
          <h1>{history ? '执行历史' : '收藏夹'}</h1>
          <p>
            {history
              ? '当前页面最近 100 次执行记录，刷新后清空。'
              : team
                ? '收藏仅在当前页面有效，刷新或退出后清空。'
                : '命令保存在当前浏览器中，打开时不会自动执行。'}
          </p>
        </div>
        <SearchBox label="搜索名称、数据源或命令" value={q} change={set} />
        {history && (
          <button className="outline" disabled={!items.length} onClick={() => setConfirm(true)}>
            <Trash2 size={15} />
            清空记录
          </button>
        )}
      </div>
      <div className="list">
        {filtered.map((i) => (
          <div className="record" key={i.id}>
            <div className="record-head">
              <DbIcon kind={i.kind} />
              <strong>{i.title}</strong>
              <span>{i.sourceName}</span>
              {history && (
                <span className={i.success ? 'success' : 'error'}>
                  {i.success ? '执行成功' : '执行失败'} {i.elapsed !== undefined ? duration(i.elapsed) : ''}
                </span>
              )}
              <div className="grow" />
              <small>{i.time}</small>
              <button className="plain" onClick={() => open(i)}>
                在工作台打开
              </button>
              <button className="icon" title="移除" onClick={() => remove(i.id)}>
                <Trash2 />
              </button>
            </div>
            <pre>{i.text}</pre>
          </div>
        ))}
        {!filtered.length && (
          <div className="nothing">
            {q ? '未找到匹配的记录' : history ? '暂无执行历史' : '暂无收藏，在工作台点击星标即可添加'}
          </div>
        )}
      </div>
      {confirm && (
        <Confirm
          title="清空执行历史"
          text="将清空当前页面的全部执行记录，无法恢复。"
          close={() => setConfirm(false)}
          proceed={() => {
            clear()
            setConfirm(false)
          }}
        />
      )}
    </div>
  )
}
export function Confirm({
  title,
  text,
  close,
  proceed,
}: Close & { title: string; text: string; proceed: () => void }) {
  return (
    <Modal title={title} close={close}>
      <div className="modal-body">{text}</div>
      <div className="modal-footer">
        <button className="outline" onClick={close}>
          取消
        </button>
        <button className="primary danger-bg" onClick={proceed}>
          确认
        </button>
      </div>
    </Modal>
  )
}
export function NameDialog({
  name,
  close,
  save,
  favorite,
}: Close & { name: string; save: (name: string) => void; favorite: boolean }) {
  const team = useTeamMode()
  const [value, set] = useState(name)
  return (
    <Modal title={favorite ? '添加到收藏夹' : '重命名标签'} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault()
          if (value.trim()) save(value.trim())
        }}
      >
        <div className="modal-body form-body">
          <label>
            名称
            <input
              autoFocus
              required
              maxLength={64}
              value={value}
              onFocus={(e) => e.target.select()}
              onChange={(e) => set(e.target.value)}
            />
          </label>
          {favorite && (
            <p className="hint">
              {team
                ? '团队模式下收藏仅在当前页面有效。'
                : '命令将明文保存在此浏览器中，请勿收藏含凭据的内容。'}
            </p>
          )}
        </div>
        <div className="modal-footer">
          <button className="outline" type="button" onClick={close}>
            取消
          </button>
          <button className="primary" disabled={!value.trim()}>
            保存
          </button>
        </div>
      </form>
    </Modal>
  )
}
export function WriteConfirm({
  src,
  stmt,
  close,
  proceed,
}: Close & { src: Source; stmt: string; proceed: () => void }) {
  const [name, set] = useState('')
  return (
    <Modal title="确认执行写操作" close={close} wide>
      <div className="modal-body form-body">
        <div className="warning">
          {src.environment === 'prod' ? '生产环境 · ' : ''}即将修改 {src.name} / {src.database}
          。命令会直接提交，无法自动回滚。请先核对备份和回滚方案。
        </div>
        <pre>{stmt}</pre>
        <label>
          请在 60 秒内输入连接名 {src.name} 以确认
          <input autoFocus value={name} onChange={(e) => set(e.target.value)} />
        </label>
      </div>
      <div className="modal-footer">
        <button className="outline" onClick={close}>
          取消
        </button>
        <button className="primary danger-bg" disabled={name !== src.name} onClick={proceed}>
          确认执行
        </button>
      </div>
    </Modal>
  )
}

export function TableExport({
  src,
  table,
  close,
  done,
}: Close & { src: Source; table: import('./model').Table; done: (n: number) => void }) {
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const request = useRef<AbortController>()
  useEffect(() => () => request.current?.abort(), [])
  async function download() {
    request.current = new AbortController()
    setBusy(true)
    setError('')
    try {
      const res = await apiFetch('/api/export', {
        method: 'POST',
        signal: request.current.signal,
        headers: { 'Content-Type': 'application/json', 'X-DataDeck': '1' },
        body: JSON.stringify({ source: src.id, namespace: table.namespace, table: table.name }),
      })
      if (!res.ok) throw new Error((await res.json()).error)
      const csv = await res.blob()
      const link = document.createElement('a')
      link.href = URL.createObjectURL(csv)
      link.download = [src.name, table.namespace, table.name, Date.now()].filter(Boolean).join('_') + '.csv'
      link.click()
      setTimeout(() => URL.revokeObjectURL(link.href), 1000)
      done(Number(res.headers.get('X-Export-Rows')))
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setBusy(false)
    }
  }
  return (
    <Modal title="导出整表" close={close}>
      <div className="modal-body form-body">
        <strong>{[src.name, table.namespace, table.name].filter(Boolean).join(' / ')}</strong>
        <p>读取所有列并下载 UTF-8 CSV。超过 10 万行、32 MiB 或 60 秒将中止导出，不生成部分文件。</p>
        <p className="hint">导出内容不脱敏，请确认有权保存该表的数据。</p>
        {error && <div className="query-error">{error}</div>}
      </div>
      <div className="modal-footer">
        <button className="outline" onClick={close}>
          取消
        </button>
        <button className="primary" onClick={download} disabled={busy}>
          {busy && <LoaderCircle size={16} className="spin" />}导出 CSV
        </button>
      </div>
    </Modal>
  )
}
