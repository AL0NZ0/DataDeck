import { useCallback, useEffect, useRef, useState } from 'react'
import {
  Activity,
  Bell,
  Database,
  FileUp,
  Plus,
  RadioTower,
  RefreshCw,
  ShieldCheck,
  Trash2,
  Unplug,
} from 'lucide-react'
import { api, engines, Source } from './model'
import { DbIcon, Modal, SearchBox } from './ui'
import { Confirm, Connection } from './Dialogs'
import { Destination, environments, Profile } from './profile'
import { ProfileImport } from './ProfileImport'
import { formatTime } from './sync'
import './profiles.css'

type Props = {
  sources: Source[]
  connect: () => void
  connected: (s: Source) => void
  remove: (s: Source) => void
  open: (s: Source) => void
  go: (where: Destination, id: string) => void
  toast: (msg: string) => void
}
type Trial = { p: Profile; op: 'connect' | 'check' }
const match = (needle: string, ...parts: string[]) => parts.some((v) => v.toLowerCase().includes(needle))

export function Sources({ sources, connect, connected, remove, open, go, toast }: Props) {
  const [profiles, set] = useState<Profile[]>([])
  const [error, fail] = useState('')
  const [query, search] = useState('')
  const [env, choose] = useState('')
  const [engine, filter] = useState('')
  const [editing, edit] = useState<Profile | null>()
  const [importing, upload] = useState(false)
  const [deleting, discard] = useState<Profile>()
  const [leaving, leave] = useState<Source>()
  const [prompt, ask] = useState<Trial>()
  const [checking, mark] = useState<string[]>([])
  const [batch, setBatch] = useState('')
  const [ready, loaded] = useState(false)
  const current = useRef(0)
  const cancel = useRef<AbortController>()
  const refresh = useCallback(async () => {
    const n = ++current.current
    try {
      const list = await api<Profile[]>('profiles')
      if (n === current.current) {
        set(list)
        loaded(true)
        fail('')
      }
    } catch (e) {
      if (n === current.current) fail((e as Error).message)
    }
  }, [])
  useEffect(() => {
    refresh()
    return () => {
      current.current++
      cancel.current?.abort()
    }
  }, [refresh])
  useEffect(() => {
    if (!profiles.some((p) => p.busy)) return
    const timer = setTimeout(refresh, 1200)
    return () => clearTimeout(timer)
  }, [profiles, refresh])
  const linked = (p: Profile) => sources.find((s) => s.profileId === p.id)
  const busy = (p: Profile) => p.busy || checking.includes(p.id)
  const needle = query.trim().toLowerCase()
  const visible = profiles.filter(
    (p) =>
      (!engine || p.kind === engine) &&
      (!env || p.environment === env) &&
      match(needle, p.name, p.host, p.database, p.owner, p.tags, p.business, p.project, p.note),
  )
  const others = sources.filter(
    (s) =>
      !s.profileId &&
      !env &&
      (!engine || s.kind === engine) &&
      match(needle, s.name, s.database, engines[s.kind]),
  )
  const count = profiles.filter(linked).length
  const problems = profiles.filter((p) => p.check?.error).length
  const clear = () => {
    search('')
    choose('')
    filter('')
  }
  async function run({ op, p }: Trial, password = '') {
    mark((ids) => [...ids, p.id])
    try {
      const src = await api<Source>('profiles/' + p.id + '/' + op, { password })
      if (op === 'connect') connected(src)
      toast(op === 'connect' ? '已连接 ' + p.name : '连接检测成功')
    } catch (e) {
      toast((e as Error).message)
    } finally {
      await refresh()
      mark((ids) => ids.filter((id) => id !== p.id))
    }
  }
  function attempt(p: Profile, op: Trial['op']) {
    if (p.hasPassword || (['elasticsearch', 'mongodb', 'rocketmq'].includes(p.kind) && !p.user))
      void run({ op, p })
    else ask({ op, p })
  }
  async function checkAll() {
    const controller = (cancel.current = new AbortController())
    const queue = visible.filter((p) => !busy(p))
    const total = queue.length
    let done = 0,
      failed = 0
    mark(queue.map((p) => p.id))
    setBatch('检测中 0 / ' + total)
    async function worker() {
      while (queue.length && !controller.signal.aborted) {
        const p = queue.shift()!
        try {
          await api('profiles/' + p.id + '/check', {}, controller.signal)
        } catch {
          failed++
        }
        done++
        setBatch('检测中 ' + done + ' / ' + total)
      }
    }
    await Promise.all(Array.from({ length: 4 }, worker))
    if (controller.signal.aborted) return
    await refresh()
    mark([])
    setBatch('')
    toast('检测完成，成功 ' + (done - failed) + ' 条，失败 ' + failed + ' 条')
  }
  const shortcuts = (s: Source) => (
    <div className="profile-links">
      <button onClick={() => open(s)}>打开工作台</button>
      <button onClick={() => go('live', s.id)}>实时监控</button>
      <button onClick={() => go('alerts', s.id)}>告警配置</button>
      {s.kind !== 'redis' &&
        s.kind !== 'clickhouse' &&
        s.kind !== 'kafka' &&
        s.kind !== 'doris' &&
        s.kind !== 'elasticsearch' &&
        s.kind !== 'mongodb' &&
        s.kind !== 'rabbitmq' &&
        s.kind !== 'rocketmq' && <button onClick={() => go('backup', s.id)}>备份</button>}
      <button onClick={() => go('inspection', s.id)}>巡检</button>
      {!s.demo && (
        <button onClick={() => leave(s)}>
          <Unplug size={13} />
          断开
        </button>
      )}
    </div>
  )
  return (
    <div className="page-inner profiles">
      <div className="page-title">
        <div>
          <h1>数据源</h1>
          <p>集中管理数据库资产、连接状态和重启后的监控策略。</p>
        </div>
        <div className="profile-tools">
          <button className="outline" onClick={connect}>
            新建连接
          </button>
          <button className="outline" onClick={() => upload(true)}>
            <FileUp size={15} />
            批量导入
          </button>
          <button className="primary" onClick={() => edit(null)}>
            <Plus size={16} />
            新建资产
          </button>
        </div>
      </div>
      <div className="profile-stats sync-card">
        {(
          [
            ['已保存资产', profiles.length, Database],
            ['已连接', count, RadioTower],
            ['检测异常', problems, Activity],
            ['启动重连', profiles.filter((p) => p.startup).length, RefreshCw],
          ] as const
        ).map(([label, value, Icon]) => (
          <div key={label}>
            <Icon size={18} />
            <span>{label}</span>
            <strong>{value}</strong>
          </div>
        ))}
      </div>
      <div className="profile-toolbar">
        <div className="profile-tabs">
          {[['', '全部环境'], ...Object.entries(environments)].map(([k, label]) => (
            <button key={k} aria-pressed={env === k} onClick={() => choose(k)}>
              {label}
              {k && <small>{profiles.filter((p) => p.environment === k).length}</small>}
            </button>
          ))}
        </div>
        <div className="grow" />
        <select aria-label="引擎筛选" value={engine} onChange={(e) => filter(e.target.value)}>
          <option value="">全部引擎</option>
          {Object.entries(engines).map(([k, name]) => (
            <option key={k} value={k}>
              {name}
            </option>
          ))}
        </select>
        <SearchBox label="名称、主机、负责人、标签" value={query} change={search} />
        <button
          className="outline"
          disabled={!!checking.length || !visible.some((p) => !p.busy)}
          onClick={() => setBatch('确认')}
        >
          <Activity size={15} />
          {batch && batch !== '确认' ? batch : '批量检测'}
        </button>
        <button className="icon" title="刷新资产" onClick={refresh}>
          <RefreshCw size={16} />
        </button>
      </div>
      {error && (
        <div role="alert" className="query-error">
          {error}
        </div>
      )}
      {ready && !visible.length && (
        <div className="sync-card profile-intro">
          <ShieldCheck size={24} />
          <div>
            <h2>{profiles.length || env || engine || needle ? '没有匹配的资产' : '保存常用数据库'}</h2>
            <p>
              {profiles.length || env || engine || needle
                ? '调整环境、引擎或搜索条件。'
                : '资产配置加密保存在服务端，可选择保存密码、自动重连和恢复告警。'}
            </p>
          </div>
          <div className="grow" />
          {profiles.length || env || engine || needle ? (
            <button className="outline" onClick={clear}>
              清除筛选
            </button>
          ) : (
            <button className="outline" onClick={() => edit(null)}>
              添加第一个资产
            </button>
          )}
        </div>
      )}
      {Object.entries(environments).map(([key, name]) => {
        const rows = visible.filter((p) => p.environment === key)
        if (!rows.length) return null
        return (
          <section key={key} className={'profile-group ' + key}>
            <h2>
              <i />
              {name}环境 <small>{rows.length}</small>
            </h2>
            {rows.map((p) => {
              const s = linked(p)
              const last = p.check
              return (
                <article key={p.id} className="sync-card profile-item source-record">
                  <div className="profile-row">
                    <div className="profile-name">
                      <DbIcon kind={p.kind} size={21} />
                      <strong>{p.name}</strong>
                      <span className="profile-environment">{name}</span>
                      <small>
                        {p.writable ? '可写' : '只读'} · {p.tls ? 'TLS' : '无 TLS'}
                      </small>
                    </div>
                    <div className="grow" />
                    <span className={'profile-status ' + (last?.error ? 'bad' : s ? 'ok' : '')}>
                      {busy(p)
                        ? '处理中'
                        : last?.error
                          ? '检测异常'
                          : s
                            ? '已连接'
                            : last
                              ? '可达 · 未连接'
                              : '未连接'}
                    </span>
                    <div className="profile-tools">
                      <button disabled={busy(p) || !!batch} onClick={() => attempt(p, 'check')}>
                        检测
                      </button>
                      <button disabled={busy(p)} onClick={() => edit(p)}>
                        编辑
                      </button>
                      <button
                        className="icon"
                        title={s ? '断开后可删除' : '删除资产'}
                        disabled={!!s || busy(p)}
                        onClick={() => discard(p)}
                      >
                        <Trash2 size={15} />
                      </button>
                      {!s && (
                        <button
                          className="primary"
                          disabled={busy(p) || !!batch}
                          onClick={() => attempt(p, 'connect')}
                        >
                          连接
                        </button>
                      )}
                    </div>
                  </div>
                  <div className="profile-info">
                    <div>
                      引擎与地址
                      <b>
                        {engines[p.kind]} {last?.version} · {p.host}:{p.port}
                        {p.kind === 'kafka'
                          ? ' · SASL ' + (p.sasl ?? 'none')
                          : p.kind === 'elasticsearch'
                            ? ' / ' + (p.database || '全部索引')
                            : p.kind === 'mongodb'
                              ? ' / ' + (p.database || 'test')
                              : p.kind === 'rabbitmq'
                                ? ' vhost ' + (p.database || '/')
                                : p.kind === 'rocketmq'
                                  ? p.database
                                    ? ' / 命名空间 ' + p.database
                                    : ''
                                  : ' / ' + p.database}
                      </b>
                    </div>
                    <div>
                      业务系统 / 项目
                      <b>
                        {p.business || '—'} / {p.project || '—'}
                      </b>
                    </div>
                    <div>
                      负责人<b>{p.owner || '—'}</b>
                    </div>
                    <div>
                      最近检测
                      <b>
                        {last
                          ? formatTime(last.at) + (last.error ? '' : ' · ' + last.ms.toFixed(1) + ' ms')
                          : '尚未检测'}
                      </b>
                    </div>
                  </div>
                  {last?.error && <p className="profile-problem">{last.error}</p>}
                  {p.note && <p className="profile-note">{p.note}</p>}
                  <div className="profile-foot">
                    <div className="profile-flags">
                      {p.tags
                        .split(/[,，]/)
                        .map((t) => t.trim())
                        .filter(Boolean)
                        .map((t, i) => (
                          <span key={i}>{t}</span>
                        ))}
                      <small>{p.hasPassword ? '已存密码' : '未存密码'}</small>
                      {p.startup && (
                        <small>
                          <RefreshCw size={12} />
                          启动重连
                        </small>
                      )}
                      {p.restoreAlerts && (
                        <small>
                          <Bell size={12} />
                          恢复告警
                        </small>
                      )}
                    </div>
                    {s && shortcuts(s)}
                  </div>
                </article>
              )
            })}
          </section>
        )
      })}
      {!!others.length && (
        <section className="profile-group">
          <h2>
            临时连接与示例 <small>{others.length}</small>
          </h2>
          <div className="sync-card">
            {others.map((s) => (
              <div className="profile-row profile-temp source-record" key={s.id}>
                <div className="profile-name">
                  <DbIcon kind={s.kind} />
                  <strong>{s.name}</strong>
                  <small>
                    {engines[s.kind]} ·{' '}
                    {s.demo
                      ? s.syncOnly
                        ? '同步专用示例'
                        : '本地示例'
                      : s.kind === 'kafka'
                        ? 'SASL ' + (s.sasl ?? 'none')
                        : s.kind === 'elasticsearch'
                          ? s.database || '全部索引'
                          : s.kind === 'mongodb'
                            ? s.database || 'test'
                            : s.kind === 'rabbitmq'
                              ? 'vhost ' + (s.database || '/')
                              : s.kind === 'rocketmq'
                                ? s.database || '默认命名空间'
                                : s.database}{' '}
                    · {s.writable ? '可写' : '只读'}
                  </small>
                </div>
                <div className="grow" />
                {shortcuts(s)}
              </div>
            ))}
          </div>
        </section>
      )}
      {editing !== undefined && (
        <Connection
          profile={editing ?? undefined}
          close={() => edit(undefined)}
          saved={() => {
            edit(undefined)
            clear()
            refresh()
            toast('资产已保存')
          }}
        />
      )}
      {importing && (
        <ProfileImport
          close={() => upload(false)}
          done={(n) => {
            upload(false)
            clear()
            refresh()
            toast('已新增 ' + n + ' 条只读资产')
          }}
        />
      )}
      {batch === '确认' && (
        <Confirm
          title="批量检测"
          text={
            '使用已保存的配置检测当前筛选的 ' +
            visible.filter((p) => !p.busy).length +
            ' 条资产。未保存密码的资产将尝试空密码，不会注册连接。'
          }
          close={() => setBatch('')}
          proceed={checkAll}
        />
      )}
      {leaving && (
        <Confirm
          title="断开连接"
          text={'确认断开 ' + leaving.name + '？关联的定时同步将暂停，相关标签及未保存的编辑内容将被关闭。'}
          close={() => leave(undefined)}
          proceed={() => {
            remove(leaving)
            leave(undefined)
          }}
        />
      )}
      {deleting && (
        <Confirm
          title="删除资产"
          text={'确认删除 ' + deleting.name + ' 的配置和已存密码？数据库和历史记录不受影响。'}
          close={() => discard(undefined)}
          proceed={async () => {
            try {
              await api('profiles/' + deleting.id, undefined, undefined, 'DELETE')
              refresh()
              toast('资产已删除')
            } catch (e) {
              toast((e as Error).message)
            }
            discard(undefined)
          }}
        />
      )}
      {prompt && (
        <Modal title={prompt.op === 'connect' ? '连接资产' : '检测连接'} close={() => ask(undefined)}>
          <form
            onSubmit={(e) => {
              e.preventDefault()
              const pw = String(new FormData(e.currentTarget).get('password') || '')
              ask(undefined)
              void run(prompt, pw)
            }}
          >
            <div className="modal-body form-body">
              <label>
                {prompt.p.name} · 本次密码
                <input
                  name="password"
                  type="password"
                  autoFocus
                  autoComplete="new-password"
                  placeholder="无密码可留空"
                />
              </label>
              <p className="hint">本次输入仅用于此次连接，不会保存。</p>
            </div>
            <div className="modal-footer">
              <button type="button" className="outline" onClick={() => ask(undefined)}>
                取消
              </button>
              <button className="primary">确认</button>
            </div>
          </form>
        </Modal>
      )}
    </div>
  )
}
