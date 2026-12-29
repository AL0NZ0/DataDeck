import { DeliveryHealth } from './DeliveryHealth'
import { AlertIncident, IncidentButton } from './AlertIncident'
import { scopeLabel, ScopeTrend } from './AlertScope'
import { useCallback, useEffect, useRef, useState } from 'react'
import {
  Bell,
  BellOff,
  ChevronDown,
  CircleAlert,
  Clock3,
  History,
  ListFilter,
  Pause,
  Play,
  Plus,
  RadioTower,
  RefreshCw,
  Trash2,
} from 'lucide-react'
import { api, engines, Source } from './model'
import { formatTime } from './sync'
import { number } from './live'
import { AlertForm, Alerts, Incident, Rule } from './AlertForm'
import { Modal, SearchBox } from './ui'
import './alerts.css'

const actionLabel: Record<string, string> = {
  firing: '触发',
  recovered: '已恢复',
  ended: '已结束',
  reminder: '持续提醒',
}
const receipts: Record<string, string> = {
  sent: '钉钉已发送',
  pending: '等待发送',
  failed: '发送失败',
  local: '仅记录',
  muted: '已静默',
  suppressed: '已抑制',
  interrupted: '投递中断',
}
const muted = (r: Rule, now: number) => !!r.mutedUntil && Date.parse(r.mutedUntil) > now
function state(r: Rule) {
  if (!r.enabled) return r.source ? '已暂停' : '待重连'
  if (r.fired) return '告警中'
  if (r.missing) return '缺少数据'
  if (r.since) return '待触发'
  return r.last ? '正常' : '待采样'
}
function condition(data: Alerts, r: Rule | Incident) {
  const metric = data.metrics[r.kind]?.find((m) => m.key === r.metric)
  return {
    test: metric?.label + ' ' + r.op + ' ' + r.threshold + (metric?.unit ?? ''),
    reading: r.value == null ? '—' : number(r.value) + (metric?.unit ?? ''),
  }
}

export function AlertsPage({
  initialSource,
  initialRule,
  sources,
  monitor,
  connect,
}: {
  initialSource?: string
  initialRule?: string
  sources: Source[]
  monitor: (id: string) => void
  connect: () => void
}) {
  const [data, set] = useState<Alerts>()
  const [error, setError] = useState('')
  const [failure, setFailure] = useState('')
  const [editing, edit] = useState<Rule | null | undefined>(initialSource ? null : undefined)
  const [deleting, remove] = useState<Rule>()
  const [events, history] = useState(false)
  const [filter, choose] = useState('全部规则')
  const [query, search] = useState(initialRule ?? '')
  const [incident, handle] = useState<{ id: string; name: string; since: string }>()
  const handling = (item: Rule | Incident) => {
    const link = data?.incidents?.[item.id]
    return link && item.since ? (
      <IncidentButton link={link} open={() => handle({ id: link.id, name: item.name, since: item.since! })} />
    ) : null
  }
  const [busy, block] = useState(false)
  const request = useRef<AbortController>()
  const refresh = useCallback(async () => {
    request.current?.abort()
    const ctrl = (request.current = new AbortController())
    try {
      const fresh = await api<Alerts>('alerts', undefined, ctrl.signal)
      if (!ctrl.signal.aborted) {
        set(fresh)
        setError('')
      }
    } catch (err) {
      if (!ctrl.signal.aborted) setError((err as Error).message)
    }
  }, [])
  useEffect(() => {
    refresh()
    const timer = setInterval(refresh, 4000)
    return () => {
      clearInterval(timer)
      request.current?.abort()
    }
  }, [refresh])
  async function change(r: Rule, action: string, minutes?: number) {
    block(true)
    setFailure('')
    try {
      const path = 'alerts/' + r.id
      if (action === 'delete') await api(path, undefined, undefined, 'DELETE')
      else await api(path + '/' + action, { minutes })
      await refresh()
    } catch (err) {
      setFailure((err as Error).message)
    } finally {
      block(false)
      remove(undefined)
    }
  }
  const now = Date.parse(data?.serverTime ?? '')
  const rules = data?.rules ?? []
  const counts = [
    { label: '全部规则', icon: ListFilter, match: () => true },
    { label: '告警中', icon: CircleAlert, match: (r: Rule) => !!r.fired },
    { label: '待触发', icon: Clock3, match: (r: Rule) => state(r) === '待触发' },
    { label: '已静默', icon: BellOff, match: (r: Rule) => muted(r, now) },
    { label: '缺少数据', icon: RadioTower, match: (r: Rule) => !!r.missing },
  ]
  const matches = (r: Rule | Incident) =>
    [r.name, r.sourceName, scopeLabel(r.scope), 'ruleId' in r ? r.ruleId : r.id].some((v) =>
      v.toLowerCase().includes(query.trim().toLowerCase()),
    )
  const visible = rules
    .filter(counts.find((c) => c.label === filter)!.match)
    .filter(matches)
    .sort((a, b) => Number(!!b.fired) - Number(!!a.fired))
  const logs = data?.events.filter(matches) ?? []
  return (
    <main className="page sync-page alerts-page">
      <div className="page-inner">
        <div className="page-title">
          <div>
            <h1>告警中心</h1>
            <p>后台每 10 秒采样，关闭页面后继续监控。资产可设置重连后恢复已启用的告警。</p>
          </div>
          <div className="alert-actions">
            <button className="outline" onClick={connect}>
              <Plus size={15} />
              连接
            </button>
            <button className="primary" disabled={!data} onClick={() => edit(null)}>
              <Plus size={16} />
              新建规则
            </button>
          </div>
        </div>
        {[error, failure, data?.warning, data?.dingTalk.error].map(
          (msg, i) =>
            msg && (
              <p key={i} className="alert-error" role="alert">
                {msg}
              </p>
            ),
        )}
        {data && (
          <>
            {data.queue && data.queue.rejected > 0 && (
              <p className="alert-error" role="alert">
                本次启动以来，已有 {data.queue.rejected} 条钉钉通知因队列已满未能发送。
              </p>
            )}
            <div className="alert-counts">
              {counts.map(({ label, icon: Icon, match }) => (
                <button
                  key={label}
                  className="sync-card"
                  aria-pressed={!events && label === filter}
                  onClick={() => {
                    history(false)
                    choose(label)
                  }}
                >
                  <Icon size={17} />
                  {label}
                  <strong>{rules.filter(match).length}</strong>
                </button>
              ))}
            </div>
            <div className="alert-bar">
              <div className="alert-actions">
                <button
                  aria-pressed={!events}
                  onClick={() => {
                    history(false)
                    choose('全部规则')
                  }}
                >
                  <Bell size={16} />
                  告警规则
                </button>
                <button aria-pressed={events} onClick={() => history(true)}>
                  <History size={16} />
                  事件记录
                </button>
              </div>
              <span className="grow" />
              <span className="alert-channel">
                {data.dingTalk.configured ? '钉钉已配置' : '钉钉未配置'} ·{' '}
                {rules.filter((r) => r.enabled).length} 条已启用
              </span>
              <SearchBox label="规则、连接、对象或 ID" value={query} change={search} />
              <button className="icon" title="刷新告警" onClick={refresh}>
                <RefreshCw size={16} />
              </button>
            </div>
            {data.queue &&
              (data.dingTalk.configured ||
                data.queue.pending > 0 ||
                data.queue.sent + data.queue.failed + data.queue.unknown > 0) && (
                <DeliveryHealth queue={data.queue} />
              )}
            {data.queue && data.queue.pending > 0 && (
              <p className="alert-line" role="status">
                钉钉通知队列 {data.queue.pending}/{data.queue.capacity} 条，正在发送 {data.queue.inFlight}{' '}
                条，等待重试 {data.queue.retrying} 条
              </p>
            )}
            {!events &&
              visible.map((r) => {
                const { test, reading } = condition(data, r)
                const quiet = muted(r, now)
                return (
                  <article className="sync-card alert-rule" key={r.id}>
                    <div className="alert-line">
                      <span
                        className={
                          'alert-pill ' +
                          (r.fired ? 'hot' : r.missing || r.since ? 'warm' : r.last ? 'ok' : '')
                        }
                      >
                        {state(r)}
                      </span>
                      <h2>{r.name}</h2>
                      <span className={r.severity === 'critical' ? 'high' : ''}>
                        {r.severity === 'critical' ? '严重' : '警告'}
                      </span>
                      <span className="grow" />
                      {quiet && (
                        <span className="quiet">
                          <BellOff size={14} /> 静默至 {formatTime(r.mutedUntil!)}
                        </span>
                      )}
                      <small>
                        {r.notify ? (r.recovery ? '钉钉 · 含恢复通知' : '钉钉推送') : '仅本地记录'}
                      </small>
                    </div>
                    <div className="alert-grid">
                      <div>
                        监控连接
                        <strong>
                          {r.sourceName} · {engines[r.kind]}
                        </strong>
                      </div>
                      <div>
                        触发条件
                        <strong>
                          {test} · {r.forSeconds ? '持续 ' + r.forSeconds + ' 秒' : '立即'}
                        </strong>
                      </div>
                      <div>
                        当前值<strong>{reading}</strong>
                      </div>
                      <div>
                        重复提醒
                        <strong>{r.repeatMinutes ? '每 ' + r.repeatMinutes + ' 分钟' : '仅首次'}</strong>
                      </div>
                    </div>
                    {r.scope && (
                      <div className="alert-scope">
                        <span>{scopeLabel(r.scope)}</span>
                        {r.trend && (
                          <ScopeTrend
                            points={r.trend}
                            threshold={r.threshold}
                            unit={data.metrics[r.kind]?.find((m) => m.key === r.metric)?.unit ?? ''}
                          />
                        )}
                      </div>
                    )}
                    {r.missing && (
                      <p className="alert-error">
                        {r.missing}
                        {r.fired && '，保留原告警'}
                      </p>
                    )}
                    <div className="alert-line alert-bottom">
                      <small>
                        <span>规则 ID {r.id}</span>
                        {r.last && <span>采样 {formatTime(r.last).slice(11)}</span>}
                        {r.since && <span>异常始于 {formatTime(r.since)}</span>}
                      </small>
                      <div className="alert-actions">
                        {handling(r)}
                        {r.source && <button onClick={() => monitor(r.source)}>实时监控</button>}
                        {quiet ? (
                          <button disabled={busy} onClick={() => change(r, 'unmute')}>
                            取消静默
                          </button>
                        ) : (
                          <label className="alert-mute">
                            静默
                            <ChevronDown size={13} />
                            <select
                              aria-label="静默时长"
                              value=""
                              disabled={busy}
                              onChange={(e) => change(r, 'mute', Number(e.target.value))}
                            >
                              <option value="" disabled>
                                选择时长
                              </option>
                              {[15, 60, 240, 1440].map((m) => (
                                <option key={m} value={m}>
                                  {m < 60 ? m + ' 分钟' : m / 60 + ' 小时'}
                                </option>
                              ))}
                            </select>
                          </label>
                        )}
                        {r.resumeProfile && !r.enabled && (
                          <button disabled={busy} onClick={() => change(r, 'pause')}>
                            取消恢复
                          </button>
                        )}
                        <button
                          disabled={busy || !r.source}
                          onClick={() => change(r, r.enabled ? 'pause' : 'enable')}
                        >
                          {r.enabled ? <Pause size={13} /> : <Play size={13} />}
                          {r.enabled ? '暂停' : '启用'}
                        </button>
                        <button disabled={busy} onClick={() => edit(r)}>
                          编辑
                        </button>
                        <button className="icon" title="删除规则" disabled={busy} onClick={() => remove(r)}>
                          <Trash2 size={15} />
                        </button>
                      </div>
                    </div>
                  </article>
                )
              })}
            {events &&
              logs.map((e) => {
                const { test, reading } = condition(data, e)
                return (
                  <article key={e.id} className="sync-card alert-rule">
                    <div className="alert-line">
                      <span
                        className={
                          'alert-pill ' +
                          (e.action === 'recovered' ? 'ok' : e.action === 'ended' ? '' : 'hot')
                        }
                      >
                        {actionLabel[e.action]}
                      </span>
                      <h2>{e.name}</h2>
                      <span>
                        {e.sourceName} · {e.severity === 'critical' ? '严重' : '警告'}
                      </span>
                      <span className="grow" />
                      <span className={e.delivery === 'failed' ? 'high' : ''}>
                        {e.unknown ? '投递结果未知' : e.retryAt ? '等待补发' : receipts[e.delivery]}
                      </span>
                      <time>{formatTime(e.at)}</time>
                    </div>
                    <div className="alert-line alert-event">
                      <span>
                        {e.scope && scopeLabel(e.scope) + ' · '}
                        {test} · 实测 {reading}
                      </span>
                      <span>异常始于 {formatTime(e.since!)}</span>
                      {!!e.attempts && <span>已尝试 {e.attempts} 次</span>}
                      {e.batchSize && e.batchSize > 1 && <span>上次合并 {e.batchSize} 条</span>}
                      {e.retryAt && <span>下次尝试 {formatTime(e.retryAt)}</span>}
                      <small>规则 ID {e.ruleId}</small>
                      {handling(e)}
                    </div>
                    {e.error && <p className={e.retryAt ? 'alert-line' : 'alert-error'}>{e.error}</p>}
                  </article>
                )
              })}
            {!(events ? logs : visible).length && (
              <div className="alert-empty sync-card">
                <Bell size={29} />
                <h2>
                  {query || (!events && filter !== '全部规则')
                    ? '没有匹配的记录'
                    : events
                      ? '暂无事件'
                      : '还没有告警规则'}
                </h2>
                <p>
                  {events
                    ? '保留最近 300 条触发、提醒、恢复和结束记录。'
                    : '建议先监控连接探测失败，持续 30 秒后触发。'}
                </p>
                {!events && !rules.length && (
                  <button className="outline" onClick={() => edit(null)}>
                    创建第一条规则
                  </button>
                )}
              </div>
            )}
            {incident && <AlertIncident {...incident} close={() => handle(undefined)} refresh={refresh} />}
            {editing !== undefined && (
              <AlertForm
                data={data}
                rule={editing ?? undefined}
                sources={
                  initialSource
                    ? [...sources].sort(
                        (a, b) => Number(b.id === initialSource) - Number(a.id === initialSource),
                      )
                    : sources
                }
                close={() => edit(undefined)}
                save={async (config) => {
                  await api(
                    editing ? 'alerts/' + editing.id : 'alerts',
                    config,
                    undefined,
                    editing ? 'PUT' : 'POST',
                  )
                  edit(undefined)
                  choose('全部规则')
                  search('')
                  history(false)
                  setFailure('')
                  await refresh()
                }}
              />
            )}
            {deleting && (
              <Modal title="删除告警规则" close={() => remove(undefined)}>
                <div className="modal-body">删除「{deleting.name}」并停止监控？已生成的事件记录将保留。</div>
                <div className="modal-footer">
                  <button className="outline" onClick={() => remove(undefined)}>
                    取消
                  </button>
                  <button
                    className="primary danger-bg"
                    disabled={busy}
                    onClick={() => change(deleting, 'delete')}
                  >
                    确认删除
                  </button>
                </div>
              </Modal>
            )}
          </>
        )}
      </div>
    </main>
  )
}
