import type { IncidentLink } from './AlertIncident'
import { Scope, ScopeFields, Trend, readScope } from './AlertScope'
import { useState } from 'react'
import { Kind, Source } from './model'
import { Modal } from './ui'
import { Picker } from './SyncForm'

export type Metric = { key: string; label: string; unit: string; op: string; threshold: number }
type Config = {
  scope?: Scope
  name: string
  metric: string
  op: string
  threshold: number
  forSeconds: number
  repeatMinutes: number
  severity: string
  notify: boolean
  recovery: boolean
  enabled: boolean
  source: string
}
type RecordBase = Pick<Config, 'name' | 'metric' | 'op' | 'threshold' | 'severity'> & {
  id: string
  kind: Kind
  sourceName: string
  scope?: Scope
  value?: number
  since?: string
}
export type Rule = RecordBase &
  Config & {
    trend?: Trend
    resumeProfile?: string
    last?: string
    fired?: string
    missing?: string
    mutedUntil?: string
  }
export type Incident = RecordBase & {
  ruleId: string
  at: string
  action: string
  delivery: string
  error?: string
  attempts?: number
  retryAt?: string
  batchSize?: number
  unknown?: boolean
}
export type Alerts = {
  incidents?: Record<string, IncidentLink>
  metrics: Record<Kind, Metric[]>
  rules: Rule[]
  events: Incident[]
  serverTime: string
  warning?: string
  queue?: { pending: number; retrying: number; inFlight: number; capacity: number; rejected: number }
  dingTalk: { configured: boolean; error?: string }
}

export function AlertForm({
  data,
  rule,
  sources,
  save,
  close,
}: {
  data: Alerts
  rule?: Rule
  sources: Source[]
  save: (config: Config) => Promise<void>
  close: () => void
}) {
  const [source, setSource] = useState(rule?.source ?? sources[0]?.id ?? '')
  const [key, setKey] = useState(rule?.metric ?? 'unavailable')
  const [notify, setNotify] = useState(rule?.notify ?? false)
  const [error, setError] = useState('')
  const [saving, setSaving] = useState(false)
  const src = sources.find((s) => s.id === source)
  const metrics = src ? data.metrics[src.kind] : []
  const metric = metrics.find((m) => m.key === key)
  const fixed = key === 'unavailable' || key === 'groupStalled'
  const original = rule?.metric === key && rule.source === source ? rule : undefined
  const bot = data.dingTalk.configured
  return (
    <Modal title={rule ? '编辑告警规则' : '新建告警规则'} wide close={() => !saving && close()}>
      <form
        onSubmit={async (e) => {
          e.preventDefault()
          if (!metric || saving) return
          const f = new FormData(e.currentTarget)
          setSaving(true)
          try {
            await save({
              name: String(f.get('name')).trim(),
              source,
              metric: key,
              scope: readScope(key, f),
              op: fixed ? metric.op : String(f.get('op')),
              threshold: fixed ? metric.threshold : Number(f.get('threshold')),
              forSeconds: Number(f.get('forSeconds')),
              repeatMinutes: Number(f.get('repeatMinutes')),
              severity: String(f.get('severity')),
              notify,
              recovery: notify && f.has('recovery'),
              enabled: f.has('enabled'),
            })
          } catch (err) {
            setError((err as Error).message)
            setSaving(false)
          }
        }}
      >
        <fieldset className="alert-form" disabled={saving}>
          <label className="sync-field">
            规则名称
            <input
              name="name"
              placeholder="例如 主库连接异常"
              required
              maxLength={60}
              defaultValue={rule?.name}
            />
          </label>
          <Picker
            title="监控连接"
            options={sources}
            value={source}
            change={(id) => {
              setSource(id)
              setKey('unavailable')
            }}
            disabled={false}
            placeholder="请选择监控连接"
          />
          <div className="alert-pair">
            <label className="sync-field">
              监控指标
              <select value={key} onChange={(e) => setKey(e.target.value)} disabled={!src}>
                {metrics.map((m) => (
                  <option key={m.key} value={m.key}>
                    {m.label}
                  </option>
                ))}
              </select>
            </label>
            <label className="sync-field">
              告警等级
              <select name="severity" defaultValue={rule?.severity ?? 'warning'}>
                <option value="warning">警告</option>
                <option value="critical">严重</option>
              </select>
            </label>
          </div>
          <ScopeFields key={source + key} metric={key} scope={original?.scope} />
          <div className="alert-pair" key={key}>
            <label className="sync-field">
              比较方式
              <select name="op" defaultValue={original?.op ?? metric?.op} disabled={fixed}>
                {['>=', '>', '<=', '<'].map((op) => (
                  <option key={op}>{op}</option>
                ))}
              </select>
            </label>
            <label className="sync-field">
              阈值{metric?.unit && '（' + metric.unit + '）'}
              <input
                name="threshold"
                type="number"
                min={0}
                max={metric?.unit === '%' ? 100 : 1e12}
                step="any"
                required
                disabled={fixed}
                defaultValue={original?.threshold ?? metric?.threshold}
              />
            </label>
          </div>
          <div className="alert-pair">
            <label className="sync-field">
              持续时间（秒）
              <input
                name="forSeconds"
                type="number"
                min={0}
                max={86400}
                required
                defaultValue={rule?.forSeconds ?? 30}
              />
            </label>
            <label className="sync-field">
              重复提醒间隔（分钟）
              <input
                name="repeatMinutes"
                type="number"
                min={0}
                max={1440}
                required
                defaultValue={rule?.repeatMinutes ?? 0}
              />
            </label>
          </div>
          <p>每 10 秒采样一次。持续时间填 0 表示首次命中就触发，间隔填 0 表示同一次异常只提醒一次。</p>
          <div className="alert-switches">
            <label>
              <input type="checkbox" name="enabled" defaultChecked={rule?.enabled ?? true} />
              启用规则
            </label>
            <label>
              <input
                type="checkbox"
                disabled={!bot && !notify}
                checked={notify}
                onChange={(e) => setNotify(e.target.checked)}
              />
              钉钉推送
            </label>
            <label>
              <input
                type="checkbox"
                name="recovery"
                defaultChecked={rule?.notify ? rule.recovery : true}
                disabled={!notify}
              />
              恢复通知
            </label>
          </div>
          {!bot && <p>{data.dingTalk.error || '未配置钉钉机器人，事件仅保存在本机。'}</p>}
          {bot && notify && (
            <p>
              同一连接同轮采样的同类通知每批最多合并 10 条，本机限流时等待可用额度。遇到临时拒绝最多尝试 3
              次，超过 5 分钟或回执不明时停止补发。
              {data.queue && `队列最多容纳 ${data.queue.capacity} 条通知，满时新通知记为发送失败。`}
            </p>
          )}
          {rule?.enabled && <p>保存后重新计时，正在告警的事件会标记为结束。</p>}
          {error && <p role="alert">{error}</p>}
        </fieldset>
        <div className="modal-footer">
          <button type="button" className="outline" disabled={saving} onClick={close}>
            取消
          </button>
          <button className="primary" disabled={saving || !metric}>
            保存规则
          </button>
        </div>
      </form>
    </Modal>
  )
}
