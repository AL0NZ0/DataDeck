import { useEffect, useState } from 'react'
import { FileCode2, LoaderCircle, RotateCcw, ShieldCheck, Table2 } from 'lucide-react'
import { api, Source } from './model'
import { key, label, Selection, formatTime } from './sync'
import { Modal } from './ui'
import { Picker } from './SyncForm'
import type { Backup } from './BackupPage'
import { BackupSelection } from './BackupSelection'

interface Preview {
  token: string
  expires: string
  tables: (Selection & { rows: number; existing: boolean; targetRows: number; statements: string[] })[]
  warnings: string[]
}

export function BackupRestore({
  backup,
  sources,
  busy,
  close,
  done,
}: {
  backup: Backup
  sources: Source[]
  busy: boolean
  close: () => void
  done: (target: string) => void
}) {
  const targets = sources.filter(
    (s) =>
      s.kind !== 'kafka' &&
      s.kind !== 'doris' &&
      s.kind !== 'elasticsearch' &&
      s.kind !== 'mongodb' &&
      s.kind !== 'rabbitmq' &&
      s.kind !== 'rocketmq' &&
      s.kind === backup.kind &&
      (backup.demo ? s.syncOnly : !s.demo && s.writable),
  )
  const [id, setId] = useState(backup.demo ? targets[0]?.id || '' : '')
  const target = targets.find((s) => s.id === id)
  const [selected, setSelected] = useState<Selection[]>([])
  const [partial, setPartial] = useState(false)
  const [confirm, setConfirm] = useState('')
  const [plan, setPlan] = useState<Preview>()
  const [expired, setExpired] = useState(false)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  useEffect(() => {
    if (!plan) return
    const timer = window.setTimeout(
      () => setExpired(true),
      Math.max(0, Date.parse(plan.expires) - Date.now()),
    )
    return () => window.clearTimeout(timer)
  }, [plan])
  function reset() {
    setPlan(undefined)
    setExpired(false)
    setConfirm('')
    setError('')
  }
  async function preview() {
    if (!target || loading || (partial && selected.length === 0)) return
    setLoading(true)
    setError('')
    try {
      setPlan(
        await api<Preview>('backups/' + backup.id + '/preview', {
          target: id,
          tables: partial ? selected : [],
        }),
      )
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setLoading(false)
    }
  }
  const allowed =
    !!target &&
    !!plan &&
    !!plan.tables.length &&
    !expired &&
    !loading &&
    !error &&
    !busy &&
    confirm === target.name
  async function restore() {
    if (!allowed) return
    setLoading(true)
    try {
      await api('backups/restore', { token: plan.token, confirm })
      done(id)
    } catch (e) {
      setError((e as Error).message + '。请核对目标状态，重新预览后再操作。')
      setLoading(false)
    }
  }
  const existing = plan?.tables.filter((t) => t.existing) || []
  return (
    <Modal
      title={plan ? '确认恢复范围' : '恢复备份'}
      close={() => {
        if (!loading) close()
      }}
      wide
    >
      <div className="modal-body backup-restore">
        <div className="backup-origin">
          <strong>备份来源</strong>
          <span>{backup.sourceName}</span>
          <span>{formatTime(backup.created)}</span>
          <span>
            {backup.tables.length} 张表 · {backup.rows.toLocaleString()} 行
          </span>
        </div>
        <Picker
          title="目标库"
          value={id}
          options={targets}
          change={(v) => {
            setId(v)
            reset()
          }}
          disabled={loading || !!plan}
        />
        {!plan && (
          <>
            <div className="hint">
              {backup.kind === 'kafka'
                ? 'Kafka 连接不支持备份与恢复。'
                : backup.kind === 'doris'
                  ? 'SelectDB / Doris 连接不支持备份与恢复。'
                  : backup.kind === 'elasticsearch'
                    ? 'Elasticsearch 连接不支持备份与恢复。'
                    : backup.kind === 'mongodb' || backup.kind === 'rabbitmq' || backup.kind === 'rocketmq'
                      ? 'MongoDB / RabbitMQ / RocketMQ 仅支持只读查询与命令控制台，暂不支持备份与恢复。'
                      : backup.demo
                        ? '示例备份仅可恢复到 sync_demo。'
                        : targets.length
                          ? '仅限同引擎可写连接。请确认目标库有足够空间，恢复期间暂停相关写入。'
                          : '请先新建同引擎的可写连接。'}
            </div>
            <div className="sync-field">
              恢复范围
              <div className="sync-switch">
                <button
                  type="button"
                  disabled={loading}
                  aria-pressed={!partial}
                  onClick={() => setPartial(false)}
                >
                  全部表
                </button>
                <button
                  type="button"
                  disabled={loading}
                  aria-pressed={partial}
                  onClick={() => setPartial(true)}
                >
                  指定恢复表
                </button>
              </div>
            </div>
            {partial && (
              <BackupSelection
                tables={backup.tables}
                value={selected}
                change={setSelected}
                disabled={loading}
              />
            )}
            <div className="backup-protect-copy">
              <ShieldCheck size={16} />
              已有表在覆盖前自动创建本地保护备份。预览不会修改目标库。
            </div>
          </>
        )}
        {plan && target && (
          <>
            <div className="backup-impact">
              <span>
                目标库 <strong>{target.database}</strong>
              </span>
              <span>新建 {plan.tables.length - existing.length} 张</span>
              <span>覆盖 {existing.length} 张</span>
              <span>写入 {plan.tables.reduce((n, t) => n + t.rows, 0).toLocaleString()} 行</span>
            </div>
            <div className="backup-impact-list">
              {plan.tables.map((t) => (
                <details key={key(t)}>
                  <summary>
                    <Table2 size={15} />
                    <span className="ellipsis" title={label(t)}>
                      {label(t)}
                    </span>
                    <span className={'status ' + (t.existing ? 'orange' : 'blue')}>
                      {t.existing ? '覆盖' : '新建'}
                    </span>
                    <span>
                      {t.existing ? t.targetRows.toLocaleString() + ' → ' : ''}
                      {t.rows.toLocaleString()} 行
                    </span>
                    <FileCode2 aria-label="查看 SQL" size={15} />
                  </summary>
                  <pre>{t.statements.join(';\n\n')}</pre>
                </details>
              ))}
            </div>
            <div className="hint">展开表名可查看建表语句及参数化写入示意。</div>
            <div className="warning">
              {!!existing.length && <div>仅存在于目标表的记录也会被删除。</div>}
              {plan.warnings?.map((w, i) => (
                <div key={i}>{w}</div>
              ))}
              {!backup.demo && <div>请核对目标、审批和回滚方案，确认其他写入已暂停。</div>}
              {!existing.length && backup.demo && <div>确认后将在目标库创建新表并导入数据。</div>}
            </div>
            {!error && !expired && (
              <label className="sync-field">
                请在 5 分钟内输入目标连接名 {target.name} 确认
                <input
                  aria-label="确认恢复目标"
                  value={confirm}
                  autoComplete="off"
                  placeholder="输入目标连接名"
                  disabled={loading}
                  onChange={(e) => setConfirm(e.target.value)}
                />
              </label>
            )}
          </>
        )}
        {(error || expired || busy) && (
          <div className="query-error" role="alert">
            {error || (expired ? '预览已过期，请返回重新预览。' : '另一个任务正在运行，请稍后操作。')}
          </div>
        )}
      </div>
      <div className="modal-footer">
        <button type="button" className="outline" onClick={plan ? reset : close} disabled={loading}>
          {plan ? '返回配置' : '取消'}
        </button>
        {plan ? (
          <button className="primary danger-bg" onClick={restore} disabled={!allowed}>
            {loading ? <LoaderCircle size={15} className="spin" /> : <RotateCcw size={15} />}确认恢复
          </button>
        ) : (
          <button
            className="primary"
            onClick={preview}
            disabled={!target || loading || busy || (partial && !selected.length)}
          >
            {loading ? <LoaderCircle size={15} className="spin" /> : <FileCode2 size={15} />}预览恢复
          </button>
        )}
      </div>
    </Modal>
  )
}
