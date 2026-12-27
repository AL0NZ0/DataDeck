import { useState, useRef, type FormEvent } from 'react'
import { api, type Result, type Source } from './model'
import { Modal } from './ui'

export type TopicDraft = { name: string; partitions: number }
type Props = { src: Source; topic: TopicDraft; close: () => void; done: (message: string) => void }
export function KafkaTopic({ src, topic, close, done }: Props) {
  const create = !topic.name
  const [op, choose] = useState(create ? 'create' : 'partitions')
  const [ticket, setTicket] = useState<{
    token: string
    text: string
    target: NonNullable<Result['kafkaTopic']>
  }>()
  const [error, fail] = useState('')
  const [uncertain, stop] = useState(false)
  const [busy, block] = useState(false)
  const inFlight = useRef(false)
  const [confirm, check] = useState('')
  function command(f: FormData) {
    const name = topic.name || String(f.get('name')).trim()
    if (!/^[A-Za-z0-9._-]{1,249}$/.test(name) || name.startsWith('__') || name === '.' || name === '..')
      throw new Error('请填写有效的非内部 Topic 名称')
    if (create)
      return (
        'CREATE TOPIC ' +
        name +
        ' PARTITIONS ' +
        Number(f.get('partitions')) +
        ' REPLICATION ' +
        Number(f.get('replication'))
      )
    if (op === 'delete') return 'DELETE TOPIC ' + name
    if (op === 'config')
      return 'ALTER TOPIC ' + name + ' CONFIG ' + f.get('key') + '=' + Number(f.get('value'))
    const n = Number(f.get('partitions'))
    if (n <= topic.partitions) throw new Error('新的分区总数必须大于当前值')
    return 'ALTER TOPIC ' + name + ' PARTITIONS ' + n
  }
  async function submit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault()
    if (
      inFlight.current ||
      uncertain ||
      !src.writable ||
      src.environment === 'prod' ||
      (ticket && confirm !== src.name)
    )
      return
    inFlight.current = true
    block(true)
    fail('')
    try {
      const text = ticket?.text ?? command(new FormData(e.currentTarget))
      const res = await api<Result>('query', {
        source: src.id,
        text,
        limit: 10,
        timeout: 20,
        token: ticket?.token,
        confirm: ticket ? confirm : undefined,
      })
      if (!ticket) {
        if (!res.token) throw new Error('未取得写入确认凭据，请检查连接状态')
        const target = res.kafkaTopic
        if (!target || (!create && (!target.id || target.partitions !== topic.partitions))) {
          throw new Error('主题信息不完整或分区已变化，请关闭对话框并刷新 Topic 列表')
        }
        setTicket({ token: res.token, text, target })
        return
      }
      if (res.token || !res.rows?.length) throw new Error('没有收到写入回读结果')
      done(String(res.rows[0][0]))
    } catch (err) {
      fail((err as Error).message)
      if (ticket) stop(true)
    } finally {
      inFlight.current = false
      block(false)
    }
  }
  return (
    <Modal title={create ? '新建 Topic' : '管理 Topic'} close={() => !busy && close()}>
      <form onSubmit={submit} autoComplete="off">
        <fieldset disabled={busy || uncertain} className="alert-form">
          <strong>
            {src.name}
            {topic.name ? ' · ' + topic.name : ''}
          </strong>
          {ticket ? (
            <>
              <p>核对命令和连接。确认凭据 60 秒内有效，只能使用一次。</p>
              {ticket.target.id ? (
                <p>
                  Topic ID <code>{ticket.target.id}</code> · {ticket.target.partitions} 个分区
                  <br />
                  确认时会重新核对主题、分区副本和要修改的配置。发生变化将停止执行。
                </p>
              ) : (
                <p>预览时确认同名主题不存在，提交前将再次检查。</p>
              )}
              <pre className="topic-preview">{ticket.text}</pre>
              <label className="sync-field">
                输入完整连接名确认
                <input value={confirm} required onChange={(e) => check(e.target.value)} />
              </label>
            </>
          ) : (
            <>
              {create ? (
                <label className="sync-field">
                  Topic 名称
                  <input name="name" maxLength={249} required pattern="[A-Za-z0-9._\-]+" />
                </label>
              ) : (
                <label className="sync-field">
                  管理操作
                  <select value={op} onChange={(e) => choose(e.target.value)}>
                    <option value="partitions">增加分区</option>
                    <option value="config">调整配置</option>
                    <option value="delete">删除 Topic</option>
                  </select>
                </label>
              )}
              {(create || op === 'partitions') && (
                <label className="sync-field">
                  分区总数
                  <input
                    type="number"
                    name="partitions"
                    required
                    min={topic.partitions + 1}
                    max={100000}
                    defaultValue={topic.partitions + 1}
                  />
                </label>
              )}
              {create && (
                <label className="sync-field">
                  副本数
                  <input type="number" name="replication" required min={1} max={32767} defaultValue={1} />
                </label>
              )}
              {op === 'config' && (
                <>
                  <label className="sync-field">
                    配置项
                    <select name="key">
                      <option>retention.ms</option>
                      <option>retention.bytes</option>
                      <option>min.insync.replicas</option>
                    </select>
                  </label>
                  <label className="sync-field">
                    配置值
                    <input name="value" type="number" min={1} max={Number.MAX_SAFE_INTEGER} required />
                  </label>
                </>
              )}
            </>
          )}
          {op === 'partitions' && <p>当前 {topic.partitions} 个分区。扩分区后无法缩回，按键路由可能改变。</p>}
          {op === 'config' && <p>缩短保留期限或减少容量可能清理旧数据，修改最小同步副本数可能影响写入。</p>}
          {op === 'delete' && <p className="query-error">删除会移除 Topic 和其中的消息，操作不可回滚。</p>}
          {error && (
            <p role="alert">
              {error}
              {uncertain && '。请先回读实际状态，避免重复提交。'}
            </p>
          )}
        </fieldset>
        <div className="modal-footer">
          <button className="outline" disabled={busy} type="button" onClick={close}>
            {uncertain ? '关闭' : '取消'}
          </button>
          {!uncertain && (
            <button className="primary" disabled={busy || (!!ticket && confirm !== src.name)}>
              {busy ? '处理中…' : ticket ? '确认执行' : '预览命令'}
            </button>
          )}
        </div>
      </form>
    </Modal>
  )
}
