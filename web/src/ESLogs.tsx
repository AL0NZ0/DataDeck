import { useEffect, useRef, useState, type FormEvent } from 'react'
import { Search } from 'lucide-react'
import { api, duration, type Result, type Source } from './model'
import { EngineTable } from './EngineTable'

type Props = { src: Source; index: string }

function localTime(at: number) {
  const date = new Date(at)
  return new Date(at - date.getTimezoneOffset() * 60000).toISOString().slice(0, 19)
}

function windowFor(minutes: number) {
  const end = Date.now()
  return { start: localTime(end - minutes * 60000), end: localTime(end) }
}

export function ESLogs({ src, index }: Props) {
  return <LogSearch key={JSON.stringify([src.id, index])} src={src} index={index} />
}

function LogSearch({ src, index }: Props) {
  const [fields, change] = useState(() => ({
    ...windowFor(15),
    timeField: '@timestamp',
    field: 'message',
    keyword: '',
  }))
  const [result, show] = useState<Result>()
  const [error, fail] = useState('')
  const [busy, setBusy] = useState(false)
  const request = useRef<AbortController>()
  useEffect(() => () => request.current?.abort(), [])

  function update(patch: Partial<typeof fields>) {
    request.current?.abort()
    setBusy(false)
    fail('')
    show(undefined)
    change((previous) => ({ ...previous, ...patch }))
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const start = new Date(fields.start),
      end = new Date(fields.end)
    const span = end.getTime() - start.getTime()
    show(undefined)
    fail('')
    if (!Number.isFinite(span) || span <= 0 || span > 86400000) {
      fail('结束时间须晚于开始时间，查询范围最长 24 小时。')
      return
    }
    request.current?.abort()
    const ctrl = new AbortController()
    request.current = ctrl
    setBusy(true)
    try {
      const data = await api<Result>(
        'sources/' + encodeURIComponent(src.id) + '/es-logs',
        {
          index,
          start: start.toISOString(),
          end: end.toISOString(),
          timeField: fields.timeField.trim(),
          field: fields.field.trim(),
          keyword: fields.keyword.trim(),
        },
        ctrl.signal,
      )
      if (!ctrl.signal.aborted) show(data)
    } catch (err) {
      if (!ctrl.signal.aborted) fail((err as Error).message)
    } finally {
      if (!ctrl.signal.aborted) setBusy(false)
    }
  }

  return (
    <>
      <form onSubmit={submit} autoComplete="off" aria-label="日志查询">
        <div className="engine-toolbar">
          <div className="engine-actions">
            {(
              [
                [15, '最近 15 分钟'],
                [60, '最近 1 小时'],
                [360, '最近 6 小时'],
                [1440, '最近 24 小时'],
              ] as const
            ).map(([minutes, label]) => (
              <button
                key={minutes}
                type="button"
                className="outline"
                onClick={() => update(windowFor(minutes))}
              >
                {label}
              </button>
            ))}
          </div>
          <span>浏览器本地时间，包含起点，不含终点</span>
        </div>
        <div
          style={{
            display: 'grid',
            gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 216px), 1fr))',
            gap: 12,
            alignItems: 'end',
          }}
        >
          <label className="sync-field">
            开始时间
            <input
              type="datetime-local"
              step={1}
              required
              value={fields.start}
              onChange={(e) => update({ start: e.target.value })}
            />
          </label>
          <label className="sync-field">
            结束时间
            <input
              type="datetime-local"
              step={1}
              required
              value={fields.end}
              onChange={(e) => update({ end: e.target.value })}
            />
          </label>
          <label className="sync-field">
            时间字段
            <input
              required
              maxLength={255}
              spellCheck={false}
              value={fields.timeField}
              onChange={(e) => update({ timeField: e.target.value })}
            />
          </label>
          <label className="sync-field">
            匹配字段
            <input
              required
              maxLength={255}
              spellCheck={false}
              value={fields.field}
              onChange={(e) => update({ field: e.target.value })}
            />
          </label>
          <label className="sync-field">
            关键词
            <input
              type="search"
              maxLength={256}
              value={fields.keyword}
              placeholder="留空只按时间筛选"
              onChange={(e) => update({ keyword: e.target.value })}
            />
          </label>
          <div className="engine-actions">
            <button className="primary" type="submit" disabled={busy}>
              <Search size={15} />
              {busy ? '查询中…' : '查询日志'}
            </button>
            {busy && (
              <button type="button" className="outline" onClick={() => update({})}>
                取消
              </button>
            )}
          </div>
        </div>
        <p className="engine-hint">
          只查询当前索引，按匹配字段的分词规则搜索短语。最多显示最新 100 条，单个字段超过 4096 个字符时截断。
        </p>
      </form>
      {error && (
        <p role="alert" className="query-error">
          {error}
        </p>
      )}
      {result && (
        <>
          <p role="status" className="engine-hint">
            查询耗时 {duration(result.elapsed)}
          </p>
          <EngineTable data={result} />
        </>
      )}
    </>
  )
}
