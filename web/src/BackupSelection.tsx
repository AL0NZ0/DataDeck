import { useState } from 'react'
import { Table2 } from 'lucide-react'
import { Selection, key, label } from './sync'
import { SearchBox } from './ui'

export function BackupSelection({
  tables,
  value,
  change,
  disabled,
}: {
  tables: Selection[]
  value: Selection[]
  change: (next: Selection[]) => void
  disabled: boolean
}) {
  const [filter, setFilter] = useState('')
  const selected = new Set(value.map(key))
  const visible = tables.filter((t) => label(t).toLowerCase().includes(filter.trim().toLowerCase()))
  const all = visible.length > 0 && visible.every((t) => selected.has(key(t)))
  function toggle(items: Selection[], checked: boolean) {
    if (checked) {
      change([
        ...value,
        ...items.filter((t) => !selected.has(key(t))).map(({ name, namespace }) => ({ name, namespace })),
      ])
    } else {
      const remove = new Set(items.map(key))
      change(value.filter((t) => !remove.has(key(t))))
    }
  }
  return (
    <div className="backup-select">
      <div className="backup-select-head">
        <label>
          <input
            aria-label="全选筛选结果"
            type="checkbox"
            checked={all}
            disabled={disabled || !visible.length}
            onChange={(e) => toggle(visible, e.target.checked)}
          />
          全选{filter && '筛选结果'}
        </label>
        <span>
          已选 {value.length} / {tables.length} 张
        </span>
        <div className="grow" />
        <SearchBox value={filter} change={setFilter} label="搜索表名" />
      </div>
      <div className="backup-select-grid">
        {visible.map((t) => (
          <label key={key(t)} title={label(t)}>
            <input
              type="checkbox"
              aria-label={'选择 ' + label(t)}
              disabled={disabled}
              checked={selected.has(key(t))}
              onChange={(e) => toggle([t], e.target.checked)}
            />
            <Table2 size={15} />
            <span className="ellipsis">{label(t)}</span>
          </label>
        ))}
        {!visible.length && <div className="nothing">{filter ? '没有匹配的表' : '没有可选的表'}</div>}
      </div>
    </div>
  )
}
