import { useEffect, useRef, useState, ReactNode } from 'react'
import { Database, Layers, Search, X } from 'lucide-react'
import { Kind } from './model'

export function DbIcon({ kind, size = 17 }: { kind: Kind; size?: number }) {
  if (kind === 'redis') return <Layers size={size} color="#E44545" />
  return <Database size={size} className={'db-icon ' + kind} />
}
export function Modal({
  title,
  children,
  close,
  wide = false,
}: {
  title: string
  children: ReactNode
  close: () => void
  wide?: boolean
}) {
  const ref = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    const dialog = ref.current!
    dialog.showModal()
    return () => dialog.close()
  }, [])
  return (
    <dialog
      ref={ref}
      onCancel={(e) => {
        e.preventDefault()
        close()
      }}
      className={wide ? 'wide' : ''}
      aria-label={title}
      onMouseDown={(e) => {
        if (e.target === ref.current) close()
      }}
    >
      <div className="dialog-inner">
        <div className="dialog-head">
          <h2>{title}</h2>
          <button className="icon" title="关闭" onClick={close}>
            <X />
          </button>
        </div>
        {children}
      </div>
    </dialog>
  )
}
interface MenuProps {
  button: ReactNode
  label: string
  children: ReactNode
  align?: 'left' | 'right'
  className?: string
  disabled?: boolean
}
export function Menu({
  button,
  label,
  children,
  align = 'right',
  className = 'icon',
  disabled = false,
}: MenuProps) {
  const [open, set] = useState(false)
  const el = useRef<HTMLDivElement>(null)
  useEffect(() => {
    if (!open) return
    const out = (e: Event) => {
      if (!el.current?.contains(e.target as Node)) set(false)
    }
    const key = (e: KeyboardEvent) => {
      if (e.key === 'Escape') set(false)
    }
    document.addEventListener('pointerdown', out)
    document.addEventListener('keydown', key)
    return () => {
      document.removeEventListener('pointerdown', out)
      document.removeEventListener('keydown', key)
    }
  }, [open])
  return (
    <div className="menu" ref={el}>
      <button
        type="button"
        className={className}
        title={label}
        aria-label={label}
        aria-expanded={open}
        disabled={disabled}
        onClick={() => set(!open)}
      >
        {button}
      </button>
      {open && (
        <div className={'popup ' + align} onClick={() => set(false)}>
          {children}
        </div>
      )}
    </div>
  )
}
export function SearchBox({
  value,
  change,
  label,
  inputRef,
  autoFocus,
}: {
  value: string
  change: (s: string) => void
  label: string
  inputRef?: React.RefObject<HTMLInputElement>
  autoFocus?: boolean
}) {
  return (
    <div className="search">
      <Search size={15} />
      <input
        aria-label={label}
        ref={inputRef}
        type="text"
        placeholder={label}
        value={value}
        autoFocus={autoFocus}
        onChange={(e) => change(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === 'Escape') {
            change('')
            e.currentTarget.blur()
          }
        }}
      />
      {value ? (
        <button title="清除搜索" onClick={() => change('')}>
          <X size={14} />
        </button>
      ) : inputRef ? (
        <kbd>/</kbd>
      ) : null}
    </div>
  )
}
export function Toggle({
  on,
  set,
  label,
  disabled,
}: {
  on: boolean
  set: (v: boolean) => void
  label: string
  disabled?: boolean
}) {
  return (
    <button
      className="toggle"
      type="button"
      role="switch"
      disabled={disabled}
      aria-label={label}
      aria-checked={on}
      onClick={() => set(!on)}
    >
      <span />
    </button>
  )
}
