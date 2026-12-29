import { useEffect, useRef, useState } from 'react'
import { api } from './model'
import { Profile } from './profile'
import { Modal } from './ui'
import './profileImpact.css'

export type ProfileImpact = {
  token: string
  expires: string
  items: { kind: string; name: string; id?: string; effect: string }[]
}

export function ProfileReview({
  profile,
  edit,
  close,
  done,
}: {
  profile: Profile
  edit?: { body: object; preview: ProfileImpact }
  close: () => void
  done: (record: Profile) => void
}) {
  const path = 'profiles/' + profile.id
  const action = edit ? 'edit' : 'delete'
  const body = edit?.body ?? { version: profile.version }
  const [impact, set] = useState(edit?.preview)
  const [error, fail] = useState('')
  const [saving, save] = useState(false)
  const [refresh, reload] = useState(0)
  const request = useRef<AbortController>()
  useEffect(() => {
    if (refresh === 0 && edit) return
    const controller = new AbortController()
    fail('')
    api<ProfileImpact>(path + '/impact', { action, ...body }, controller.signal)
      .then((preview) => {
        if (!controller.signal.aborted) set(preview)
      })
      .catch((e) => {
        if (!controller.signal.aborted) fail((e as Error).message)
      })
    return () => controller.abort()
  }, [path, refresh, edit, profile.version])
  useEffect(() => () => request.current?.abort(), [])
  async function submit() {
    if (!impact || saving) return
    save(true)
    const controller = (request.current = new AbortController())
    try {
      const input = { ...body, token: impact.token }
      let result = profile
      if (edit) result = await api<Profile>(path, input, controller.signal, 'PUT')
      else await api(path, input, controller.signal, 'DELETE')
      if (!controller.signal.aborted) done(result)
    } catch (e) {
      if (!controller.signal.aborted) {
        set(undefined)
        fail((e as Error).message)
        save(false)
      }
    }
  }
  return (
    <Modal title={edit ? '确认资产变更' : '删除资产'} close={() => !saving && close()}>
      <div className="modal-body profile-impact">
        <p>
          {edit
            ? `保存「${profile.name}」的修改前，请核对以下影响。`
            : `将删除「${profile.name}」的配置和已保存的密码。`}
          数据库、任务定义和历史记录会保留。
        </p>
        {error ? (
          <p role="alert">{error}</p>
        ) : impact ? (
          <>
            <strong>
              {impact.items.length ? `受影响的依赖 · ${impact.items.length} 项` : '未发现受影响的依赖'}
            </strong>
            <ul>
              {impact.items.map(({ kind, id, name, effect }, index) => (
                <li key={index}>
                  <strong>
                    {kind} · {name}
                  </strong>
                  {id && <small>ID {id}</small>}
                  <span>{effect}</span>
                </li>
              ))}
            </ul>
            <small>
              本次预览有效至 {new Date(impact.expires).toLocaleTimeString()}。依赖变化后需重新预览。
            </small>
          </>
        ) : (
          <p role="status">正在核对资产依赖…</p>
        )}
      </div>
      <div className="modal-footer">
        <button className="outline" disabled={saving} onClick={close}>
          {edit ? '返回编辑' : '取消'}
        </button>
        {error ? (
          <button className="primary" onClick={() => reload((n) => n + 1)}>
            重新预览
          </button>
        ) : (
          <button
            className={edit ? 'primary' : 'primary danger-bg'}
            disabled={saving || !impact}
            onClick={submit}
          >
            {edit ? '确认保存' : '确认删除'}
          </button>
        )}
      </div>
    </Modal>
  )
}
