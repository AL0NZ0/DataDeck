import { apiFetch } from './model'
import { useState } from 'react'
import { FileDown, Upload } from 'lucide-react'
import { Modal } from './ui'
import { environments, Profile } from './profile'
import { engines } from './model'

const template =
  '\uFEFF连接名称,引擎,环境,主机,端口,数据库,用户名,TLS,业务系统,项目,负责人,标签,备注\r\n示例连接,postgres,测试,db.example.invalid,5432,example,reader,是,订单,联调,值班组,"只读,示例",替换后再导入\r\n'
export function ProfileImport({ close, done }: { close: () => void; done: (count: number) => void }) {
  const [selected, setSelected] = useState<File>()
  const [rows, setRows] = useState<Profile[]>([])
  const [error, fail] = useState('')
  const [busy, setBusy] = useState(false)
  async function send(file: File, apply: boolean) {
    setBusy(true)
    fail('')
    try {
      if (file.size > 2 * 1024 * 1024) throw new Error('文件不得超过 2 MiB')
      const res = await apiFetch('/api/profiles/import' + (apply ? '?apply=1' : ''), {
        method: 'POST',
        body: file,
        headers: { 'X-DataDeck': '1' },
      })
      const data = await res.json()
      if (!res.ok) throw new Error(data.error)
      if (apply) done(data.length)
      else setRows(data)
    } catch (e) {
      fail((e as Error).message)
    } finally {
      setBusy(false)
    }
  }
  return (
    <Modal title="批量导入资产" wide close={() => !busy && close()}>
      <div className="modal-body form-body">
        <p>
          按模板填写 UTF-8 CSV 或 Excel 首张工作表，最多 200 条。请勿填写密码，导入后默认只读，需手动连接。
        </p>
        <a
          className="profile-template"
          download="DataDeck-资产模板.csv"
          href={'data:text/csv;charset=utf-8,' + encodeURIComponent(template)}
        >
          <FileDown size={16} />
          下载 CSV 模板
        </a>
        <label>
          选择文件
          <input
            type="file"
            accept=".csv,.xlsx"
            disabled={busy}
            onChange={(e) => {
              const file = e.target.files?.[0]
              setSelected(file)
              setRows([])
              fail('')
              if (file) void send(file, false)
            }}
          />
        </label>
        {rows.length > 0 && (
          <>
            <strong>待新增 {rows.length} 条资产</strong>
            <div className="profile-preview">
              {rows.map((p) => (
                <div key={p.name}>
                  <b>
                    {p.name} · {environments[p.environment]}
                  </b>
                  <br />
                  {engines[p.kind]} · {p.host}:{p.port} ·{' '}
                  {p.kind === 'kafka'
                    ? 'SASL ' + (p.sasl ?? 'none')
                    : p.kind === 'elasticsearch'
                      ? p.database || '全部索引'
                      : p.kind === 'mongodb'
                        ? p.database || 'test'
                        : p.kind === 'rabbitmq'
                          ? 'vhost ' + (p.database || '/')
                          : p.kind === 'rocketmq'
                            ? p.database || '默认命名空间'
                            : p.database}{' '}
                  · {p.tls ? 'TLS' : '未加密连接'}
                </div>
              ))}
            </div>
          </>
        )}
        {error && (
          <div className="query-error" role="alert">
            {error}
          </div>
        )}
      </div>
      <div className="modal-footer">
        <button className="outline" disabled={busy} onClick={close}>
          取消
        </button>
        <button
          className="primary"
          disabled={busy || !rows.length}
          onClick={() => selected && send(selected, true)}
        >
          <Upload size={15} />
          确认导入
        </button>
      </div>
    </Modal>
  )
}
