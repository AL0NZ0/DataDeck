import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { chromium } from 'playwright-core'

// The asset store is the persistence layer for the whole platform: if a saved
// connection does not come back after a restart, alerts and sync tasks silently
// stay idle. This covers save, encrypt-at-rest, restart recovery and the UI.
await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-assets-'))
const state = join(dir, 'tasks.json')
const args = ['-port', '0', '-sync-state', state]
const env = Object.fromEntries(
  Object.entries(process.env).filter(([key]) => !key.startsWith('DATADECK_')),
)
let service
let browser

async function start() {
  service = spawn('../datadeck', args, { stdio: ['ignore', 'pipe', 'inherit'], env })
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin, 'service did not print its address')
  return origin
}
async function stop() {
  service.kill('SIGTERM')
  await once(service, 'exit', { signal: AbortSignal.timeout(10000) })
}

try {
  let origin = await start()
  const headers = { 'X-DataDeck': '1' }
  const request = async (method, path, data) => {
    const res = await fetch(origin + '/api/' + path, {
      method,
      headers: data ? { ...headers, 'Content-Type': 'application/json' } : headers,
      body: data ? JSON.stringify(data) : undefined,
    })
    return { ok: res.ok, status: res.status, body: await res.json() }
  }

  // --- Saved asset persists its secret encrypted, never in the clear.
  const created = await request('POST', 'assets', {
    name: '回归-离线库',
    kind: 'postgres',
    environment: 'production',
    host: '127.0.0.1',
    port: 1,
    user: 'app',
    database: 'orders',
    tls: false,
    writable: false,
    tags: ['核心'],
    owner: '阿洛',
    autoConnect: true,
    password: 'regression-secret',
  })
  assert(created.ok, JSON.stringify(created.body))
  assert.equal(created.body.asset.hasSecret, true)
  assert.equal(created.body.asset.secret, undefined, 'secret must not be returned')
  assert.equal(created.body.error, undefined, 'port 1 is unreachable, but saving must succeed')

  const raw = await readFile(join(dir, 'assets.json'), 'utf8')
  assert(!raw.includes('regression-secret'), 'assets.json must not contain the plaintext password')
  const keyMode = await readFile(join(dir, 'secret.key'), 'utf8')
  assert(keyMode.trim().length === 64, 'key file should hold a hex-encoded 32 byte key')

  // --- Bulk import creates the rest, and rejects unknown environments.
  const csv =
    'name,kind,environment,host,port,user,database,tls,writable,tags,owner,note,autoConnect\n' +
    '回归-测试库,postgres,staging,10.0.0.2,5432,app,stage,true,false,报表|只读,张三,,false\n'
  const imported = await fetch(origin + '/api/assets/import', {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'text/csv' },
    body: csv,
  })
  assert(imported.ok)
  const importedBody = await imported.json()
  assert.equal(importedBody.created, 1)
  const bad = await fetch(origin + '/api/assets/import', {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'text/csv' },
    body: 'name,kind,environment,host,port,user,database\n坏行,postgres,qa,1.1.1.1,5432,u,d\n',
  })
  const badBody = await bad.json()
  assert.equal(badBody.created, 0)
  assert.equal(badBody.problems.length, 1, 'an unknown environment must be reported per row')

  // --- Grouping and labels survive a reload.
  let book = (await request('GET', 'assets')).body
  assert.equal(book.assets.length, 2)
  assert.equal(book.groups.length, 3)
  const target = book.assets.find((a) => a.name === '回归-测试库')
  await request('POST', 'assets/bulk', {
    ids: [target.id],
    environment: 'production',
    owner: '运维组',
    addTags: ['待接入'],
  })
  book = (await request('GET', 'assets')).body
  const moved = book.assets.find((a) => a.id === target.id)
  assert.equal(moved.environment, 'production')
  assert.equal(moved.owner, '运维组')
  assert(moved.tags.includes('待接入') && moved.tags.includes('报表'))

  // --- Restart: the asset is retried, fails cleanly, and records why.
  await stop()
  origin = await start()
  book = (await request('GET', 'assets')).body
  assert(book.restore, 'a restore report should be published at startup')
  assert.equal(book.restore.total, 2)
  assert.equal(book.restore.ok, 0, 'both assets point at unreachable hosts')
  assert.equal(book.restore.failed.length, 1, 'only the asset with a stored password is retried')
  const restored = book.assets.find((a) => a.name === '回归-离线库')
  assert(restored.lastError, 'the failure reason must be visible in the list')
  assert.equal(restored.hasSecret, true, 'a failed restore must not drop the saved secret')

  // --- The page renders without console errors and groups by environment.
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const errors = []
  const context = await browser.newContext({ viewport: { width: 1440, height: 930 } })
  const page = await context.newPage()
  page.setDefaultTimeout(8000)
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('console', (m) => {
    if (m.type() === 'error') errors.push(m.text())
  })
  await page.goto(origin + '/#assets')
  await page.locator('.asset-card').first().waitFor()
  assert.equal(await page.locator('.asset-card').count(), 2)
  assert((await page.locator('.asset-group').count()) >= 1, 'assets should be grouped')
  assert(
    (await page.locator('.asset-notice').first().innerText()).includes('自动重连'),
    'the restore report should be shown',
  )
  // Filtering by environment and searching by owner both narrow the list.
  await page.locator('.asset-toolbar .tabs button', { hasText: '生产' }).click()
  assert.equal(await page.locator('.asset-card').count(), 2)
  await page.getByPlaceholder('搜索名称、地址、负责人、标签').fill('运维组')
  assert.equal(await page.locator('.asset-card').count(), 1)
  await page.getByPlaceholder('搜索名称、地址、负责人、标签').fill('不存在的东西')
  await page.getByText('没有匹配的资产').waitFor()
  await page.getByPlaceholder('搜索名称、地址、负责人、标签').fill('')

  // Creating an asset from the UI keeps the environment the operator picked.
  await page.getByRole('button', { name: '新建资产' }).click()
  const form = page.locator('.asset-form')
  await form.locator('input').first().fill('回归-界面新建')
  // Pick an environment explicitly; the form defaults to 开发.
  await form.locator('.env-pick button', { hasText: '测试' }).click()
  await form.locator('input[placeholder="主机名或 IP"]').fill('127.0.0.1')
  await form.locator('input[type=number]').first().fill('1')
  await form.locator('input[placeholder="数据库用户"]').fill('app')
  await form.locator('input[placeholder="数据库密码"]').fill('ui-secret')
  // The database name input has no placeholder, it is the last text field
  // before the tag editor.
  await form.locator('.form-body > label > input[type=text]').last().fill('ui')
  await page.getByRole('button', { name: '保存' }).click()
  // The production filter is still active, and the new asset is 测试.
  await page.locator('.asset-toolbar .tabs button', { hasText: '全部' }).click()
  await page.getByText('回归-界面新建').first().waitFor()
  book = (await request('GET', 'assets')).body
  const made = book.assets.find((a) => a.name === '回归-界面新建')
  assert(made, 'the asset created in the UI should be saved')
  assert.equal(made.environment, 'staging')
  assert.equal(made.hasSecret, true)

  // The secret entered in the UI is also encrypted on disk.
  const rawUI = await readFile(join(dir, 'assets.json'), 'utf8')
  assert(!rawUI.includes('ui-secret'))

  // Deletion removes the asset but leaves the others alone.
  await page
    .locator('.asset-card', { hasText: '回归-界面新建' })
    .getByRole('button', { name: '删除' })
    .click()
  await page.getByRole('button', { name: '确认' }).click()
  await page.getByText('回归-界面新建').first().waitFor({ state: 'detached' })
  book = (await request('GET', 'assets')).body
  assert.equal(book.assets.length, 2)

  assert.deepEqual(errors, [], 'the assets page must not raise console errors')
  await page.screenshot({ path: 'test-results/assets-page.png', fullPage: true })
  await page.setViewportSize({ width: 430, height: 900 })
  await page.reload()
  await page.locator('.asset-card').first().waitFor()
  assert.equal(await page.locator('.asset-card').count(), 2)
  console.log('OK: encrypted store, CSV import, grouping, restart recovery, UI create and delete')
} finally {
  await browser?.close()
  if (service && service.exitCode === null) await stop().catch(() => {})
  await rm(dir, { recursive: true, force: true })
}