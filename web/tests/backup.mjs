import { adminEnv, authenticate } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-backup-'))
const archives = join(dir, 'archives')
const service = spawn(
  '../datadeck',
  ['-port', '0', '-sync-state', join(dir, 'tasks.json'), '-backup-dir', archives],
  {
    stdio: ['ignore', 'pipe', 'inherit'],
    env: adminEnv,
  },
)
let browser
try {
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  const endpoint = origin + '/api/backups'
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const desktop = { width: 1440, height: 960 }
  const mobile = { width: 390, height: 844 }
  const page = await browser.newPage({ viewport: desktop })
  const headers = await authenticate(page.context(), origin)
  page.setDefaultTimeout(10000)
  const errors = []
  let restores = 0
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('request', (r) => {
    if (r.url() === endpoint + '/restore') restores++
  })
  page.on('response', (r) => {
    if (!r.ok()) errors.push([r.status(), new URL(r.url()).pathname])
  })
  await page.route('**/*', (route) => {
    if (new URL(route.request().url()).origin === origin) return route.continue()
    return route.abort()
  })
  const button = (name) => page.getByRole('button', { name, exact: true })
  const label = (name) => page.getByLabel(name, { exact: true })
  const dialog = page.getByRole('dialog')
  const files = page.locator('.backup-file')
  const shot = async (name) => {
    await page.screenshot({ path: 'test-results/backup-' + name + '.png', animations: 'disabled' })
    assert(
      await page.evaluate(() => {
        const node = document.querySelector('dialog[open]') || document.querySelector('.backup-page')
        return (
          document.documentElement.scrollWidth <= window.innerWidth && node.scrollWidth <= node.clientWidth
        )
      }),
    )
  }
  const read = async (path) => {
    const response = await page.request.get(origin + '/api/' + path, { headers })
    assert(response.ok())
    return response.json()
  }
  const query = async (source, text) => {
    const response = await page.request.post(origin + '/api/query', { headers, data: { source, text } })
    assert(response.ok())
    return (await response.json()).rows
  }
  const products = (source) => query(source, 'SELECT id, name, category, price FROM products ORDER BY id')
  const inventory = (source) => query(source, 'SELECT * FROM inventory ORDER BY warehouse_id, product_id')
  const sourceProducts = await products('shop_demo')
  const sourceInventory = await inventory('shop_demo')
  const before = await products('sync_demo')
  assert.notDeepEqual(before, sourceProducts)
  const unchanged = async () => {
    assert.deepEqual(await products('sync_demo'), before)
    assert(!(await read('sources/sync_demo/schema')).some((t) => t.name === 'inventory'))
    assert.equal((await read('backups')).backups.length, 1)
    assert.equal(restores, 0)
  }
  await page.goto(origin + '/#backup')
  await label('源库').selectOption('shop_demo')
  assert(await label('上传到 S3 / MinIO').isDisabled())
  const protect = page.getByRole('switch', { name: '高风险操作前备份' })
  assert(!(await protect.isChecked()))
  for (const enabled of [true, false]) {
    await protect.click()
    await page.getByRole('switch', { name: '高风险操作前备份', checked: enabled }).waitFor()
    assert.equal((await read('backups')).protectWrites, enabled)
  }
  await button('指定表').click()
  assert(await button('立即备份').isDisabled())
  await label('选择 products').check()
  await label('选择 inventory').check()
  await button('立即备份').click()
  await files.first().waitFor()
  const [file] = (await read('backups')).backups
  assert.equal(file.trigger, 'manual')
  assert.equal(file.scope, 'selected')
  assert.equal(file.remote, false)
  assert.equal(file.localCheck.status, 'verified')
  assert(Number.isFinite(Date.parse(file.localCheck.verifiedAt)))
  await files.getByText('本地已核验', { exact: true }).waitFor()
  assert.equal(file.rows, sourceProducts.length + sourceInventory.length)
  assert.deepEqual(file.tables.map((t) => t.name).sort(), ['inventory', 'products'])
  await files.locator('summary').click()
  await files.getByText(/最近核验通过 \d{4}/).waitFor()
  await shot('desktop')
  const [download] = await Promise.all([page.waitForEvent('download'), button('下载').click()])
  const blob = await readFile(await download.path())
  assert(download.suggestedFilename().endsWith('.ddbak'))
  assert.equal(blob.length, file.bytes)
  assert.equal(createHash('sha256').update(blob).digest('hex'), file.sha256)

  await button('恢复').click()
  assert.equal(await label('目标库').inputValue(), 'sync_demo')
  assert.equal(await label('目标库').locator('option').count(), 1)
  // Simulate a stale target selection. The actual server must reject the read-only demo.
  const preview = endpoint + '/' + file.id + '/preview'
  await page.route(
    preview,
    (route) => route.continue({ postData: JSON.stringify({ target: 'shop_demo', tables: [] }) }),
    { times: 1 },
  )
  await button('预览恢复').click()
  await dialog.getByRole('alert').waitFor()
  assert.deepEqual(errors.splice(0), [[409, new URL(preview).pathname]])
  assert.equal(await button('确认恢复').count(), 0)
  await unchanged()
  await button('指定恢复表').click()
  assert(await button('预览恢复').isDisabled())
  await dialog.getByLabel('选择 products', { exact: true }).check()
  await button('预览恢复').click()
  await label('确认恢复目标').fill('wrong')
  assert(await button('确认恢复').isDisabled())
  assert.equal(await dialog.locator('.backup-impact-list details').count(), 1)
  await button('返回配置').click()
  await button('取消').click()
  await unchanged()

  await button('恢复').click()
  await button('预览恢复').click()
  await dialog.getByText('新建 1 张').waitFor()
  await dialog.getByText('覆盖 1 张').waitFor()
  const sql = dialog.locator('.backup-impact-list details')
  await sql.filter({ hasText: 'inventory' }).locator('summary').click()
  assert.match(await sql.filter({ hasText: 'inventory' }).locator('pre').innerText(), /CREATE TABLE/)
  assert.match(await sql.filter({ hasText: 'products' }).locator('pre').textContent(), /DELETE FROM/)
  await shot('preview')
  await page.setViewportSize(mobile)
  await shot('preview-mobile')
  await page.setViewportSize(desktop)
  await unchanged()
  const confirm = async (expected) => {
    await label('确认恢复目标').fill('sync_demo')
    await button('确认恢复').click()
    await dialog.waitFor({ state: 'hidden' })
    await files.nth(expected - 1).waitFor()
    await page.locator('.backup-event.success').filter({ hasText: '恢复完成' }).waitFor()
    const state = await read('backups')
    assert.equal(state.backups.length, expected)
    assert(!state.active && !state.last.error)
    assert.equal(state.backups[0].trigger, 'safety')
    assert.equal(state.backups[0].localCheck.status, 'verified')
    assert.deepEqual(
      state.backups[0].tables.map((t) => t.name),
      ['products'],
    )
  }
  await confirm(2)
  assert.deepEqual(await products('sync_demo'), sourceProducts)
  assert.deepEqual(await inventory('sync_demo'), sourceInventory)
  await files.first().getByRole('button', { name: '恢复' }).click()
  await button('预览恢复').click()
  await confirm(3)
  assert.equal(restores, 2)
  assert.deepEqual(await products('sync_demo'), before)
  assert.deepEqual(await inventory('sync_demo'), sourceInventory)
  assert.deepEqual(await products('shop_demo'), sourceProducts)
  console.log(
    'OK: selected tables, verified download, rejected preview, cancel, restore and safety copy rollback',
  )

  await button('整库').click()
  await label('执行方式').selectOption('daily')
  const at = String((new Date().getHours() + 3) % 24).padStart(2, '0') + ':15'
  await label('每天备份时间').fill(at)
  await label('保留份数').fill('3')
  await button('创建并启用计划').click()
  await button('暂停').waitFor()
  const [plan] = (await read('backups')).plans
  assert.deepEqual([plan.at, plan.keep, plan.scope, plan.enabled], [at, 3, 'all', true])
  await shot('plan')
  await button('暂停').click()
  await button('启用').waitFor()
  assert.equal((await read('backups')).plans[0].enabled, false)
  await button('启用').click()
  await button('暂停').waitFor()
  assert.equal((await read('backups')).plans[0].enabled, true)
  await page.getByTitle('删除计划').click()
  await button('确认删除').click()
  await page.getByText('暂无定时计划').waitFor()
  assert.equal((await read('backups')).plans.length, 0)

  await page.reload()
  await files.nth(2).waitFor()
  await page.setViewportSize(mobile)
  await shot('mobile')
  await files.last().getByTitle('删除本地备份').click()
  await button('取消').click()
  assert.equal((await read('backups')).backups.length, 3)
  await files.last().getByTitle('删除本地备份').click()
  await button('确认删除').click()
  await files.nth(2).waitFor({ state: 'detached' })
  const after = await read('backups')
  assert.equal(after.backups.length, 2)
  assert(!after.backups.some((b) => b.id === file.id))
  await assert.rejects(readFile(join(archives, file.id + '.ddbak')), { code: 'ENOENT' })
  // External loss must invalidate the earlier successful capture on refresh.
  await rm(join(archives, after.backups[0].id + '.ddbak'))
  await writeFile(join(archives, after.backups[1].id + '.ddbak'), 'truncated')
  await page.reload()
  await page.getByRole('alert').filter({ hasText: '2 份归档存在缺失' }).waitFor()
  await files.first().getByText('本地缺失', { exact: true }).waitFor()
  await files.last().getByText('本地损坏', { exact: true }).waitFor()
  for (const row of [files.first(), files.last()]) {
    assert(await row.getByRole('button', { name: '恢复' }).isDisabled())
    assert(await row.getByRole('button', { name: '下载' }).isDisabled())
  }
  await shot('integrity-mobile')

  // A missing remote copy permits an explicit conditional repair. An upload
  // with an uncertain outcome stays read-only while the server reconciles it.
  await page.route(endpoint, (route) =>
    route.fulfill({
      json: {
        ...after,
        store: { configured: true },
        backups: after.backups.map((entry, i) => ({
          ...entry,
          remote: i === 0,
          remoteCheck: { status: i === 0 ? 'missing' : 'unknown' },
        })),
      },
    }),
  )
  await page.reload()
  await files.last().getByText('远端状态未知', { exact: true }).waitFor()
  assert.equal(
    await files
      .last()
      .getByTitle(/上传|补传/)
      .count(),
    0,
  )
  await files.first().getByTitle('补传到 S3 / MinIO').click()
  await dialog.getByText(/补传不会覆盖已有对象/).waitFor()
  await button('取消').click()
  assert.deepEqual(errors, [])
  console.log('OK: protection switch, scheduling, pause, resume, delete, desktop and mobile')
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
  await rm(dir, { recursive: true, force: true })
}
