import { adminEnv, authenticate } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-compare-'))
const state = join(dir, 'tasks.json')
const service = spawn('../datadeck', ['-port', '0', '-sync-state', state], {
  stdio: ['ignore', 'pipe', 'inherit'],
  env: adminEnv,
})
let browser
try {
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const desktop = { width: 1440, height: 900 }
  const mobile = { width: 390, height: 844 }
  const page = await browser.newPage({ viewport: { ...desktop, height: 1100 } })
  const headers = await authenticate(page.context(), origin)
  page.setDefaultTimeout(8000)
  const errors = []
  const endpoint = origin + '/api/sync/compare'
  let writes = 0
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('response', (r) => {
    if (!r.ok()) errors.push([r.url(), r.status()])
    if (r.url() === endpoint + '/apply') writes++
  })
  const button = (name) => page.getByRole('button', { name, exact: true })
  const label = (name) => page.getByLabel(name, { exact: true })
  const dialog = page.getByRole('dialog')
  const sql = dialog.locator('.cm-content')
  const shoot = async (name) => {
    await page.screenshot({ path: 'test-results/compare-' + name + '.png', animations: 'disabled' })
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth))
  }
  const products = async (source) => {
    const res = await page.request.post(origin + '/api/query', {
      headers,
      data: { source, text: 'SELECT id, name, category, price FROM products ORDER BY id' },
    })
    assert(res.ok())
    return (await res.json()).rows
  }
  // A successful repair must trigger a fresh comparison, not just close the preview.
  const compareAfter = async (name) => {
    const [response] = await Promise.all([page.waitForResponse(endpoint), button(name).click()])
    assert(response.ok())
    return response.json()
  }
  await page.goto(origin + '/#compare')
  await label('比对表').selectOption({ label: 'products' })
  assert.equal(await label('源库').inputValue(), 'shop_demo')
  assert.equal(await label('目标库').inputValue(), 'sync_demo')
  const before = await products('sync_demo')
  const source = await products('shop_demo')
  const extra = before.filter(([id]) => !source.some(([key]) => key === id))
  assert.equal(extra.length, 1)
  const initial = await compareAfter('开始比对')
  assert.deepEqual([initial.sourceRows, initial.targetRows], [source.length, before.length])
  assert.deepEqual([initial.missing, initial.changed, initial.extra], [1, 1, 1])
  assert.equal(initial.matched, source.length - 2)
  assert.deepEqual([initial.differentBlocks, initial.blocks], [1, 1])
  assert(initial.schema.changes.some((c) => c.kind === 'index' && c.action === 'add'))
  const rows = page.locator('.compare-data tbody')
  await rows.first().waitFor()
  await shoot('results')
  for (const [name, key] of [
    ['目标缺行', 'id=12'],
    ['值不同', 'id=2'],
    ['仅目标有', 'id=99'],
  ]) {
    await button(name).click()
    assert.equal(await rows.count(), 1)
    assert((await rows.innerText()).includes(key))
  }
  await button('全部').click()
  assert.equal(await rows.count(), 3)
  await page.setViewportSize(mobile)
  await shoot('mobile')
  await page.setViewportSize(desktop)
  await button('预览修复 SQL').click()
  const text = await sql.innerText()
  assert.match(text, /INSERT INTO/i)
  assert.match(text, /UPDATE/i)
  assert.doesNotMatch(text, /DELETE FROM/i)
  await shoot('data-preview')
  await page.setViewportSize(mobile)
  await shoot('preview-mobile')
  await page.setViewportSize(desktop)
  await label('确认目标连接名').fill('wrong')
  assert(await button('确认修复数据').isDisabled())
  await button('取消').click()
  assert.deepEqual(await products('sync_demo'), before)
  assert.equal(writes, 0)

  await button('预览修复 SQL').click()
  await label('确认目标连接名').fill('sync_demo')
  const repaired = await compareAfter('确认修复数据')
  assert.deepEqual([repaired.missing, repaired.changed, repaired.extra], [0, 0, 1])
  const expected = [...source, ...extra].sort((a, b) => a[0] - b[0])
  assert.deepEqual(await products('sync_demo'), expected)
  assert.deepEqual(await products('shop_demo'), source)
  await button('结构差异').click()
  await page.locator('.compare-schema tbody tr').first().waitFor()
  await shoot('schema')
  await button('预览变更 SQL').click()
  assert.match(await sql.innerText(), /CREATE INDEX/i)
  await shoot('schema-preview')
  await label('确认目标连接名').fill('sync_demo')
  const aligned = await compareAfter('确认变更结构')
  assert.deepEqual(aligned.schema.changes, [])
  await page.getByText('未发现表结构差异').waitFor()
  assert.deepEqual(await products('sync_demo'), expected)
  assert.equal(writes, 2)
  console.log('OK: row filters, cancel, wrong target, SQL previews, repair, target-only row, create index')

  await label('源库').selectOption('ops_demo')
  await label('比对表').selectOption({ label: 'request_logs' })
  const logs = await compareAfter('开始比对')
  assert.equal(logs.missing, 600)
  assert.deepEqual([logs.differentBlocks, logs.blocks], [2, 2])
  assert.equal(logs.rows.length, 100)
  const [preview] = await Promise.all([
    page.waitForResponse(endpoint + '/preview'),
    button('预览修复 SQL').click(),
  ])
  assert.equal((await preview.json()).affected, 200)
  await button('取消').click()
  await button('数据同步').click()
  await label('任务名称').fill('只读核对订单')
  await label('选择 orders').check()
  await button('创建任务').click()
  await button('任务详情').click()
  await page.getByTitle('比对 orders').click()
  await page.waitForURL(origin + '/#compare')
  const orders = await compareAfter('开始比对')
  assert.deepEqual([orders.sourceRows, orders.targetRows], [360, 0])
  assert.equal(writes, 2)
  assert.deepEqual(errors, [])
  console.log('OK: desktop and mobile, source change, sample and repair limits, sync task shortcut')
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
  await rm(dir, { recursive: true, force: true })
}
