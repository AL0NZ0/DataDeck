import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { adminEnv, authenticate } from './admin.mjs'
import { chromium } from 'playwright-core'
import assert from 'node:assert/strict'
import { readFile, mkdir } from 'node:fs/promises'

await mkdir('test-results', { recursive: true })
const browser = await chromium.launch({
  headless: true,
  executablePath:
    process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
})
const dir = await mkdtemp(join(tmpdir(), 'datadeck-workbench-'))
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'state')], {
  env: adminEnv,
  stdio: ['ignore', 'pipe', 'inherit'],
})
try {
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 }, acceptDownloads: true })
  await authenticate(page.context(), origin)
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('response', (res) => {
    if (res.status() >= 400 && ![400].includes(res.status())) errors.push('HTTP ' + res.status())
  })
  page.setDefaultTimeout(6000)
  const title = (t) => page.getByTitle(t, { exact: true })
  const button = (s) => page.getByRole('button', { name: s, exact: true })
  const rows = page.locator('.data-grid tbody tr')
  await page.goto(origin)
  await rows.first().waitFor()
  await page.locator('.table-row.selected').waitFor()
  await page.screenshot({ path: 'test-results/datadeck-desktop.png' })
  assert.equal(await rows.count(), 50)
  assert.equal(await rows.first().locator('td').nth(1).textContent(), '10360')
  await title('下一页').click()
  assert.equal(await rows.first().locator('td').nth(1).textContent(), '10310')
  await title('筛选结果').click()
  await page.getByPlaceholder('筛选结果').fill('已完成')
  await page.waitForFunction(() => document.querySelectorAll('tbody tr').length < 50)
  const matched = await rows.count()
  assert(matched > 0)
  await title('导出结果').click()
  const [download] = await Promise.all([page.waitForEvent('download'), button('导出 CSV').click()])
  const content = await readFile(await download.path(), 'utf8')
  assert(content.includes('order_no'))
  assert.equal(content.split('\r\n').length, matched + 1)
  await title('关闭筛选').click()
  await title('导出结果').click()
  const [jsonDownload] = await Promise.all([page.waitForEvent('download'), button('导出 JSON').click()])
  const json = JSON.parse(await readFile(await jsonDownload.path(), 'utf8'))
  assert.equal(json.length, 100)
  assert.equal(json[0].id, 10360)
  await title('导出整表 orders').click()
  const [allRows] = await Promise.all([page.waitForEvent('download'), button('导出 CSV').click()])
  const csv = await readFile(await allRows.path(), 'utf8')
  assert.equal(csv.trimEnd().split('\n').length, 361)
  await title('预览 customers 前 100 行').click()
  await page.waitForFunction(() => document.querySelectorAll('tbody tr').length === 17)
  await button('收藏').click()
  await button('保存').click()
  await button('收藏夹').click()
  await button('在工作台打开').click()
  await title('格式化 SQL').click()
  await page.waitForFunction(() => document.querySelectorAll('.cm-line').length > 3)
  await page.locator('.cm-content').click()
  const mod = process.platform === 'darwin' ? 'Meta' : 'Control'
  await page.keyboard.press(mod + '+Enter')
  await page.waitForFunction(() => document.querySelectorAll('tbody tr').length === 17)
  await title('新建查询').click()
  await page.locator('.cm-content').click()
  await page.keyboard.insertText('SELECT COUNT(*) AS rows FROM orders;')
  await page.keyboard.press(mod + '+Enter')
  await page.getByText('360', { exact: true }).waitFor()
  await page.keyboard.press(mod + '+a')
  await page.keyboard.insertText('DELETE FROM orders;')
  await page.keyboard.press(mod + '+Enter')
  await page.getByText('当前连接为只读', { exact: false }).waitFor()
  await button('执行历史').click()
  assert.equal(await page.locator('.record').count(), 5)
  await button('数据源').click()
  await button('新建连接').click()
  await button('Redis').click()
  assert.equal(await page.getByLabel('端口').inputValue(), '6379')
  await page.screenshot({ path: 'test-results/datadeck-connect.png' })
  await button('取消').click()
  await page.reload()
  await button('新建资产').waitFor()
  assert.equal(new URL(page.url()).hash, '#sources')
  await button('工作台').click()
  await page.setViewportSize({ width: 1280, height: 720 })
  await rows.first().waitFor()
  await page.screenshot({ path: 'test-results/datadeck-laptop.png' })
  await title('常用命令').click()
  await button('按天统计销售额').click()
  assert.equal(await rows.count(), 0)
  await title('运行选中内容或全部命令').click()
  await rows.first().waitFor()
  await page.setViewportSize({ width: 390, height: 844 })
  await page.reload()
  await rows.first().waitFor()
  await page.screenshot({ path: 'test-results/datadeck-mobile.png' })
  await title('展开资源管理器').click()
  await title('预览 products 前 100 行').click()
  await page.waitForFunction(() => document.querySelectorAll('tbody tr').length === 12)
  // Keep queue and vhost separate even when names contain slashes,
  // quotes, spaces or backslashes.
  const fixtures = [
    'clickhouse',
    'doris',
    'mysql',
    'postgres',
    'kafka',
    'elasticsearch',
    'mongodb',
    'rabbitmq',
    'rocketmq',
    'redis',
  ].map((kind) => ({
    id: 'test-' + kind,
    name: 'Fixture ' + kind,
    database: 'sandbox',
    kind,
    demo: false,
    writable: ['mysql', 'clickhouse', 'doris', 'kafka', 'redis'].includes(kind),
  }))
  const fake = fixtures.find((v) => v.kind === 'rabbitmq')
  const queue = { namespace: 'ops/team', name: 'batch / "orders" \\ retry', fields: [] }
  await page.route('**/api/sources', async (route) => {
    const response = await route.fetch()
    await route.fulfill({ response, json: [...(await response.json()), ...fixtures] })
  })
  await page.route('**/api/sources/test-*/schema', (route) =>
    route.fulfill({
      json: route
        .request()
        .url()
        .endsWith('/' + fake.id + '/schema')
        ? [queue]
        : [],
    }),
  )

  await page.setViewportSize({ width: 1280, height: 720 })
  await page.reload()
  await page.locator('.db-row').filter({ hasText: fake.name }).click()
  await page.getByTitle('查看队列 ' + queue.namespace + '/' + queue.name).click()
  const command = 'SHOW QUEUE ' + JSON.stringify(queue.namespace) + ' ' + JSON.stringify(queue.name)
  await page.waitForFunction(
    (expected) => document.querySelector('.cm-content')?.innerText.trim() === expected,
    command,
  )
  const options = async (label, expected) => {
    const picker = page.getByRole('combobox', { name: label })
    await picker.waitFor()
    const list = await picker
      .locator('option[value^="test-"]')
      .evaluateAll((items) => items.map((el) => el.value.slice(5)))
    assert.deepEqual(list, expected, label)
    return picker
  }
  await button('数据同步').click()
  const syncSource = await options('源库', ['clickhouse', 'mysql', 'postgres'])
  await syncSource.selectOption('test-clickhouse')
  await options('目标库', ['mysql'])
  assert(await button('增量同步').isDisabled())
  await button('数据比对').click()
  await options('源库', ['mysql', 'postgres'])
  await options('目标库', ['postgres'])
  await button('备份恢复').click()
  await options('源库', ['mysql', 'postgres'])
  await button('变更工单').click()
  await button('新建工单').click()
  const change = await options('目标连接', ['clickhouse', 'doris', 'mysql'])
  await change.selectOption('test-doris')
  await page.getByText(/更新和删除要求 Unique Key 表/).waitFor()
  await button('取消').click()
  await button('自动化').click()
  await page.locator('.auto-create button').filter({ hasText: '定时 SQL' }).click()
  await options('任务连接', ['clickhouse', 'doris', 'mysql', 'postgres'])
  assert.deepEqual(errors, [])
  console.log(
    'OK: live query, pagination, filter, CSV/JSON, table export, presets, table preview, favorites, format, shortcut, read-only, history, connection form, mobile, RabbitMQ quoting, engine-specific pickers',
  )
} finally {
  await browser.close()
  if (service.exitCode === null && service.signalCode === null) {
    const stopped = once(service, 'exit')
    service.kill('SIGINT')
    await stopped
  }
  await rm(dir, { recursive: true, force: true })
}
