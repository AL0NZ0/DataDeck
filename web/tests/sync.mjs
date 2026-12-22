import { chromium } from 'playwright-core'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { mkdtemp, mkdir, readFile, rm } from 'node:fs/promises'
import assert from 'node:assert/strict'

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-sync-'))
const path = join(dir, 'tasks.json')
const service = spawn('../datadeck', ['-port', '0', '-sync-state', path], {
  stdio: ['ignore', 'pipe', 'inherit'],
  env: Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('DATADECK_'))),
})
let browser
try {
  const line = String((await once(service.stdout, 'data'))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('response', (r) => {
    if (r.status() >= 400) errors.push([r.url(), r.status()])
  })
  page.setDefaultTimeout(6500)
  const button = (name) => page.getByRole('button', { name, exact: true })
  const shot = (name) =>
    page.screenshot({ path: 'test-results/sync-' + name + '.png', animations: 'disabled' })
  const open = async () => {
    await page.goto(origin + '/#sync')
    await button('数据同步').waitFor()
  }
  const confirm = async (name) => {
    await button(name).click()
    const submit = button('确认' + name)
    await page.getByLabel('确认目标连接名').fill('wrong')
    assert(await submit.isDisabled())
    await page.getByLabel('确认目标连接名').fill('sync_demo')
    await submit.click()
    await page.locator('dialog').waitFor({ state: 'hidden' })
  }
  await open()
  await page.getByLabel('选择 orders', { exact: true }).waitFor()
  await shot('empty')
  const choose = (t) => page.getByLabel('选择 ' + t, { exact: true })
  const schema = async () => {
    const r = await page.request.get(origin + '/api/sources/sync_demo/schema', {
      headers: { 'X-DataDeck': '1' },
    })
    assert(r.ok())
    return (await r.json()).map((t) => t.name)
  }
  assert(!(await schema()).includes('inventory'))
  await page.getByLabel('任务名称').fill('库存与仓库同步')
  await choose('inventory').check()
  await choose('warehouses').check()
  await choose('orders').check()
  await shot('missing')
  await button('预览建表 SQL').click()
  await page.locator('.ddl-sql .cm-content').waitFor()
  assert.equal(await page.locator('.ddl-tabs button').count(), 2)
  assert(!(await schema()).includes('inventory'))
  await button('取消').click()
  await button('预览建表 SQL').click()
  await page.locator('.ddl-sql .cm-content').waitFor()
  assert.match(await page.locator('.ddl-sql .cm-content').innerText(), /PRIMARY KEY/)
  await shot('preview')
  await page.setViewportSize({ width: 390, height: 844 })
  await shot('preview-mobile')
  await page.setViewportSize({ width: 1440, height: 900 })
  await button('warehouses').click()
  assert.match(await page.locator('.ddl-sql .cm-content').innerText(), /UNIQUE/)
  await page.getByLabel('确认建表目标').fill('wrong')
  assert(await button('确认建表').isDisabled())
  await page.getByLabel('确认建表目标').fill('sync_demo')
  await button('确认建表').click()
  await page.locator('dialog').waitFor({ state: 'hidden' })
  await button('创建任务').waitFor()
  assert((await schema()).includes('inventory'))
  const res = await page.request.post(origin + '/api/query', {
    headers: { 'X-DataDeck': '1' },
    data: { source: 'sync_demo', text: 'SELECT count(*) FROM inventory' },
  })
  assert.equal((await res.json()).rows[0][0], 0)
  await choose('orders').uncheck()
  await button('创建任务').click()
  await confirm('立即执行')
  await page.getByText('上次处理 6 行', { exact: true }).waitFor()
  await page.getByTitle('删除任务').click()
  await button('确认删除任务').click()
  await choose('orders').waitFor()
  console.log(
    'OK: preview-only, cancel, existing-table exclusion, composite keys, approval, empty target, full sync',
  )
  await page.getByLabel('任务名称').fill('订单与客户增量同步')
  await button('增量同步').click()
  await page.getByLabel('选择 orders', { exact: true }).check()
  await page.getByLabel('选择 customers', { exact: true }).check()
  assert.equal(await page.getByLabel('orders 增量游标').inputValue(), 'id')
  await page.getByRole('combobox', { name: '执行计划' }).selectOption('interval')
  await page.getByLabel('间隔分钟数').fill('1')
  await shot('config')
  await page.setViewportSize({ width: 390, height: 844 })
  await shot('mobile')
  await page.setViewportSize({ width: 1440, height: 900 })
  await button('创建任务').click()
  await page.getByText('待执行', { exact: true }).waitFor()
  await confirm('立即执行')
  await page.getByText('成功', { exact: true }).first().waitFor()
  await page.getByText('上次处理 377 行', { exact: true }).waitFor()
  await button('任务详情').click()
  await page.getByText('orders · id = 10360', { exact: true }).waitFor()
  await confirm('启用定时')
  await button('暂停定时').waitFor()
  await shot('jobs')
  await page.getByTitle('预览目标表 orders').click()
  await page.getByText('共 100 行', { exact: true }).waitFor()
  await page.goto('about:blank')
  console.log(
    'Confirmed multi-table copy, preview and schedule. Waiting for the real one-minute trigger with the page closed.',
  )
  const deadline = Date.now() + 70000
  let data
  do {
    await new Promise((r) => setTimeout(r, 1200))
    data = JSON.parse(await readFile(path, 'utf8'))
  } while ((data[0].runs.length < 2 || data[0].runs[0].status === 'running') && Date.now() < deadline)
  assert.equal(data[0].runs[0].trigger, 'scheduled')
  assert.equal(data[0].runs[0].status, 'success')
  assert.equal(data[0].runs[0].rows, 0)
  await open()
  await button('暂停定时').click()
  await button('确认暂停定时').click()
  await page.getByTitle('编辑名称与计划').click()
  await page.getByRole('combobox', { name: '执行计划' }).selectOption('daily')
  await page.getByLabel('每天执行时间').fill('02:15')
  await button('保存修改').click()
  await page.getByText(/每天 02:15/).waitFor()
  await page.getByTitle('删除任务').click()
  await button('确认删除任务').click()
  await page.getByLabel('源库').selectOption('ops_demo')
  await page.getByLabel('选择 request_logs', { exact: true }).check()
  await page.getByLabel('任务名称').fill('日志全量')
  await button('创建任务').click()
  await confirm('立即执行')
  await page.getByText('上次处理 600 行', { exact: true }).waitFor()
  assert.deepEqual(errors, [])
  console.log('OK: real background schedule, pause, edit, daily time, delete, switch databases, full copy')
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
  await rm(dir, { recursive: true, force: true })
}
