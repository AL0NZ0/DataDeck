import { adminEnv, authenticate } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-auto-'))
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
  stdio: ['ignore', 'pipe', 'inherit'],
  cwd: process.cwd(),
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
  const page = await browser.newPage({ viewport: { width: 1440, height: 960 } })
  const headers = await authenticate(page.context(), origin)
  page.setDefaultTimeout(8000)
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('response', (r) => {
    if (!r.ok()) errors.push(r.status())
  })
  const button = (name) => page.getByRole('button', { name, exact: true })
  const label = (name) => page.getByLabel(name, { exact: true })
  const shot = async (name) => {
    await page.screenshot({ path: 'test-results/automation-' + name + '.png', animations: 'disabled' })
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth))
  }
  await page.goto(origin + '/#automation')
  const create = (name) => page.locator('.auto-create button').filter({ hasText: name }).click()
  const job = (name) => page.locator('.auto-job').filter({ hasText: name })
  await create('定时 SQL')
  await label('任务名称').fill('订单数量下限')
  await page.getByRole('combobox', { name: '任务连接' }).selectOption('shop_demo')
  await label('只读 SQL').fill('SELECT COUNT(*) FROM orders')
  await page.getByRole('combobox', { name: '检查结果' }).selectOption('scalar')
  await page.getByRole('combobox', { name: '异常条件' }).selectOption('<')
  await label('异常阈值').fill('100')
  await label('间隔分钟数').fill('1')
  await button('保存任务').click()
  await button('立即执行').click()
  await page
    .getByText(/单值 360/)
    .first()
    .waitFor()
  await button('编辑').click()
  assert.equal(
    await page.getByRole('textbox', { name: '只读 SQL' }).inputValue(),
    'SELECT COUNT(*) FROM orders',
  )
  await button('保存任务').click()
  await page.getByText('暂无执行记录').waitFor()
  await button('启用计划').click()
  await button('暂停计划').waitFor()
  await create('一致性校验')
  await label('任务名称').fill('商品库日终核对')
  await page.getByRole('combobox', { name: '调度方式' }).selectOption('daily')
  await label('执行时间').fill('02:20')
  await page.getByLabel(/products/).check()
  await button('保存任务').click()
  const check = job('商品库日终核对')
  await check.getByText('立即执行').click()
  await check
    .getByText(/1 张有差异/)
    .first()
    .waitFor()
  assert.deepEqual(await check.locator('tbody td').allTextContents(), [
    'products',
    '异常',
    '12',
    '12',
    '1',
    '1',
    '1',
  ])
  await shot('desktop')
  await page.setViewportSize({ width: 390, height: 844 })
  await shot('mobile')
  await create('复制监控')
  await page.getByText(/请先在数据源中连接/).waitFor()
  assert(await button('保存任务').isDisabled())
  await button('取消').click()
  await check.getByTitle('删除任务').click()
  await button('确认删除').click()
  await check.waitFor({ state: 'detached' })
  assert.deepEqual(errors, [])
  const [cookie] = await page.context().cookies(origin + '/api/')
  headers.Cookie = cookie.name + '=' + cookie.value
  await page.close()
  const deadline = Date.now() + 72000
  let run
  do {
    await new Promise((resolve) => setTimeout(resolve, 1500))
    const res = await fetch(origin + '/api/automation', { headers })
    assert.equal(res.status, 200)
    const data = await res.json()
    assert.equal(data.jobs.length, 1)
    assert.equal(data.jobs[0].sql, undefined)
    run = data.jobs[0].runs[0]
  } while (!run && Date.now() < deadline)
  assert.equal(run?.trigger, 'scheduled')
  assert.equal(run.status, 'ok')
  console.log('OK: SQL, interval after closing page, daily comparison, history, delete, mobile')
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
  await rm(dir, { recursive: true, force: true })
}
