import { adminEnv, authenticate } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-inspect-'))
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
  await authenticate(page.context(), origin)
  page.setDefaultTimeout(8000)
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('response', (r) => {
    if (!r.ok()) errors.push(r.status())
  })
  const button = (name) => page.getByRole('button', { name, exact: true })
  const label = (name) => page.getByLabel(name, { exact: true })
  const shot = async (name) => {
    await page.screenshot({ path: 'test-results/inspection-' + name + '.png', animations: 'disabled' })
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth))
  }
  await page.goto(origin + '/#inspection')
  await label('巡检连接').waitFor()
  await label('巡检连接').selectOption('shop_demo')
  await button('立即巡检').click()
  await page.getByText('存储完整性', { exact: true }).waitFor()
  await page.getByText('通过', { exact: true }).waitFor()
  assert.equal(await page.locator('.inspection-grid > div:not(.inspect-labels)').count(), 6)
  await page.locator('.inspect-grade').waitFor()
  assert(await page.getByRole('checkbox', { name: /钉钉巡检日报/ }).isDisabled())
  await label('每日巡检时间').fill('03:15')
  await button('启用每日巡检').click()
  await button('暂停每日巡检').waitFor()
  await shot('report')
  await button('参考').click()
  assert.equal(await page.locator('.inspection-grid > div:not(.inspect-labels)').count(), 2)
  const [download] = await Promise.all([page.waitForEvent('download'), button('导出报告').click()])
  const text = await readFile(await download.path(), 'utf8')
  assert.match(text, /健康分 100\/100/)
  assert.match(text, /存储完整性/)
  assert.match(text, /数据库大小/)
  assert.doesNotMatch(text, /SELECT|DROP TABLE|127\.0\.0\.1/)
  await page.reload()
  await button('暂停每日巡检').waitFor()
  assert.equal(await label('每日巡检时间').inputValue(), '03:15')
  await page.setViewportSize({ width: 390, height: 844 })
  await shot('mobile')
  await button('暂停每日巡检').click()
  await button('启用每日巡检').waitFor()
  await label('巡检连接').selectOption('ops_demo')
  await page.getByText('尚无巡检报告', { exact: true }).waitFor()
  await button('立即巡检').click()
  await page.getByText('存储完整性', { exact: true }).waitFor()
  assert.deepEqual(errors, [])
  console.log('OK: read-only SQLite inspection, filtering, export, per-source history, schedule and pause')
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
  await rm(dir, { recursive: true, force: true })
}
