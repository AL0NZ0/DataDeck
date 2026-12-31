import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { chromium } from 'playwright-core'
import { adminEnv, authenticate } from './admin.mjs'

const dir = await mkdtemp(join(tmpdir(), 'dd-polling-'))
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
  stdio: ['ignore', 'pipe', 'inherit'],
  env: adminEnv,
})
let browser
try {
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  browser = await chromium.launch({
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const page = await browser.newPage({ viewport: { width: 1366, height: 900 } })
  const headers = await authenticate(page.context(), origin)
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  page.setDefaultTimeout(10000)
  await page.clock.install()
  const hidden = (value) =>
    page.evaluate((value) => {
      Object.defineProperty(document, 'hidden', { value, configurable: true })
      document.dispatchEvent(new Event('visibilitychange'))
    }, value)
  const button = (name) => page.getByRole('button', { name, exact: true })
  const time = page.locator('time[title="服务端时间"]')
  const stamp = (n) => '2026-01-02T08:00:0' + n + 'Z'
  const updated = (n) =>
    page
      .locator('time[datetime="' + stamp(n) + '"]')
      .filter({ hasText: '自动刷新' })
      .waitFor()
  const paths = ['sync', 'backups', 'alerts']
  const get = async (path) => {
    const r = await page.request.get(origin + '/api/' + path, { headers })
    assert(r.ok())
    return r.json()
  }
  const counts = { sync: 0, backups: 0, alerts: 0 }
  const delayed = Promise.withResolvers()
  const captured = Promise.withResolvers()
  const alerts = Promise.withResolvers()
  for (const path of paths) {
    await page.route(origin + '/api/' + path, async (route) => {
      assert.equal(route.request().method(), 'GET')
      const n = ++counts[path]
      const json = { ...(await get(path)), serverTime: stamp(n) }
      if (path === 'sync' && n === 1) await sleep(4500)
      if (path === 'backups') {
        if (n === 2) {
          captured.resolve()
          await delayed.promise
        }
        if (n === 4 || n === 5) return route.fulfill({ status: 503, json: { error: '模拟失败 ' + n } })
      }
      if (path === 'alerts' && n >= 2) await alerts.promise
      await route.fulfill({ json })
    })
  }
  await page.addInitScript(() => {
    const fetch = window.fetch
    window.fetch = (url, options) => {
      if (url === '/api/alerts') window.pollSignal = options.signal
      return fetch(url, options)
    }
  })
  // The former fixed interval started a second GET before this first reply,
  // then discarded every response that arrived after the next tick.
  await page.goto(origin + '/#sync')
  await page.getByText('正在加载任务').waitFor()
  await page.getByRole('heading', { name: '新建同步任务' }).waitFor()
  await updated(1)
  assert.equal(counts.sync, 1)

  await button('备份恢复').click()
  await updated(1)
  const toggle = page.getByRole('switch', { name: '高风险操作前备份' })
  const refresh = page.getByTitle('刷新备份')
  await toggle.waitFor()
  await refresh.click()
  await Promise.race([
    captured.promise,
    once(AbortSignal.timeout(10000), 'abort').then(() => assert.fail('backup snapshot not captured')),
  ])
  // A real write to the temporary service after the delayed read's snapshot
  // must force a new read, even if the user also clicks refresh repeatedly.
  await toggle.click()
  await page.getByText('已开启保护备份').waitFor()
  await refresh.click()
  await refresh.click()
  await page.clock.fastForward(5500)
  assert.equal(counts.backups, 2)
  delayed.resolve()
  await updated(3)
  assert(await toggle.isChecked())
  assert.equal(counts.backups, 3)

  await refresh.click()
  await page.getByText(/模拟失败 4/).waitFor()
  assert.match(await time.innerText(), /数据已过期.*08:00:03/)
  assert(await toggle.isChecked())
  await page.clock.fastForward(5300)
  assert.equal(counts.backups, 4)
  await page.clock.fastForward(3000)
  await page.getByText(/模拟失败 5/).waitFor()
  await page.clock.fastForward(10500)
  assert.equal(counts.backups, 5)
  await button('重试').click()
  await updated(6)
  assert.equal(await page.getByRole('alert').count(), 0)
  await hidden(true)
  await page.clock.fastForward(20000)
  assert.equal(counts.backups, 6)
  await hidden(false)
  await updated(7)

  await button('告警中心').click()
  await updated(1)
  const next = page.waitForRequest(origin + '/api/alerts')
  await page.clock.fastForward(4200)
  await next
  // User clicks must not invalidate an already active read or keep it alive forever.
  await page.getByTitle('刷新告警').click()
  await page.getByTitle('刷新告警').click()
  await page.clock.fastForward(12500)
  await time.filter({ hasText: '数据已过期' }).waitFor()
  assert.equal(counts.alerts, 2)
  await page.clock.fastForward(18000)
  await page.getByText(/刷新超时/).waitFor()
  const retry = page.waitForRequest(origin + '/api/alerts')
  await button('重试').click()
  await retry
  assert.equal(await page.evaluate(() => window.pollSignal.aborted), false)
  await button('工作台').click()
  await page.waitForFunction(() => window.pollSignal.aborted)
  alerts.resolve()
  await page.clock.fastForward(35000)
  assert.deepEqual(counts, { sync: 1, backups: 7, alerts: 3 })
  assert.deepEqual(errors, [])
  console.log(
    'OK: 4.5s sync, queued refresh after mutation, backoff, stale snapshots, visibility, timeout and unmount',
  )
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const stopped = once(service, 'exit')
    service.kill('SIGINT')
    await stopped
  }
  await rm(dir, { recursive: true, force: true })
}
