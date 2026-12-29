import { adminEnv, authenticate } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

const pool = {
  name: '合成实例',
  kind: 'postgres',
  role: 'main',
  supported: true,
  open: 10,
  inUse: 8,
  idle: 2,
  limit: 10,
  base: 0,
  waitCount: 13,
  waitMs: 1350,
  closed: 12,
  pressure: true,
  pressureSeconds: 65,
  sustained: true,
}
const sample = {
  sampledAt: new Date().toISOString(),
  pools: [
    pool,
    { ...pool, role: 'writer', limit: 0, pressure: false, pressureSeconds: 0, sustained: false },
    { ...pool, kind: 'redis', name: '缓存', limit: 0, base: 6, pressureSeconds: 5, sustained: false },
    { ...pool, kind: 'kafka', name: '消息'.repeat(40), supported: false },
  ],
}

async function exercise(page, origin) {
  const errors = []
  page.on('pageerror', (error) => errors.push(error.message))
  const headers = await authenticate(page.context(), origin)
  const raw = await page.request.get(origin + '/api/platform/pools', { headers })
  assert.equal(raw.status(), 200)
  const { pools } = await raw.json()
  assert.equal(pools.length, 4)
  assert(pools.every((p) => p.supported && p.kind === 'sqlite' && p.limit === 1))
  assert.equal(pools.filter((p) => p.role === 'writer' && p.name === 'sync_demo').length, 1)
  await page.clock.install()
  const requests = []
  let result = { json: sample }
  await page.route('**/api/platform/pools', async (route) => {
    const request = route.request()
    requests.push(request.method())
    assert(request.headers()['x-datadeck-session'] === headers['X-DataDeck-Session'])
    await route.fulfill(result)
  })
  const panel = page.locator('.connection-pools')
  const toggle = panel.locator('summary')
  const rows = panel.getByRole('listitem')
  const visible = async (hidden) =>
    page.evaluate((hidden) => {
      Object.defineProperty(document, 'hidden', { value: hidden, configurable: true })
      document.dispatchEvent(new Event('visibilitychange'))
    }, hidden)
  const tick = () => page.clock.fastForward(5000)
  await page.goto(origin + '/#overview')
  await toggle.getByText('连接池', { exact: true }).waitFor()
  await tick()
  assert.equal(requests.length, 0)
  await toggle.click()
  await rows.nth(0).getByText('持续高占用 · 65 秒').waitFor()
  assert.equal(requests.length, 1)
  assert.equal(await rows.count(), 4)
  const primary = await rows.nth(0).innerText()
  for (const part of [
    'PostgreSQL · 主池',
    '在用 8',
    '已打开 10 · 空闲 2',
    '上限 10',
    '占用 80%',
    '累计等待 13 次',
    '共 1.35 s',
    '累计回收 12',
  ])
    assert(primary.includes(part))
  await rows.nth(1).getByText('PostgreSQL · 写入池').waitFor()
  await rows.nth(1).getByText('无占用率参考值').waitFor()
  await rows.nth(2).getByText('基准 6').waitFor()
  await rows.nth(2).getByText('无硬上限').waitFor()
  await rows.nth(2).getByText('占用 133.3%').waitFor()
  await rows.nth(2).getByText('高占用 · 5 秒').waitFor()
  await rows.nth(3).getByText('此驱动暂不提供连接池统计').waitFor()
  assert.doesNotMatch(await rows.nth(3).innerText(), /累计|在用/)
  for (const width of [1366, 390]) {
    await page.setViewportSize({ width, height: 844 })
    assert(
      await panel.evaluate(
        (el) => el.scrollWidth <= el.clientWidth && el.getBoundingClientRect().right <= window.innerWidth,
      ),
    )
  }
  result = { status: 503, json: { error: 'synthetic failure' } }
  await tick()
  await panel.getByText(/读取失败/).waitFor()
  assert.equal(await rows.count(), 0)
  result = { json: { ...sample, pools: [] } }
  await tick()
  await panel.getByText('暂无连接池样本').waitFor()
  assert.equal(requests.length, 3)
  await visible(true)
  await tick()
  assert.equal(requests.length, 3)
  result = { json: sample }
  await visible(false)
  await rows.first().waitFor()
  assert.equal(requests.length, 4)
  await toggle.click()
  await rows.first().waitFor({ state: 'detached' })
  await tick()
  assert.deepEqual(requests, ['GET', 'GET', 'GET', 'GET'])
  assert.deepEqual(errors, [])
}

const browser = await chromium.launch({
  headless: true,
  executablePath:
    process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
})
const dir = await mkdtemp(join(tmpdir(), 'dd-pools-'))
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
  stdio: ['ignore', 'pipe', 'inherit'],
  env: adminEnv,
})
try {
  const origin = String(
    (await once(service.stdout, 'data', { signal: AbortSignal.timeout(15000) }))[0],
  ).match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  const page = await browser.newPage({ viewport: { width: 1366, height: 900 } })
  page.setDefaultTimeout(8000)
  await exercise(page, origin)
  console.log('OK: connection pool metrics, stale data, visibility, polling and responsive layout')
} finally {
  await browser.close()
  if (service.exitCode === null && service.signalCode === null) {
    const exit = once(service, 'exit')
    service.kill('SIGINT')
    await exit
  }
  await rm(dir, { recursive: true, force: true })
}
