import { adminEnv, authenticate } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { chromium } from 'playwright-core'

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-performance-'))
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
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const desktop = { width: 1440, height: 930 }
  const errors = []
  const context = await browser.newContext({ viewport: desktop })
  const headers = await authenticate(context, origin)
  const open = async () => {
    const p = await context.newPage()
    p.setDefaultTimeout(8000)
    p.on('pageerror', (err) => errors.push(err.message))
    await p.goto(origin + '/#live')
    return p
  }
  const path = origin + '/api/performance/shop_demo'
  const history = async () => {
    const res = await context.request.get(path + '?range=24h', { headers })
    assert(res.ok())
    const report = await res.json()
    assert(!JSON.stringify(report).includes('fixture-private'))
    return report
  }
  const query = async () => {
    const res = await context.request.post(origin + '/api/query', {
      headers,
      data: { source: 'shop_demo', text: "SELECT 'fixture-private' AS label" },
    })
    assert(res.ok())
  }
  let page = await open()
  const btn = (name) => page.getByRole('button', { name, exact: true })
  const fits = async () =>
    assert(
      await page.evaluate(() =>
        [
          ...document.querySelectorAll('main,.page-inner,.perf-block,.perf-plan,.perf-tabs,.live-charts'),
        ].every((el) => el.scrollWidth <= el.clientWidth + 1),
      ),
    )
  await btn('历史与容量').click()
  await page.getByText(/此时段暂无记录/).waitFor()
  assert.equal((await history()).samples, 0)
  await query()
  await btn('开启记录').click()
  await btn('确认开启').click()
  await btn('停止记录').waitFor()
  await page.close()
  await sleep(2200)
  const first = await history()
  assert(first.enabled && first.samples === 1 && first.valid === 1 && first.capacity.latest > 0)
  await query()
  await sleep(5100)
  page = await open()
  await btn('历史与容量').click()
  await btn('停止记录').waitFor()
  await btn('采样一次').click()
  await page.locator('.perf-scroll code').filter({ hasText: 'SELECT' }).first().waitFor()
  await page.getByText(/至少需要 3 个有数据的小时/).waitFor()
  const next = await history()
  assert.equal(next.samples, 2)
  assert(next.top.some((row) => row.shape === 'SELECT' && row.calls >= 1))
  await btn('停止记录').click()
  await btn('开启记录').waitFor()
  assert(!(await history()).enabled)
  await btn('7 天').click()
  await page.getByText(/每 30 分钟一组/).waitFor()
  // Deterministic longer window for chart, budget and filtering controls.
  const GiB = 2 ** 30
  const points = Array.from({ length: 49 }, (_, i) => {
    const at = new Date(Date.now() - (48 - i) * 7200000).toISOString()
    const values = { latency: 1 + Math.sin(i * 0.43) * 0.5 + (i % 3) / 5, capacity: (4 + i / 12) * GiB }
    return { at, values, peaks: { ...values, latency: values.latency * 1.1 } }
  })
  const last = points.at(-1)
  await page.route('**/api/performance/shop_demo?range=30d', (r) =>
    r.fulfill({
      json: {
        enabled: false,
        busy: false,
        points,
        last,
        step: 7200,
        valid: 49,
        samples: 49,
        capacity: { hours: 49, spanHours: 96, at: last.at, latest: 8 * GiB, daily: GiB, in30Days: 38 * GiB },
        top: [
          { shape: 'SELECT', calls: 120, ms: 600 },
          { shape: 'INSERT', calls: 4, ms: 100 },
        ],
      },
    }),
  )
  await btn('30 天').click()
  await btn('峰值').click()
  await page.getByText(/每 120 分钟一组/).waitFor()
  await page.getByLabel('容量预算（GiB）').fill('12')
  await page.getByText('4 天后', { exact: true }).waitFor()
  await page.getByText(/无法推算磁盘耗尽时间/).waitFor()
  assert.equal(await page.getByText('预计达到实测上限').count(), 0)
  await page.getByLabel('区间耗时排序').selectOption('avg')
  const costs = page.locator('.perf-scroll code')
  assert.deepEqual(await costs.allTextContents(), ['INSERT', 'SELECT'])
  await fits()
  await page.screenshot({ path: 'test-results/performance.png' })
  await page.getByLabel('平均耗时下限（毫秒）').fill('10')
  assert.deepEqual(await costs.allTextContents(), ['INSERT'])
  await page.setViewportSize({ width: 390, height: 844 })
  await fits()
  await page.screenshot({ path: 'test-results/performance-mobile.png' })
  await btn('执行计划').click()
  const editor = page.getByLabel('待分析 SQL')
  await editor.fill('SELECT * FROM orders WHERE id=12345678')
  await btn('解析计划').click()
  await page.getByText('SEARCH', { exact: true }).waitFor()
  assert(!(await page.locator('.perf-scroll').innerText()).includes('12345678'))
  await fits()
  await editor.fill('DELETE FROM orders')
  await btn('解析计划').click()
  await page.getByRole('alert').waitFor()
  await page.setViewportSize(desktop)
  await btn('工作台').click()
  await btn('分析执行计划').click()
  await page.getByRole('dialog').waitFor()
  assert((await editor.inputValue()).trim().length > 0)
  await btn('解析计划').click()
  await page.locator('.perf-plan tbody tr').first().waitFor()
  // Display-only Redis history. Both limits are evaluated against the same sample.
  const cache = {
    id: 'cache_fixture',
    name: '缓存样例',
    kind: 'redis',
    database: '0',
    demo: false,
    writable: false,
  }
  const capacity = {
    hours: 48,
    spanHours: 94,
    at: last.at,
    latest: 8 * GiB,
    daily: GiB,
    in30Days: 38 * GiB,
    limit: 10 * GiB,
    resize: { at: points[0].at, before: 9 * GiB, after: 10 * GiB },
    jump: { at: points[1].at, before: GiB, after: 4 * GiB },
  }
  await page.route('**/api/sources', async (r) =>
    r.fulfill({ json: [...(await (await r.fetch()).json()), cache] }),
  )
  await page.route('**/api/live/cache_fixture', (r) =>
    r.fulfill({
      json: { ...last, history: [], issues: {}, sessions: [], locks: [], slow: [] },
    }),
  )
  await page.route('**/api/performance/cache_fixture?range=*', (r) =>
    r.fulfill({
      json: {
        enabled: false,
        busy: false,
        points,
        last,
        step: 7200,
        valid: 49,
        samples: 49,
        capacity,
        top: [],
      },
    }),
  )
  await page.goto('about:blank')
  await page.goto(origin + '/#live')
  await page.getByLabel('监控连接').selectOption(cache.id)
  await btn('历史与容量').click()
  await btn('30 天').click()
  await page.getByText(/上限由 9 GiB 调整为 10 GiB/).waitFor()
  await page.getByText(/用量突增/).waitFor()
  await page.getByLabel('容量预算（GiB）').fill('12')
  await page.getByText('4 天后', { exact: true }).waitFor()
  await page.getByText('2 天后', { exact: true }).waitFor()
  await page.getByLabel('容量预算（GiB）').fill('8')
  await page.getByText('已达到', { exact: true }).waitFor()
  await page.setViewportSize({ width: 390, height: 844 })
  await fits()
  capacity.limit = 0
  delete capacity.resize
  await page.getByTitle('刷新历史').click()
  await page.getByText(/实例未设置内存上限/).waitFor()
  assert.equal(await page.getByText('2 天后', { exact: true }).count(), 0)
  assert.deepEqual(errors, [])
  console.log('OK: background history, interval costs, capacity, mobile, read-only plans and editor')
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
  await rm(dir, { recursive: true, force: true })
}
