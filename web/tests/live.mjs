import { adminEnv, authenticate } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-live-'))
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
  stdio: ['ignore', 'pipe', 'inherit'],
  env: adminEnv,
})

function postgresFixture(restricted) {
  const now = Date.now()
  const history = Array.from({ length: 61 }, (_, i) => ({
    at: new Date(now - 5000 * (60 - i)).toISOString(),
    values: {
      latency: 1.5 + Math.cos(i / 3),
      connections: 42 + Math.round(5 * Math.sin(i / 3)),
      maxConnections: 100,
      active: 2 + (i % 4),
      tps: 22 + Math.round(9 * Math.sin(i / 4)),
      waiting: i > 52 ? 2 : 0,
      slowActive: i > 52 ? 2 : 0,
      cacheHit: 98.5 + Math.cos(i / 8),
    },
  }))
  const { at, values } = history.at(-1)
  if (restricted) {
    const values = { latency: 2, maxConnections: 100 }
    return {
      at,
      values,
      history: [{ at, values }],
      sessions: [],
      locks: [],
      slow: [],
      issues: {
        sessions: '监控账号需要 pg_read_all_stats 权限',
        locks: '锁等待未采集，请检查统计权限',
        slow: '未安装 pg_stat_statements，无法获取累计耗时排行。',
      },
    }
  }
  // Like the server response, these fixtures contain shapes only, never literal values.
  return {
    at,
    values,
    history,
    issues: {},
    sessions: [
      {
        id: '11',
        state: 'idle in transaction',
        wait: 'ClientRead',
        seconds: 80,
        sql: 'UPDATE stock SET quantity = ? WHERE id = ?',
      },
      {
        id: '22',
        state: 'active',
        wait: 'Lock / transactionid',
        seconds: 47,
        sql: 'UPDATE prices SET amount = ? WHERE id = ?',
      },
      {
        id: '33',
        state: 'active',
        wait: 'Lock / transactionid',
        seconds: 13,
        sql: 'UPDATE shipments SET status = ? WHERE id = ?',
      },
    ],
    locks: [
      { waiting: '33', blocking: '22', seconds: 12, resource: 'transactionid' },
      { waiting: '22', blocking: '11', seconds: 42, resource: 'transactionid' },
    ],
    slow: [
      { sql: 'SELECT city FROM customers WHERE id = ?', calls: 9, avgMs: 850, maxMs: 1600, totalMs: 7650 },
      {
        sql: 'SELECT status FROM orders WHERE amount > ?',
        calls: 40,
        avgMs: 540,
        maxMs: 1840,
        totalMs: 21600,
      },
      {
        sql: 'SELECT sku FROM inventory WHERE quantity < ?',
        calls: 120,
        avgMs: 35,
        maxMs: 270,
        totalMs: 4200,
      },
    ],
  }
}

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
  const desktop = { width: 1440, height: 1060 }
  const mobile = { width: 390, height: 844 }
  const page = await browser.newPage({ viewport: desktop })
  const headers = await authenticate(page.context(), origin)
  page.setDefaultTimeout(10000)
  const errors = []
  const fixture = {
    id: 'live_fixture',
    name: '订单库 · 模拟',
    kind: 'postgres',
    database: 'orders',
    writable: false,
    demo: false,
    tls: true,
  }
  const endpoint = (id) => origin + '/api/live/' + id
  let restricted = false
  let shopRequests = 0
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('response', (r) => {
    if (r.status() >= 400) errors.push([r.status(), new URL(r.url()).pathname])
  })
  await page.route('**/*', async (route) => {
    const req = route.request()
    const url = new URL(req.url())
    if (url.origin !== origin) {
      errors.push('unexpected nonlocal request')
      return route.abort()
    }
    if (req.method() === 'GET') {
      if (url.pathname === '/api/sources') {
        const response = await route.fetch()
        return route.fulfill({ json: [...(await response.json()), fixture] })
      }
      if (req.url() === endpoint(fixture.id)) return route.fulfill({ json: postgresFixture(restricted) })
      if (req.url() === endpoint('shop_demo')) shopRequests++
    }
    if (url.pathname.includes(fixture.id)) {
      errors.push('unexpected request for display-only fixture')
      return route.abort()
    }
    return route.continue()
  })

  const button = (name) => page.getByRole('button', { name, exact: true })
  const label = (name) => page.getByLabel(name, { exact: true })
  const source = label('监控连接')
  const interval = label('刷新间隔')
  const panel = page.locator('.live-page')
  const details = panel.locator('.live-details')
  const shot = async (name) => {
    await page.screenshot({ path: 'test-results/live-' + name + '.png', animations: 'disabled' })
    assert(
      await panel.evaluate(
        (node) =>
          document.documentElement.scrollWidth <= window.innerWidth &&
          node.scrollWidth <= node.clientWidth + 1,
      ),
      name + ' overflow',
    )
  }
  const watch = (id) => page.waitForResponse(endpoint(id), { timeout: 13000 }).then((r) => r.json())
  const [first] = await Promise.all([watch('shop_demo'), page.goto(origin + '/#live')])
  await panel.getByRole('heading', { name: '实时监控', exact: true }).waitFor()
  await panel.getByRole('img', { name: '请求速率趋势，0 个有效采样点' }).waitFor()
  assert.equal(await panel.locator('.live-trend').count(), 2)
  assert.equal(await label('左侧趋势指标').inputValue(), 'latency')
  assert.equal(await label('右侧趋势指标').inputValue(), 'qps')
  assert.equal(await source.inputValue(), 'shop_demo')
  assert.equal(await interval.inputValue(), '5')
  assert.equal(first.history.length, 1)
  assert.equal(first.values.qps, undefined)
  assert(first.values.latency >= 0)
  const secondSample = watch('shop_demo')
  // Make the next rate non-zero with real read-only work on the local in-memory database.
  const query = await page.request.post(origin + '/api/query', {
    headers,
    data: { source: 'shop_demo', text: "SELECT 'private-live-test' AS tag" },
  })
  assert(query.ok())
  const second = await secondSample
  assert(Date.parse(second.at) - Date.parse(first.at) >= 4000, 'real five-second refresh')
  assert(
    second.history.length >= 2 && second.values.qps > 0 && second.values.completed > first.values.completed,
  )
  assert(second.slow.some((s) => s.sql === 'SELECT' && s.calls > 0))
  assert(!JSON.stringify(second).includes('private-live-test'))
  await panel.getByRole('img', { name: '探测延迟趋势，2 个有效采样点' }).waitFor()
  await panel.getByRole('img', { name: '请求速率趋势，1 个有效采样点' }).waitFor()
  await button('暂停刷新').click()
  await button('恢复刷新').waitFor()
  const [download] = await Promise.all([page.waitForEvent('download'), button('导出快照').click()])
  const text = await readFile(await download.path(), 'utf8')
  assert.equal(JSON.parse(text).kind, 'sqlite')
  assert.equal(JSON.parse(text).history.length, 2)
  assert(!text.includes('private-live-test'))
  assert(!text.includes('Counters'))
  const paused = shopRequests
  await page.waitForTimeout(5400)
  assert.equal(shopRequests, paused, 'sampling continued while paused')
  await label('右侧趋势指标').selectOption('completed')
  await panel.getByRole('img', { name: '工作台请求趋势，2 个有效采样点' }).waitFor()
  await Promise.all([watch('shop_demo'), button('恢复刷新').click()])
  await button('暂停刷新').waitFor()
  await interval.selectOption('10')
  assert.equal(await interval.inputValue(), '10')
  const [other] = await Promise.all([watch('ops_demo'), source.selectOption('ops_demo')])
  assert.equal(other.history.length, 1)
  assert.equal(other.values.completed, 0)
  assert.equal(other.values.qps, undefined)
  console.log('OK: real SQLite trend and QPS, pause/resume, refresh interval and per-source history')

  await Promise.all([watch(fixture.id), source.selectOption(fixture.id)])
  await button('会话列表').click()
  await details
    .getByText(/shipments/)
    .first()
    .waitFor()
  await shot('overview')
  await button('1 分钟').click()
  await panel.getByText('13 个采样点', { exact: true }).waitFor()
  await button('5 分钟').click()
  const filter = details.getByPlaceholder('筛选会话或 SQL')
  await filter.fill('shipments')
  assert.match(await details.innerText(), /shipments/)
  assert.doesNotMatch(await details.innerText(), /prices|stock/)
  await filter.fill('')
  await details.locator('.live-sessions .live-link').first().click()
  assert.equal(await filter.inputValue(), '#22')
  const chain = details.locator('.live-chain')
  await chain.first().waitFor()
  assert.match((await chain.allTextContents()).join(' '), /#11[\s\S]*#22[\s\S]*#33/)
  await button('#11').click()
  assert.equal(await filter.inputValue(), '#11')
  assert.match(await details.innerText(), /stock/)
  assert.doesNotMatch(await details.innerText(), /prices|shipments/)
  await button('锁阻塞链').click()
  await shot('locks')
  await page.setViewportSize(mobile)
  await chain.first().scrollIntoViewIfNeeded()
  await shot('locks-mobile')
  await page.setViewportSize(desktop)
  await button('慢 SQL').click()
  const order = label('耗时排序')
  for (const [mode, firstName] of [
    ['avgMs', 'customers'],
    ['totalMs', 'orders'],
    ['maxMs', 'orders'],
    ['calls', 'inventory'],
  ]) {
    await order.selectOption(mode)
    const text = await details.innerText()
    assert.match(text, /WHERE id = \?/)
    assert.deepEqual(text.match(/FROM (customers|orders|inventory)\b/g)?.[0], 'FROM ' + firstName)
  }
  await order.selectOption('avgMs')
  await label('平均耗时下限').selectOption('1000')
  await details.getByText('没有匹配的耗时记录').waitFor()
  await label('平均耗时下限').selectOption('0')
  await shot('slow')
  await page.setViewportSize(mobile)
  await order.scrollIntoViewIfNeeded()
  await shot('slow-mobile')
  assert(
    await details
      .locator('.live-overflow')
      .evaluateAll((tables) => tables.length > 0 && tables.every((t) => t.scrollWidth <= t.clientWidth + 1)),
  )
  restricted = true
  await Promise.all([watch(fixture.id), button('立即刷新').click()])
  await panel
    .getByText(/未安装 pg_stat_statements/)
    .first()
    .waitFor()
  assert.doesNotMatch(await details.innerText(), /FROM (customers|orders|inventory)/)
  await button('会话列表').click()
  await panel
    .getByText(/pg_read_all_stats/)
    .first()
    .waitFor()
  assert.doesNotMatch(await details.innerText(), /shipments|prices|stock/)
  await button('数据源').click()
  const record = page.locator('.source-record').filter({ hasText: 'ops_demo' })
  await Promise.all([
    watch('ops_demo'),
    record.getByRole('button', { name: '实时监控', exact: true }).click(),
  ])
  assert.equal(await source.inputValue(), 'ops_demo')
  assert.deepEqual(errors, [])
  console.log(
    'OK: PostgreSQL display fixtures for filtering, lock chains, masked SQL, four ranking modes, missing permissions, desktop and mobile',
  )
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
  await rm(dir, { recursive: true, force: true })
}
