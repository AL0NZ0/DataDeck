import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'
import { adminEnv, authenticate } from './admin.mjs'

const dir = await mkdtemp(join(tmpdir(), 'dd-schedules-'))
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
  stdio: ['ignore', 'pipe', 'inherit'],
  env: { ...adminEnv, TZ: 'UTC' },
})
let browser
try {
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(45000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const page = await browser.newPage({ viewport: { width: 1366, height: 900 } })
  page.setDefaultTimeout(8000)
  const headers = await authenticate(page.context(), origin)
  const errors = []
  page.on('pageerror', (err) => errors.push(err.message))
  const button = (name) => page.getByRole('button', { name, exact: true })
  const tasks = page.getByRole('region', { name: '计划任务' })
  const rows = tasks.getByRole('article')
  const fit = async () =>
    assert(
      await page.evaluate(() =>
        [
          ...document.querySelectorAll(
            'html,.schedule-center,.schedule-center .page-inner,.schedule-row,.forecast-panel,.forecast-slots,.forecast-slots button',
          ),
        ].every((node) => node.scrollWidth <= node.clientWidth + 1),
      ),
    )
  const requests = []
  page.on('request', (req) => requests.push([req.method(), new URL(req.url()).pathname]))
  await page.goto(origin + '/#schedules')
  await page.getByText('暂无定时任务或预约工单').waitFor()
  const post = async (path, data, status = 200) => {
    const res = await page.request.post(origin + '/api/' + path, { headers, data })
    assert.equal(res.status(), status, path)
    return res
  }
  // Only the disposable SQLite demo sources are used. No dispatch is due.
  const at = new Date(Date.now() + 12 * 3600000).toISOString().slice(11, 16)
  const source = 'ops_demo'
  const schedule = { type: 'daily', at }
  await post('inspection/' + source + '/schedule', { enabled: true, at })
  await post('backups/plans', { source, scope: 'all', at, keep: 2 }, 201)
  const sync = await (
    await post('sync', {
      name: '定时同步样例',
      mode: 'full',
      source: 'shop_demo',
      target: 'sync_demo',
      tables: [{ namespace: '', name: 'products' }],
      schedule,
    })
  ).json()
  const auto = await (
    await post('automation', {
      name: '统计检查',
      kind: 'sql',
      source,
      schedule,
      sql: 'SELECT 1',
      measure: 'rows',
      op: '>',
      limit: 1,
    })
  ).json()
  await post('automation/' + auto + '/enable', {})
  const snapshot = async () => (await page.request.get(origin + '/api/schedules', { headers })).json()
  const before = await snapshot()
  assert.equal(before.tasks.length, 4)
  assert.equal(before.tasks.filter((t) => t.conflict).length, 3)
  assert(!JSON.stringify(before).includes('SELECT'))
  assert.equal(before.hours.length, 25)
  assert.equal(Date.parse(before.hours.at(-1)) - Date.parse(before.hours[0]), 86400000)
  assert.equal(before.tasks.filter((t) => t.forecast?.overlaps).length, 3)
  for (const t of before.tasks.filter((t) => t.forecast)) {
    assert.equal(
      t.forecast.starts.reduce((a, b) => a + b),
      1,
    )
    assert.equal(t.forecast.samples, 0)
  }
  const backup = before.tasks.find((t) => t.kind === 'backup').id
  await button('刷新调度').click()
  await button('3 项可能冲突').waitFor()
  assert.equal(await rows.count(), 4)
  assert(await rows.filter({ hasText: '定时同步样例' }).getByText('已暂停').isVisible())
  await fit()
  await page.setViewportSize({ width: 390, height: 844 })
  await fit()
  const forecast = page.getByRole('region', { name: '未来 24 小时预测' })
  assert.equal(await forecast.locator('.forecast-slots button').count(), 24)
  await forecast.getByText('估算依据').click()
  await forecast.getByText(/最近最多 10 次有效耗时/).waitFor()
  await forecast.getByText('估算依据').click()
  const bucket = forecast.getByRole('button', { name: /启动 3 次，重叠 3 项/ })
  assert(await bucket.locator('i').evaluate((bar) => bar.getBoundingClientRect().height > 0))
  await bucket.click()
  assert.equal(await bucket.getAttribute('aria-pressed'), 'true')
  assert.equal(await rows.count(), 3)
  assert.equal(await rows.getByText(/预计重叠 ·/).count(), 3)
  await page.getByLabel('调度状态').selectOption('overlap')
  assert.equal(await rows.count(), 3)
  await fit()
  await button('全部时段').click()
  await button('清除筛选').click()
  await button('3 项可能冲突').click()
  assert.equal(await rows.count(), 3)
  await page.getByLabel('调度类型').selectOption('automation')
  assert.equal(await rows.count(), 1)
  await page.getByLabel('搜索任务、连接或 ID').fill('missing')
  await tasks.getByText('没有匹配的调度').waitFor()
  await button('清除筛选').click()
  assert.equal(await rows.count(), 4)
  assert(
    requests.every(
      ([method, path]) => method === 'GET' && !path.endsWith('/schema') && !path.startsWith('/api/live/'),
    ),
  )
  // Exercise a synthetic order link without creating or scheduling a write.
  let fail = true
  await page.route('**/api/schedules', async (route) => {
    if (fail) return route.fulfill({ status: 503, json: { error: 'fixture-private' } })
    const response = await route.fetch()
    const json = await response.json()
    json.tasks.push({
      id: 'order-fixture',
      kind: 'changes',
      name: '预约工单',
      sourceName: '合成数据',
      status: 'enabled',
      schedule: { type: 'once' },
      next: before.tasks[0].next,
    })
    return route.fulfill({ json })
  })
  await button('刷新调度').click()
  await page.getByRole('alert').waitFor()
  assert.equal(await rows.count(), 0)
  assert(!(await page.locator('.schedule-center').innerText()).includes('fixture-private'))
  fail = false
  await button('刷新调度').click()
  for (const [kind, id, label] of [
    ['inspection', source, '巡检连接'],
    ['backup', backup, '搜索连接、表名或 ID'],
    ['automation', auto, '搜索任务、连接或 ID'],
    ['sync', sync.id, '搜索任务名、ID 或连接名'],
    ['changes', 'order-fixture', '搜索工单、表名或申请人'],
  ]) {
    await rows
      .filter({ has: page.locator('.schedule-identity small', { hasText: id }) })
      .getByRole('button', { name: '查看原任务' })
      .click()
    await page.waitForURL(origin + '/#' + kind)
    assert.equal(await page.getByLabel(label).inputValue(), id)
    await button('调度总览').click()
  }
  await button('3 项可能冲突').waitFor()
  // Rolling windows can move a short overlap between adjacent hour slots.
  const plans = (view) => view.tasks.map(({ forecast, ...task }) => task)
  assert.deepEqual(plans(await snapshot()), plans(before))
  assert.deepEqual(errors, [])
  console.log(
    'OK: read-only schedule overview, 24h forecast, conflicts, filters, five scoped jumps and mobile layout',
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
