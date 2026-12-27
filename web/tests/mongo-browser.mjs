import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'
import { adminEnv, authenticate } from './admin.mjs'

const dir = await mkdtemp(join(tmpdir(), 'datadeck-mongo-browser-'))
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'sync.json')], {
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
  const page = await browser.newPage({ viewport: { width: 1440, height: 970 } })
  await authenticate(page.context(), origin)
  page.setDefaultTimeout(10000)
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  const fixtures = ['mongo_orders', 'mongo_other'].map((id) => ({
    id,
    name: id,
    database: 'demo',
    kind: 'mongodb',
    demo: false,
    writable: false,
    tls: true,
  }))
  const coll = 'orders."v1"'
  const prefix = 'db.getCollection(' + JSON.stringify(coll) + ')'
  const calls = []
  const response = (names, rows, truncated = false) => ({
    json: { columns: names.map((name) => ({ name, type: 'String' })), rows, elapsed: 1, truncated },
  })
  await page.route('**/*', async (route) => {
    const req = route.request()
    const url = new URL(req.url())
    if (url.origin !== origin) {
      errors.push('unexpected non-local request')
      return route.abort()
    }
    const path = url.pathname
    if (path === '/api/sources') {
      const res = await route.fetch()
      return route.fulfill({ json: [...(await res.json()), ...fixtures] })
    }
    if (path.startsWith('/api/live/mongo_')) {
      const at = new Date().toISOString()
      return route.fulfill({
        json: { at, values: { connections: 1 }, history: [], issues: {}, sessions: [], slow: [], locks: [] },
      })
    }
    if (path.startsWith('/api/diagnostics/mongo_')) return route.fulfill(response(['member_id'], [[0]]))
    if (path.startsWith('/api/sources/mongo_')) return route.fulfill({ json: [] })
    if (path !== '/api/query') return route.continue()
    const { source, text, limit } = req.postDataJSON()
    if (!fixtures.some((item) => item.id === source)) return route.continue()
    calls.push({ source, text, limit })
    if (text === 'show collections')
      return route.fulfill(
        response(['name'], source === 'mongo_other' ? [] : [[coll], ['empty'], ['denied']]),
      )
    if (text === prefix + '.getIndexes()')
      return route.fulfill(response(['name', 'key'], [['order_num_1', '{"order_num":1}']]))
    if (text.startsWith('db.getCollection("empty").find(')) return route.fulfill(response([], []))
    if (text.startsWith('db.getCollection("denied").find('))
      return route.fulfill({ status: 400, json: { error: '集合访问被拒绝' } })
    if (text === prefix + '.find({"status":"paid"}).sort({"_id":1}).skip(0).limit(26)')
      return route.fulfill(response(['_id', 'status', 'note'], [[9, 'paid', 'x'.repeat(190)]]))
    for (const offset of [0, 25]) {
      if (text === prefix + '.find({}).sort({"_id":1}).skip(' + offset + ').limit(26)' && limit === 26) {
        return route.fulfill(
          response(
            ['_id', 'name'],
            Array.from({ length: offset ? 1 : 26 }, (_, i) => [offset + i + 1, 'order-' + (offset + i + 1)]),
          ),
        )
      }
    }
    errors.push('unexpected mongo operation')
    return route.fulfill({ status: 400, json: { error: 'unexpected command' } })
  })
  const button = (name) => page.getByRole('button', { name, exact: true })
  const label = (name) => page.getByLabel(name, { exact: true })
  const open = async (id) => {
    await label('监控连接').selectOption(id)
    await button('引擎诊断').click()
    await button('集合与文档').click()
  }
  await page.goto(origin + '/#live')
  await open('mongo_orders')
  const picker = label('集合名称')
  await picker.waitFor()
  assert.deepEqual(
    calls.map((q) => q.text),
    ['show collections'],
  )
  await picker.selectOption(coll)
  const grid = page.getByRole('table', { name: '集合文档' })
  await grid.waitFor()
  assert.equal(await grid.locator('tbody tr').count(), 25)
  await button('下一页文档').click()
  await grid.getByText('order-26', { exact: true }).waitFor()
  assert(await button('下一页文档').isDisabled())
  await button('上一页文档').click()
  await grid.getByText('order-1', { exact: true }).waitFor()
  const filter = label('文档筛选条件')
  const n = calls.length
  for (const invalid of ['[]', '{}).limit(500)', '{"$where":"invalid"}']) {
    await filter.fill(invalid)
    await button('查询文档').click()
    await page.getByText(/请输入单个 JSON 对象/).waitFor()
    assert.equal(calls.length, n)
  }
  await filter.fill('{"status":"paid"}')
  await button('查询文档').click()
  await grid.getByText('paid', { exact: true }).waitFor()
  await grid.getByText(/展开长字段/).click()
  await grid.getByText('x'.repeat(190), { exact: true }).waitFor()
  await page.setViewportSize({ width: 390, height: 844 })
  assert(
    await page
      .locator('.mongo-browser')
      .evaluate(
        (node) =>
          node.scrollWidth <= node.clientWidth + 1 && document.documentElement.scrollWidth <= innerWidth,
      ),
    'mobile overflow',
  )
  await button('索引定义').click()
  await page.getByRole('table', { name: '集合索引' }).getByText('order_num_1').waitFor()
  await button('文档').click()
  await grid.getByText('paid', { exact: true }).waitFor()
  await button('重置条件').click()
  await grid.getByText('order-1', { exact: true }).waitFor()
  await picker.selectOption('empty')
  await page.getByText('当前条件下没有文档').waitFor()
  await picker.selectOption('denied')
  await page.getByText('集合访问被拒绝').waitFor()
  assert.equal(await grid.count(), 0)
  await picker.selectOption(coll)
  await grid.waitFor()
  await open('mongo_other')
  await page.getByText('当前库没有可见集合').waitFor()
  assert.equal(await grid.count(), 0)
  assert.deepEqual(errors, [])
  console.log(
    'OK: MongoDB read-only collections, quoted names, filters, pagination, indexes, mobile, empty/error states and source switch',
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
