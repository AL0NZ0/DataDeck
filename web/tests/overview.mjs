import { adminEnv, authenticate } from './admin.mjs'
import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'
import assert from 'node:assert/strict'

const browser = await chromium.launch({
  headless: true,
  executablePath:
    process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
})
const errors = []
async function exercise(team, run) {
  const dir = await mkdtemp(join(tmpdir(), 'dd-overview-'))
  const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
    stdio: ['ignore', 'pipe', 'inherit'],
    env: { ...adminEnv, DATADECK_TEAM_REQUIRED: String(team) },
  })
  const page = await browser.newPage({ viewport: { width: 1366, height: 900 } })
  page.setDefaultTimeout(8000)
  page.on('pageerror', (err) => errors.push(err.message))
  try {
    const origin = String(
      (await once(service.stdout, 'data', { signal: AbortSignal.timeout(15000) }))[0],
    ).match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
    assert(origin)
    await run(page, origin)
  } finally {
    await page.close()
    if (service.exitCode === null && service.signalCode === null) {
      const exit = once(service, 'exit')
      service.kill('SIGINT')
      await exit
    }
    await rm(dir, { recursive: true, force: true })
  }
}

async function dashboard(page, origin) {
  const headers = await authenticate(page.context(), origin)
  const requests = []
  page.on('request', (req) => requests.push([req.method(), new URL(req.url()).pathname]))
  const button = (name) => page.getByRole('button', { name, exact: true })
  const section = (name) => page.getByRole('region', { name, exact: true })
  const ready = () =>
    page.waitForFunction(() => document.querySelectorAll('.ops-card[aria-busy="false"]').length === 5)
  const counts = async () => page.locator('.ops-metric strong').allTextContents()
  await page.goto(origin + '/#overview')
  await ready()
  assert.equal((await page.request.get(origin + '/readyz')).status(), 204)
  await page.getByText('平台就绪', { exact: true }).click()
  await page.locator('.platform-tasks').getByText('告警采样').waitFor()
  await page.getByText(/查询并发 0\/4 · 导出并发 0\/1/).waitFor()
  await page.getByText('平台就绪', { exact: true }).click()
  assert.deepEqual(await counts(), ['—', '—', '—', '—', '0'])
  await section('慢查询')
    .getByText(/无耗时样本/)
    .waitFor()
  const pending = section('待核实写入')
  await pending.getByText('暂无需要人工核实的记录').waitFor()
  const sync = await page.request.post(origin + '/api/sync', {
    headers,
    data: {
      name: '同步样例',
      mode: 'full',
      source: 'shop_demo',
      target: 'sync_demo',
      tables: [{ namespace: '', name: 'products' }],
      schedule: { type: 'manual' },
    },
  })
  assert.equal(sync.status(), 200)
  const { id: job } = await sync.json()
  const now = '2026-01-08T00:00:00Z'
  const rule = { source: 'shop_demo', sourceName: '合成实例', enabled: true, fired: now, last: now }
  const verified = { status: 'verified', checkedAt: now, verifiedAt: now }
  const plan = { sourceName: '同名实例', enabled: true, at: '01:00' }
  const run = {
    version: 'version',
    sourceName: '来源',
    targetName: '写入目标',
    actor: 'tester',
    started: now,
    status: 'unknown',
    tables: [{ name: 'events', namespace: 'sales' }],
    message: 'not-for-overview',
  }
  const reviewed = { at: now, outcome: 'consistent', actor: 'admin', note: 'not-for-overview' }
  const fixtures = {
    alerts: {
      rules: [
        { ...rule, id: 'first', name: '积压', severity: 'warning' },
        { ...rule, id: 'second', name: '不可达', severity: 'critical', missing: now },
        { ...rule, id: 'paused', source: 'sync_demo', enabled: false },
      ],
    },
    sync: {
      writes: [
        ...['create', 'schema', 'data'].map((kind) => ({
          ...run,
          id: 'write-' + kind,
          kind,
          targetName: kind + '-target',
        })),
        { ...run, id: 'completed', kind: 'create', review: reviewed },
        { ...run, id: 'in-progress', kind: 'schema', status: 'running' },
      ],
      jobs: [
        {
          id: job,
          name: '同步样例',
          sourceName: '来源',
          targetName: '目标',
          target: 'sync_demo',
          tables: [{ namespace: 'source_only', name: 'products' }],
          runs: [{ status: 'failed', started: now, uncertain: true }],
        },
        { id: 'recovered', runs: [{ status: 'success' }, { status: 'failed' }] },
        {
          id: 'interrupted',
          name: '中断样例',
          sourceName: '来源',
          targetName: '目标',
          runs: [{ status: 'interrupted', started: now, review: { outcome: 'consistent' } }],
        },
      ],
    },
    backups: {
      restores: [
        {
          ...run,
          id: 'restore',
          archiveId: 'archive',
          targetName: '恢复目标',
          tables: [{ name: 'one' }, { name: 'two' }, { name: 'three' }],
        },
        { ...run, id: 'reviewed', archiveId: 'old', review: reviewed },
      ],
      serverTime: now,
      store: { configured: true },
      plans: [
        { ...plan, id: 'stale' },
        { ...plan, id: 'fresh' },
        { ...plan, id: 'new' },
        { ...plan, id: 'paused', enabled: false },
        { ...plan, id: 'legacy' },
      ],
      backups: [
        { planId: 'stale', local: true, localCheck: verified, created: '2026-01-06T23:00:00Z' },
        { planId: 'fresh', remote: true, remoteCheck: verified, created: '2026-01-07T00:00:00Z' },
        { planId: 'stale', local: true, localCheck: { status: 'missing' }, created: now },
        { planId: 'stale', local: true, localCheck: { status: 'corrupt' }, created: now },
        { planId: 'stale', remote: true, remoteCheck: { status: 'unchecked' }, created: now },
        { planId: 'legacy', local: true, created: now },
        { sourceName: '同名实例', local: true, created: now },
      ],
    },
    changes: {
      orders: ['approved', 'pending', 'unknown', 'success', 'expired', 'scheduled'].map((status) => ({
        status,
        name: '工单实例',
        id: 'test-' + status,
        risk: 'high',
        expires: now,
        shape: 'not-for-overview',
        table: 'legacy',
        wholeDatabase: true,
        events: [{ at: now }],
      })),
    },
    'performance/shop_demo': {
      top: [
        { calls: 2, ms: 2000, shape: 'not-for-overview' },
        { calls: 3, ms: 2999 },
        { calls: 0, ms: 2000 },
      ],
    },
    'performance/sync_demo': { top: [] },
  }
  let inject = true,
    fail = false,
    detail = '',
    stale = false
  await page.route('**/api/**', async (route) => {
    const path = new URL(route.request().url()).pathname.slice(5)
    if (path === detail) {
      const data = await (await route.fetch()).json()
      const key = path === 'backups' ? 'restores' : 'writes'
      data[key] = stale ? [] : fixtures[path][key]
      return route.fulfill({ json: data })
    }
    if (!inject || !(path in fixtures)) return route.continue()
    if (fail && ['alerts', 'performance/sync_demo', 'backups'].includes(path))
      return route.fulfill({ status: 503, json: { error: 'not-for-overview' } })
    return route.fulfill({ json: fixtures[path] })
  })
  await button('刷新概览').click()
  await section('异常实例')
    .getByText(/不可达/)
    .waitFor()
  await ready()
  assert.deepEqual(await counts(), ['1', '1', '2', '1', '3'])
  await section('慢查询')
    .locator('.ops-metric')
    .getByText(/条示例摘要/)
    .waitFor()
  await section('同步失败').getByText('待核实', { exact: true }).waitFor()
  await section('同步失败').getByText('已核实', { exact: true }).waitFor()
  await section('备份过期').getByText('待首备').waitFor()
  await section('备份过期').getByText('待核验').waitFor()
  await section('备份过期')
    .getByText(/2 个计划没有已核验的归档/)
    .waitFor()
  await section('备份过期')
    .getByText(/25 小时/)
    .waitFor()
  await section('异常实例')
    .getByText(/缺样或待采集/)
    .waitFor()
  assert(!(await page.locator('.ops-home').innerText()).includes('not-for-overview'))
  const shot = async (name) => {
    await page.screenshot({ path: 'test-results/overview-' + name + '.png', animations: 'disabled' })
    assert(
      await page.evaluate(() =>
        ['html', '.page', '.ops-grid', '.ops-card'].every((selector) =>
          [...document.querySelectorAll(selector)].every((el) => el.scrollWidth <= el.clientWidth + 1),
        ),
      ),
    )
  }
  assert.equal(await page.locator('.platform-health:not(.connection-pools)').count(), 1)
  assert.equal(await page.locator('.connection-pools').count(), 1)
  assert.equal(await pending.locator('h2 strong').innerText(), '6')
  assert.equal(await pending.locator('.review-rows button').count(), 3)
  await button('查看全部 6 条').click()
  assert.equal(await pending.locator('.review-rows button').count(), 6)
  assert.equal(await pending.getByText('sales.events', { exact: true }).count(), 3)
  assert.equal(await pending.getByText('products', { exact: true }).count(), 1)
  await pending.getByText('整库保护').waitFor()
  await pending.getByText('one、two 等 3 张表').waitFor()
  await button('收起').click()
  await shot('desktop')
  await page.setViewportSize({ width: 390, height: 844 })
  await shot('mobile')
  fail = true
  await button('刷新概览').click()
  await section('异常实例').getByRole('alert').waitFor()
  await section('慢查询')
    .getByText(/读取失败/)
    .waitFor()
  await pending
    .getByRole('alert')
    .getByText(/恢复记录读取失败/)
    .waitFor()
  await ready()
  assert.equal(await page.locator('.platform-health:not(.connection-pools)').count(), 1)
  assert.equal(await page.locator('.connection-pools').count(), 1)
  assert.equal(await pending.locator('h2 strong').innerText(), '至少 5')
  assert.deepEqual(await counts(), ['—', '1', '2', '—', '3'])
  assert(!(await page.locator('.ops-home').innerText()).includes('not-for-overview'))
  assert(
    requests.every(
      ([method, path]) => method === 'GET' && !path.startsWith('/api/live/') && !path.endsWith('/schema'),
    ),
  )
  fail = false
  await button('刷新概览').click()
  await section('异常实例')
    .getByText(/不可达/)
    .waitFor()
  for (const [name, target, path, dialog] of [
    ['建表', 'create-target', 'sync', '登记核实结果 · 建表'],
    ['结构修复', 'schema-target', 'sync', '登记核实结果 · 结构修复'],
    ['数据修复', 'data-target', 'sync', '登记核实结果 · 数据修复'],
    ['恢复', '恢复目标', 'backups', '登记恢复核实结果'],
    ['恢复', '恢复目标', 'backups', ''],
    ['建表', 'create-target', 'sync', ''],
  ]) {
    await ready()
    await button('查看全部 6 条').click()
    detail = path
    stale = !dialog
    await pending
      .locator('.review-rows button')
      .filter({ has: page.getByText(name, { exact: true }) })
      .click()
    await page.waitForURL(origin + (path === 'sync' ? '/#sync' : '/#backup'))
    if (dialog) {
      const view = page.getByRole('dialog', { name: dialog, exact: true })
      await view.waitFor()
      assert((await view.innerText()).includes(target))
      assert(await view.locator('.modal-footer .primary').isDisabled())
      await view.getByTitle('关闭', { exact: true }).click()
    } else {
      await page.getByRole('status').filter({ hasText: '已核实或已不在列表中' }).waitFor()
      assert.equal(await page.getByRole('dialog').count(), 0)
    }
    detail = ''
    await button('运维首页').click()
  }
  assert(requests.every(([method]) => method === 'GET'))
  for (const [title, row, hash, field, value] of [
    ['异常实例', '不可达', 'alerts', '规则、连接、对象或 ID', 'second'],
    ['同步失败', '同步样例', 'sync', '搜索任务名、ID 或连接名', job],
    ['备份过期', '过期', 'backup', '搜索连接、表名或 ID', 'stale'],
    ['待处理工单', '待核实', 'changes', '搜索工单、表名或申请人', 'test-unknown'],
    ['慢查询', '最高均值', 'live'],
  ]) {
    await ready()
    inject = false
    await section(title).locator('.ops-list button').filter({ hasText: row }).click()
    await page.waitForURL(origin + '/#' + hash)
    if (field) assert.equal(await page.getByLabel(field).inputValue(), value)
    if (hash === 'sync') await page.locator('.sync-details').waitFor()
    if (hash === 'backup') assert.equal(await button('定时计划').getAttribute('aria-pressed'), 'true')
    if (hash === 'live') assert.equal(await button('历史与容量').getAttribute('aria-pressed'), 'true')
    inject = true
    await button('运维首页').click()
  }
  for (const [name, path, label, value] of [
    ['同步', 'sync', '搜索任务名、ID 或连接名', job],
    ['工单', 'changes', '搜索工单、表名或申请人', 'test-unknown'],
  ]) {
    await ready()
    await button('查看全部 6 条').click()
    inject = false
    await pending
      .locator('.review-rows button')
      .filter({ has: page.getByText(name, { exact: true }) })
      .click()
    await page.waitForURL(origin + '/#' + path)
    assert.equal(await page.getByLabel(label).inputValue(), value)
    inject = true
    await button('运维首页').click()
  }
  await ready()
  await button('工作台').click()
  await page.locator('main.work:not(.hidden)').waitFor()
  assert.equal(new URL(page.url()).hash, '')
}

async function access(page, origin) {
  const login = async (name, password) => {
    const response = await page.request.post(origin + '/api/team/login', {
      headers: { 'X-DataDeck': '1' },
      data: { name, password },
    })
    assert.equal(response.status(), 200)
    return { 'X-DataDeck': '1', 'X-DataDeck-Session': (await response.json()).session }
  }
  const headers = await login('admin', adminEnv.DATADECK_ADMIN_PASSWORD)
  const { assets } = await (await page.request.get(origin + '/api/team', { headers })).json()
  const password = randomUUID()
  const create = await page.request.post(origin + '/api/team/users', {
    headers,
    data: { name: 'reader', role: 'analyst', password, grants: [assets[0].key] },
  })
  assert.equal(create.status(), 200)
  const reader = await login('reader', password)
  await page.addInitScript(
    (session) => sessionStorage.setItem('dd:session', session),
    reader['X-DataDeck-Session'],
  )
  const restricted = ['platform/status', 'alerts', 'sync', 'changes', 'backups', 'performance/shop_demo']
  const requests = []
  page.on('request', (req) => requests.push(new URL(req.url()).pathname.slice(5)))
  await page.goto(origin + '/#overview')
  await page.getByText('只读工作台').waitFor()
  assert.equal(await page.getByText('运维首页').count(), 0)
  assert(!requests.some((path) => restricted.includes(path)))
  for (const path of restricted)
    assert.equal((await page.request.get(origin + '/api/' + path, { headers: reader })).status(), 403)
}

try {
  await exercise(false, dashboard)
  await exercise(true, access)
  assert.deepEqual(errors, [])
  console.log(
    'OK: overview, six pending write kinds, stale and scoped jumps, partial failure, desktop, mobile and member isolation',
  )
} finally {
  await browser.close()
}
