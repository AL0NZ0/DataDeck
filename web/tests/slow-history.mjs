import { adminEnv, authenticate } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

const dir = await mkdtemp(join(tmpdir(), 'datadeck-slow-history-'))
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
  const page = await browser.newPage({ viewport: { width: 1440, height: 930 } })
  await authenticate(page.context(), origin)
  page.setDefaultTimeout(10000)
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  const fixture = {
    id: 'slow_fixture',
    name: '慢查询回归',
    kind: 'postgres',
    database: 'synthetic',
    demo: false,
    writable: false,
    tls: true,
  }
  const mysql = { ...fixture, id: 'mysql_fixture', name: '排名回归', kind: 'mysql' }
  const latest = new Date().toISOString()
  const a = {
    fingerprint: 'a'.repeat(24),
    shape: 'SELECT status FROM orders WHERE id = ?',
    calls: 2,
    ms: 3600,
    peakMs: 2200,
    intervals: 2,
    last: latest,
  }
  const b = {
    fingerprint: 'b'.repeat(24),
    shape: 'SELECT status FROM orders WHERE id = ?',
    calls: 10,
    ms: 4500,
    peakMs: 540,
    intervals: 2,
    last: latest,
  }
  let plans = 0
  let overview = 'missing'
  const summaryRequests = new Set()
  await page.route('**/*', async (route) => {
    const req = route.request()
    const url = new URL(req.url())
    if (url.origin !== origin) {
      errors.push('unexpected nonlocal request')
      return route.abort()
    }
    if (url.pathname === '/api/sources' && req.method() === 'GET') {
      const res = await route.fetch()
      return route.fulfill({ json: [...(await res.json()), fixture, mysql] })
    }
    if (overview && url.pathname.startsWith('/api/performance/')) {
      const id = url.pathname.split('/')[3]
      const params = url.searchParams
      if (
        ![fixture.id, mysql.id].includes(id) ||
        !url.pathname.endsWith('/slow') ||
        params.get('summary') !== '1' ||
        params.get('minMs') !== '1000' ||
        params.get('range') !== '24h' ||
        req.method() !== 'GET'
      ) {
        errors.push('unexpected overview request')
        return route.abort()
      }
      summaryRequests.add(id)
      const empty = { intervals: 0, unkeyed: 0, matched: 0, worstAvgMs: 0, hasWarning: false }
      if (overview === 'missing')
        return route.fulfill({ json: { ...empty, unkeyed: id === fixture.id ? 3 : 0 } })
      if (overview === 'zero') return route.fulfill({ json: { ...empty, intervals: 1 } })
      if (id === mysql.id)
        return route.fulfill({ json: { ...empty, intervals: 20, matched: 120, worstAvgMs: 10000 } })
      return route.fulfill({
        json: { ...empty, intervals: 2, unkeyed: 1, matched: 1, worstAvgMs: 1800, hasWarning: true },
      })
    }
    if (url.pathname === '/api/live/slow_fixture') {
      return route.fulfill({
        json: {
          at: latest,
          values: { latency: 1 },
          sessions: [],
          history: [],
          locks: [],
          slow: [],
          issues: {},
        },
      })
    }
    if (url.pathname === '/api/performance/slow_fixture/slow' && req.method() === 'GET') {
      const params = url.searchParams
      const rows = (params.get('sort') === 'avg' ? [a, b] : [b, a]).filter(
        (r) => r.ms / r.calls >= Number(params.get('minMs')),
      )
      return route.fulfill({
        json: {
          enabled: false,
          latest,
          intervals: 2,
          unkeyed: 1,
          samples: 6,
          warning: params.get('range') === '7d' ? '合成统计权限不足' : '',
          matched: rows.length,
          rows,
        },
      })
    }
    if (url.pathname === '/api/performance/slow_fixture/plan' && req.method() === 'POST') {
      plans++
      return route.fulfill({
        json:
          plans === 1
            ? [
                {
                  depth: 0,
                  operation: 'Seq Scan',
                  relation: 'orders',
                  rows: 700,
                  cost: 50,
                  notes: ['顺序扫描'],
                },
              ]
            : [
                { depth: 0, operation: 'Sort', rows: 1, cost: 5, notes: ['排序'] },
                {
                  depth: 1,
                  operation: 'Index Scan',
                  relation: 'orders',
                  index: 'orders_pk',
                  rows: 1,
                  cost: 3,
                },
              ],
      })
    }
    if (url.pathname.includes('slow_fixture')) {
      errors.push('unexpected fixture request')
      return route.abort()
    }
    return route.continue()
  })
  const button = (name) => page.getByRole('button', { name, exact: true })
  const fit = async () =>
    assert(
      await page.evaluate(() =>
        [...document.querySelectorAll('main,.page-inner,.perf-block,.perf-tabs,.perf-plan,dialog')].every(
          (el) => el.scrollWidth <= el.clientWidth + 1,
        ),
      ),
    )
  const source = page.getByLabel('监控连接')
  await page.goto(origin + '/#overview')
  const panel = page.getByRole('region', { name: '慢查询', exact: true })
  const count = panel.locator('.ops-metric strong')
  await panel.getByText(/已跳过 3 条无指纹增量/).waitFor()
  assert.equal(await count.textContent(), '—')
  assert.deepEqual(summaryRequests, new Set([fixture.id, mysql.id]))
  overview = 'zero'
  await button('刷新概览').click()
  await panel.getByText('已采集的指纹均未达到阈值').waitFor()
  assert.equal(await count.textContent(), '0')
  overview = 'ranked'
  await button('刷新概览').click()
  await panel.getByText(/1 个实例有采集提示/).waitFor()
  assert.equal(await count.textContent(), '121')
  assert.deepEqual(await panel.locator('.ops-list em').allTextContents(), ['10.00 s', '1.80 s'])
  assert(!(await panel.innerText()).includes(a.shape))
  overview = ''
  await panel.getByText(fixture.name).click()
  await page.waitForURL(origin + '/#live')
  assert.equal(await source.inputValue(), fixture.id)
  assert.equal(await button('慢 SQL 分析').getAttribute('aria-pressed'), 'true')
  await page.getByText('匹配 1 个指纹').waitFor()
  await page.getByText(/已跳过 1 条无指纹增量/).waitFor()
  await page.getByLabel('指纹时间范围').selectOption('7d')
  await page.getByText('合成统计权限不足').waitFor()
  await page.getByLabel('指纹平均耗时').selectOption('0')
  await page.getByText('匹配 2 个指纹').waitFor()
  const fingerprints = page.locator('.perf-scroll td small')
  assert.deepEqual(await fingerprints.allTextContents(), [b.fingerprint, a.fingerprint])
  await page.getByLabel('指纹排序').selectOption('avg')
  await page.locator('tbody tr:first-child').getByText(a.fingerprint).waitFor()
  await page.getByLabel('在本页搜指纹或摘要').fill('AAA')
  assert.deepEqual(await fingerprints.allTextContents(), [a.fingerprint])
  await fit()
  await page.setViewportSize({ width: 390, height: 844 })
  await fit()
  await button('对比计划').click()
  const input = page.getByLabel('待分析 SQL')
  assert.equal(await input.inputValue(), '')
  assert.equal(plans, 0)
  await input.fill("SELECT status FROM orders WHERE id='fixture-private'")
  await button('解析计划').click()
  await button('设为对比基线').click()
  await input.fill("SELECT status FROM orders WHERE id='fixture-private' ORDER BY status")
  await button('解析并对比').click()
  await page.getByText('计划对比 · 2 处变化').waitFor()
  await page.getByText('结构变化', { exact: true }).waitFor()
  await page.getByText('700 → 1').waitFor()
  await page.getByText('50 → 3').waitFor()
  await fit()
  await button('清除基线').click()
  await button('设为对比基线').waitFor()
  await page.keyboard.press('Escape')
  await button('对比计划').click()
  assert.equal(await input.inputValue(), '')
  assert.equal(await page.getByText('清除基线').count(), 0)
  await page.keyboard.press('Escape')
  await source.selectOption('shop_demo')
  await button('执行计划').click()
  assert.equal(await button('慢 SQL 分析').count(), 0)
  // Real isolated SQLite plans and read-only guard, with a retained baseline.
  await input.fill('SELECT * FROM orders')
  await button('解析计划').click()
  await button('设为对比基线').click()
  await input.fill('DELETE FROM orders')
  await button('解析并对比').click()
  await page.getByRole('alert').waitFor()
  await input.fill('SELECT * FROM orders WHERE id=12345678')
  await button('解析并对比').click()
  await page.getByText('计划对比 · 1 处变化').waitFor()
  assert(!(await page.locator('.perf-scroll').innerText()).includes('12345678'))
  assert(
    !(await page.evaluate(() => JSON.stringify([localStorage, sessionStorage]).includes('fixture-private'))),
  )
  await fit()
  assert.deepEqual(errors, [])
  console.log('OK: slow fingerprint ranking, thresholds, manual plan comparison, read-only guard and mobile')
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
  await rm(dir, { recursive: true, force: true })
}
