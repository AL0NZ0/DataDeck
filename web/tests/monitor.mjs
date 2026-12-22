import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rmdir, unlink } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-monitor-'))
const statePath = join(dir, 'jobs.json')
const service = spawn('../datadeck', ['-port', '0', '-sync-state', statePath], {
  stdio: ['ignore', 'pipe', 'inherit'],
  env: {
    ...process.env,
    DATADECK_DINGTALK_WEBHOOK: '',
    DATADECK_DINGTALK_SECRET: '',
    DATADECK_DINGTALK_KEYWORD: '',
  },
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
  const desktop = { width: 1440, height: 1050 }
  const page = await browser.newPage({ viewport: desktop })
  page.setDefaultTimeout(8000)
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('response', (r) => {
    if (r.status() >= 400) errors.push(r.status())
  })
  const label = (name) => page.getByLabel(name, { exact: true })
  const button = (name) => page.getByRole('button', { name, exact: true })
  const shot = async (name) => {
    await page.screenshot({ path: 'test-results/monitor-' + name + '.png', animations: 'disabled' })
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth))
  }
  const sync = origin + '/api/sync'
  const snapshot = async () => {
    const r = await page.request.get(sync, { headers: { 'X-DataDeck': '1' } })
    assert(r.ok())
    return r.json()
  }
  await page.goto(origin + '/#sync')
  await label('选择 orders').check()
  await label('任务名称').fill('订单同步回归')
  const alert = label('钉钉失败告警')
  assert(!(await alert.isChecked()) && (await alert.isDisabled()))
  assert.equal(await label('自动重试次数').inputValue(), '0')
  await label('自动重试次数').selectOption('2')
  await label('首次重试间隔').fill('8')
  await page.locator('.monitor-policy').getByText(/8、16/).waitFor()
  await button('创建任务').click()
  await page.getByRole('heading', { name: '同步任务监控' }).waitFor()
  await button('立即执行').click()
  await page.locator('dialog .approval-policy').getByText(/8、16/).waitFor()
  await label('确认目标连接名').fill('sync_demo')
  await button('确认立即执行').click()
  await page.getByText('上次处理 360 行', { exact: true }).waitFor()
  const real = await snapshot()
  assert.equal(real.dingTalk.configured, false)
  const [job] = real.jobs
  assert.deepEqual([job.maxRetries, job.retryDelay, job.notifyFailure], [2, 8, false])
  const [run] = job.runs
  assert.equal(run.status, 'success')
  assert.equal(run.attempts, 1)
  assert(run.durationMs > 0 && run.rowsPerSecond > 0 && !run.notification && !job.monitor)
  const persisted = await readFile(statePath, 'utf8')
  assert.equal(JSON.parse(persisted)[0].runs[0].rows, 360)
  await button('任务详情').click()
  await page.locator('.monitor-details').getByText(job.id).waitFor()
  await page
    .locator('.run-record')
    .getByText(/平均 .*行\/秒/)
    .waitFor()
  await shot('history')
  const search = label('搜索任务名、ID 或连接名')
  await search.fill('not-a-job')
  await button('清除筛选').waitFor()
  await search.fill(job.id.toLowerCase())
  await button('收起详情').click()
  await button('需处理').click()
  await button('清除筛选').click()
  await button('任务详情').waitFor()
  console.log(
    'OK: isolated sync, disabled alerts, retry policy and approval, run metrics, search and filters',
  )

  // Display-only fixtures for short-lived states. No API writes or alerts can
  // occur in this phase. Checking the state file below also guards that boundary.
  const now = Date.now()
  const iso = (offset) => new Date(now + offset * 1000).toISOString()
  const failure = { attempt: 1, error: '目标锁等待超时，事务已回滚', at: iso(-4) }
  const running = { status: 'running', trigger: 'manual', attempts: 1, started: iso(-24), rows: 0 }
  const copying = {
    stage: 'copying',
    attempt: 1,
    tableIndex: 1,
    total: 120000,
    tableRows: 72000,
    tableTotal: 120000,
    rowsPerSecond: 3000,
    etaSeconds: 16,
    elapsedMs: 24000,
  }
  const initial = {
    ...real,
    serverTime: iso(0),
    dingTalk: { configured: true },
    jobs: [
      {
        ...job,
        name: '订单归档 · 示例',
        running: true,
        current: 'orders',
        processed: 72000,
        monitor: copying,
        runs: [running],
      },
      {
        ...job,
        id: 'wait-demo',
        name: '客户同步 · 示例',
        targetName: '目标库 B',
        tables: [{ name: 'customers', namespace: '' }],
        running: true,
        monitor: {
          stage: 'retrying',
          attempt: 1,
          retryAt: iso(4),
          error: failure.error,
          elapsedMs: 24000,
          tableIndex: 0,
          tableRows: 0,
          tableTotal: 0,
          rowsPerSecond: 0,
        },
        runs: [{ ...running, failures: [failure] }],
      },
      {
        ...job,
        id: 'alert-demo',
        name: '商品同步 · 示例',
        targetName: '目标库 C',
        tables: [{ name: 'products', namespace: '' }],
        notifyFailure: true,
        runs: [
          {
            ...run,
            status: 'failed',
            rows: 0,
            attempts: 2,
            failures: [failure],
            error: '表结构已变化，请核对目标表',
            notification: 'sent',
            started: iso(-30),
            finished: iso(-1),
          },
        ],
      },
    ],
  }
  await page.route(sync + '**', (route) => {
    const req = route.request()
    if (req.url() === sync && req.method() === 'GET') return route.fulfill({ json: initial })
    errors.push('unexpected sync operation in display fixtures')
    return route.abort()
  })
  await page.reload()
  const bar = page.getByRole('progressbar')
  await bar.waitFor()
  assert.equal(await bar.getAttribute('aria-valuenow'), '72000')
  assert.equal(await bar.getAttribute('aria-valuemax'), '120000')
  await page.getByText('60%', { exact: true }).waitFor()
  await page.getByText(/预计剩余 16 秒/).waitFor()
  await page.getByText(/4 秒后重试/).waitFor()
  await page.getByText('钉钉已发送', { exact: true }).waitFor()
  await shot('live')
  await page.setViewportSize({ width: 390, height: 844 })
  await shot('mobile')
  await page.setViewportSize(desktop)
  await button('运行中').click()
  assert.equal(await page.locator('.job').count(), 1)
  await bar.waitFor()
  await button('等待重试').click()
  await page.locator('.monitor-wait').waitFor()
  assert.equal(await page.locator('.job').count(), 1)
  await button('需处理').click()
  await button('任务详情').click()
  await page
    .locator('.monitor-failures')
    .getByText(/第 1 次尝试/)
    .waitFor()
  await shot('alert')
  assert.equal(await readFile(statePath, 'utf8'), persisted)
  assert.deepEqual(errors, [])
  console.log('OK: browser-only live progress, ETA, retry countdown, alert receipt and mobile views')
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
  await unlink(statePath).catch((e) => {
    if (e.code !== 'ENOENT') throw e
  })
  await rmdir(dir)
}
