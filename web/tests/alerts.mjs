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
const dir = await mkdtemp(join(tmpdir(), 'datadeck-alerts-'))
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
    await p.goto(origin + '/#alerts')
    return p
  }
  const read = async () => {
    const res = await context.request.get(origin + '/api/alerts', { headers })
    assert(res.ok())
    const data = await res.json()
    assert(!data.dingTalk.configured)
    assert(!JSON.stringify(data).includes('identity'))
    return data
  }
  let page = await open()
  const btn = (name) => page.getByRole('button', { name, exact: true })
  const form = () => page.getByRole('dialog')
  const fits = async () =>
    assert(
      await page.evaluate(() =>
        [...document.querySelectorAll('main,.page-inner,.alert-rule,dialog[open],.alert-form')].every(
          (el) => el.scrollWidth <= el.clientWidth + 1,
        ),
      ),
    )
  await btn('新建规则').click()
  await form().getByLabel('规则名称').fill('示例库请求低于预期')
  await form().getByLabel('监控连接').selectOption('ops_demo')
  await form().getByLabel('监控指标').selectOption('completed')
  await form().getByLabel('比较方式').selectOption('<')
  await form().getByLabel('阈值').fill('1')
  await form().getByLabel('持续时间').fill('5')
  assert(await form().getByLabel('钉钉推送').isDisabled())
  await page.screenshot({ path: 'test-results/alerts-config.png' })
  await btn('保存规则').click()
  await page.locator('article').waitFor()
  await page.close()
  // No open page or polling request during both background measurements.
  await sleep(12000)
  const first = await read()
  assert.equal(first.events[0]?.action, 'firing')
  assert.equal(first.events.length, 1)
  assert.equal(first.events[0].delivery, 'local')
  page = await open()
  await page.getByText('告警中', { exact: true }).last().waitFor()
  await btn('处理告警').click()
  await form().getByLabel('备注').fill('已接手核查')
  await btn('保存处置').click()
  await btn('处置 · 已确认').waitFor()
  assert((await read()).rules[0].fired)
  await page.getByLabel('静默时长').selectOption('15')
  await btn('取消静默').waitFor()
  await fits()
  await page.screenshot({ path: 'test-results/alerts.png' })
  await page.setViewportSize({ width: 390, height: 844 })
  await fits()
  await page.screenshot({ path: 'test-results/alerts-mobile.png' })
  await btn('取消静默').click()
  await page.getByLabel('静默时长').waitFor()
  await page.close()
  const result = await context.request.post(origin + '/api/query', {
    headers,
    data: { source: 'ops_demo', text: 'SELECT 1' },
  })
  assert(result.ok())
  await sleep(11000)
  const second = await read()
  assert.deepEqual(
    second.events.map((e) => e.action),
    ['recovered', 'firing'],
  )
  page = await open()
  await btn('事件记录').click()
  await page.getByText('已恢复', { exact: true }).waitFor()
  await fits()
  assert.equal(await btn('处置 · 已确认').count(), 2)
  await btn('处置 · 已确认').first().click()
  await form().getByText('已接手核查').waitFor()
  await form().getByText('admin', { exact: true }).waitFor()
  await page.setViewportSize({ width: 390, height: 844 })
  await fits()
  await form().getByLabel('处理状态').selectOption('working')
  await btn('保存处置').click()
  await btn('处置 · 处理中').last().click()
  await form().getByLabel('处理状态').selectOption('resolved')
  await btn('保存处置').click()
  await btn('处置 · 已解决').nth(1).waitFor()
  await page.getByText('已恢复', { exact: true }).waitFor()
  assert.equal((await read()).events.length, 2)
  await page.setViewportSize(desktop)
  await page.route('**/api/alerts', async (route) => {
    if (route.request().method() !== 'GET') return route.continue()
    const data = JSON.parse(JSON.stringify(second))
    data.queue = {
      pending: 400,
      retrying: 390,
      inFlight: 10,
      capacity: 400,
      rejected: 18,
      sent: 75,
      failed: 20,
      unknown: 5,
      oldestSeconds: 132,
    }
    Object.assign(data.events[0], {
      delivery: 'pending',
      attempts: 2,
      retryAt: new Date(Date.now() + 30000).toISOString(),
      batchSize: 3,
      error: '临时拒绝',
    })
    Object.assign(data.events[1], { delivery: 'failed', attempts: 1, unknown: true, error: '回执不明' })
    return route.fulfill({ json: data })
  })
  await page.reload()
  await btn('事件记录').click()
  await page.getByText('等待补发', { exact: true }).waitFor()
  await page.getByText('已尝试 2 次', { exact: true }).waitFor()
  await page.getByText('上次合并 3 条', { exact: true }).waitFor()
  await page.getByText('投递结果未知', { exact: true }).waitFor()
  await page.getByText(/下次尝试 /).waitFor()
  await page.getByText(/启动后成功率 75.0%.*成功 75 .*失败 20 .*未知 5.*最老待发 2 分 12 秒/).waitFor()
  await page.getByText('钉钉通知队列 400/400 条，正在发送 10 条，等待重试 390 条').waitFor()
  await page.getByText('本次启动以来，已有 18 条钉钉通知因队列已满未能发送。').waitFor()
  await fits()
  await page.setViewportSize({ width: 390, height: 844 })
  await fits()
  await page.unroute('**/api/alerts')
  await page.setViewportSize(desktop)
  console.log('OK: simulated retry, unknown and batch receipts, desktop and mobile')
  await btn('告警规则').click()
  await btn('暂停').click()
  await btn('启用').click()
  await btn('暂停').waitFor()
  await btn('编辑').click()
  await form().getByLabel('规则名称').fill('示例库吞吐量')
  await page.setViewportSize({ width: 390, height: 844 })
  await fits()
  await btn('保存规则').click()
  await page.getByText('示例库吞吐量', { exact: true }).waitFor()
  await page.locator('article').getByRole('button', { name: '实时监控' }).click()
  await page.waitForURL('**/#live')
  await page.locator('.live-controls select').first().waitFor()
  assert.equal(await page.locator('.live-controls select').first().inputValue(), 'ops_demo')
  await btn('告警中心').click()
  await page.getByTitle('删除规则').click()
  await btn('确认删除').click()
  await btn('创建第一条规则').waitFor()
  const end = await read()
  assert.equal(end.rules.length, 0)
  assert.equal(end.events.length, 2)
  assert.deepEqual(errors, [])
  console.log(
    'OK: background trigger and recovery with no browser page, mute, edit, pause, enable, monitor link, delete, history and mobile',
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
