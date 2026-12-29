import { adminEnv, authenticate } from './admin.mjs'
import { chromium } from 'playwright-core'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { mkdtemp, readFile, writeFile, rm } from 'node:fs/promises'
import assert from 'node:assert/strict'

const dir = await mkdtemp(join(tmpdir(), 'datadeck-review-'))
const path = join(dir, 'tasks.json')
let server, browser
async function start() {
  server = spawn('../datadeck', ['-port', '0', '-sync-state', path], {
    stdio: ['ignore', 'pipe', 'inherit'],
    env: adminEnv,
  })
  const line = String((await once(server.stdout, 'data'))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  return origin
}
async function stop() {
  if (server && server.exitCode === null && !server.signalCode) {
    const done = once(server, 'exit')
    server.kill('SIGINT')
    await done
  }
}
try {
  browser = await chromium.launch({
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const page = await browser.newPage({ viewport: { width: 390, height: 844 } })
  page.setDefaultTimeout(7500)
  let origin = await start()
  const headers = await authenticate(page.context(), origin)
  const r = await page.request.post(origin + '/api/sync', {
    headers,
    data: {
      name: '核实演练',
      source: 'shop_demo',
      target: 'sync_demo',
      mode: 'full',
      tables: [{ name: 'orders' }],
      schedule: { type: 'interval', minutes: 1 },
    },
  })
  assert.equal(r.status(), 200)
  await stop()
  const state = JSON.parse(await readFile(path, 'utf8'))
  state.push({ ...state[0], name: '同表定时任务', id: 'sibling' })
  state[0].runs = [
    { status: 'running', started: new Date().toISOString(), trigger: 'manual', attempts: 1, rows: 0 },
  ]
  await writeFile(path, JSON.stringify(state))
  origin = await start()
  await authenticate(page.context(), origin)
  await page.goto(origin + '/#sync')
  const original = page.locator('.job').filter({ hasText: '核实演练' })
  const sibling = page.locator('.job').filter({ hasText: '同表定时任务' })
  const button = (name) => original.getByRole('button', { name, exact: true })
  await page.locator('.job-title .status').filter({ hasText: '待核实' }).waitFor()
  for (const name of ['立即执行', '启用定时', '编辑名称与计划', '删除任务'])
    assert(await button(name).isDisabled(), name)
  await sibling.getByText(/目标表有同步结果待核实/).waitFor()
  for (const name of ['立即执行', '启用定时'])
    assert(await sibling.getByRole('button', { name, exact: true }).isDisabled())
  await button('登记核实结果').click()
  const save = page.getByRole('button', { name: '确认登记' })
  assert(await save.isDisabled())
  await page.getByLabel('核实结论').selectOption('rolled_back')
  await page.getByLabel('核实依据').fill('合成演练核对完成')
  await page.getByLabel('核实目标连接名').fill('wrong')
  assert(await save.isDisabled())
  await page.getByLabel('核实目标连接名').fill('sync_demo')
  await save.click()
  await page.locator('dialog').waitFor({ state: 'hidden' })
  await page.locator('.job .hint').filter({ hasText: '已核实' }).waitFor()
  assert(await button('立即执行').isEnabled())
  assert(await button('启用定时').isEnabled())
  assert(await sibling.getByRole('button', { name: '启用定时' }).isEnabled())
  await page.reload()
  await button('任务详情').click()
  await page.locator('.run-record').filter({ hasText: '合成演练核对完成' }).waitFor()
  const [saved] = JSON.parse(await readFile(path, 'utf8'))
  assert.equal(saved.runs.length, 1)
  assert.equal(saved.runs[0].status, 'interrupted')
  assert.equal(saved.runs[0].review.actor, 'admin')
  console.log('OK: restart, mobile review, paused without replay, persisted audit')
} finally {
  await browser?.close()
  await stop()
  await rm(dir, { recursive: true, force: true })
}
