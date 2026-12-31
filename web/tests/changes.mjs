import { adminEnv, authenticate, mockSources } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { chromium } from 'playwright-core'

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-changes-'))
const key = randomUUID()
const start = () =>
  spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
    stdio: ['ignore', 'pipe', 'inherit'],
    env: {
      DATADECK_CHANGE_APPROVAL_KEY: key,
      ...adminEnv,
    },
  })
let service = start()
async function stop() {
  if (service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
}
let browser
try {
  const ready = async () => {
    const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
    const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
    assert(origin)
    return origin
  }
  let origin = await ready()
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const desktop = { width: 1440, height: 930 }
  const errors = []
  const context = await browser.newContext({ viewport: desktop })
  let headers = await authenticate(context, origin)
  const open = async () => {
    const p = await context.newPage()
    p.setDefaultTimeout(8000)
    p.on('pageerror', (err) => errors.push(err.message))
    await p.goto(origin + '/#changes')
    return p
  }
  const page = await open()
  const btn = (name) => page.getByRole('button', { name, exact: true })
  const input = (name) => page.getByLabel(name, { exact: true })
  const fits = async () =>
    assert(
      await page.evaluate(() =>
        [...document.querySelectorAll('.cr-page,.cr-grid,.cr-list,.cr-detail,.cr-form,dialog[open]')].every(
          (el) => el.scrollWidth <= el.clientWidth + 1,
        ),
      ),
    )
  const value = async () => {
    const res = await context.request.post(origin + '/api/query', {
      headers,
      data: { source: 'sync_demo', text: 'SELECT price FROM products WHERE id=2' },
    })
    assert(res.ok())
    return String((await res.json()).rows[0][0])
  }
  const before = await value()
  await btn('新建演练工单').click()
  await input('变更 SQL').fill('DELETE FROM products')
  await btn('评估风险').click()
  await page.getByRole('alert').filter({ hasText: '高危 SQL 已拦截' }).waitFor()
  await btn('填入演练 SQL').click()
  await btn('评估风险').click()
  await btn('提交审批').waitFor()
  assert.equal(await input('申请人').inputValue(), 'admin')
  await input('变更原因').fill('核对演练库商品价格')
  await fits()
  await page.screenshot({ path: 'test-results/changes-form.png' })
  await btn('提交审批').click()
  assert.equal(await input('审批人').inputValue(), 'admin')
  await input('审批意见').fill('已核对目标和影响行数')
  await input('审批口令').fill('invalid-fixture')
  await btn('审批通过').click()
  await page.getByText('审批口令不正确').waitFor()
  await input('审批口令').fill(key)
  await btn('审批通过').click()
  assert.equal(await input('操作人').inputValue(), 'admin')
  await page.locator('input[type="datetime-local"]').waitFor()
  await input('确认连接名称').fill('wrong')
  assert(await btn('备份并执行').isDisabled())
  assert.equal(await value(), before)
  await input('确认连接名称').fill('sync_demo')
  await btn('备份并执行').click()
  await btn('预览回滚').waitFor()
  assert.equal(await value(), '199')
  await fits()
  await page.screenshot({ path: 'test-results/changes.png' })
  await btn('预览回滚').click()
  await btn('确认回滚').waitFor()
  await page.setViewportSize({ width: 390, height: 844 })
  await fits()
  assert.equal(await input('操作人').inputValue(), 'admin')
  await input('确认连接名称').fill('sync_demo')
  await page.screenshot({ path: 'test-results/changes-mobile.png' })
  await btn('确认回滚').click()
  await page.getByText('已恢复变更前的表数据并回读校验').waitFor()
  assert.equal(await value(), before)
  await page.setViewportSize(desktop)
  await btn('工作台').click()
  await page.locator('.source-picker').click()
  await page.locator('.toolbar .popup button').filter({ hasText: 'sync_demo' }).click()
  assert((await page.locator('.source-picker').innerText()).includes('sync_demo'))
  await page.locator('.cm-content').click()
  await page.keyboard.press((process.platform === 'darwin' ? 'Meta' : 'Control') + '+a')
  await page.keyboard.insertText('DELETE FROM products WHERE id=2')
  await page.getByTitle('运行选中内容或全部命令').click()
  await page.getByRole('dialog').waitFor()
  assert.equal(await input('变更 SQL').inputValue(), 'DELETE FROM products WHERE id=2')
  assert.equal(await input('申请人').inputValue(), 'admin')
  await input('变更原因').fill('演练删除')
  await btn('评估风险').click()
  await btn('提交审批').click()
  assert.equal(await input('审批人').inputValue(), 'admin')
  await input('审批意见').fill('暂不执行')
  await input('审批口令').fill(key)
  await btn('驳回').click()
  await page.getByText('暂不执行').waitFor()
  assert.equal(await value(), before)
  await input('工单状态').selectOption('rolledback')
  assert.equal(await page.locator('.cr-row').count(), 1)
  const res = await context.request.get(origin + '/api/changes', { headers })
  assert(res.ok())
  const report = await res.json()
  assert.deepEqual(
    report.orders.map((item) => item.status),
    ['rejected', 'rolledback'],
  )
  assert(!JSON.stringify(report).includes(key))
  await btn('新建工单').click()
  await btn('填入演练 SQL').click()
  assert.equal(await input('申请人').inputValue(), 'admin')
  await input('变更原因').fill('预约演练')
  await btn('评估风险').click()
  await btn('提交审批').click()
  assert.equal(await input('审批人').inputValue(), 'admin')
  await input('审批意见').fill('已核对')
  await input('审批口令').fill(key)
  await btn('审批通过').click()
  assert.equal(await input('操作人').inputValue(), 'admin')
  await input('确认连接名称').fill('sync_demo')
  const at = new Date(Date.now() + 5000)
  const stamp = new Date(at.getTime() - at.getTimezoneOffset() * 60000).toISOString().slice(0, 19)
  await page.locator('input[type="datetime-local"]').fill(stamp)
  await btn('确认预约执行').click()
  await btn('撤销预约及工单').waitFor()
  assert.equal(await value(), before)
  const deadline = Date.now() + 14000
  while (Date.now() < deadline && (await value()) !== '199') await page.waitForTimeout(350)
  assert.equal(await value(), '199')
  await btn('刷新').click()
  await btn('预览回滚').waitFor()
  // Recreate the durable intent left behind by an interrupted execution.
  await page.goto('about:blank')
  await stop()
  const state = join(dir, 'tasks.json.changes.json')
  const records = JSON.parse(await readFile(state, 'utf8'))
  assert.equal(records[0].status, 'success')
  records[0].status = 'running'
  records[0].events.pop()
  await writeFile(state, JSON.stringify(records))
  service = start()
  origin = await ready()
  headers = await authenticate(context, origin)
  await page.setViewportSize({ width: 390, height: 844 })
  await page.goto(origin + '/#changes')
  await page.locator('.cr-detail .cr-tag.unknown').waitFor()
  const saved = await value()
  const review = btn('登记核实结果')
  assert(await review.isDisabled())
  await input('核实结论').selectOption('rolled_back')
  await input('核实依据').fill('合成演练确认未写入')
  await input('核实目标连接名').fill('wrong')
  assert(await review.isDisabled())
  await input('核实目标连接名').fill('sync_demo')
  await fits()
  await review.click()
  await page.locator('.cr-detail .cr-tag.reviewed').waitFor()
  await page.reload()
  await page.getByText('已回滚或未写入 · 合成演练确认未写入').waitFor()
  assert.equal(await value(), saved)
  assert.equal(await btn('预览回滚').count(), 0)
  await fits()
  // The MySQL session notice must also be visible on narrow screens.
  const mysql = { id: 'fixture_mysql', name: 'clock', kind: 'mysql', database: 'fixture', writable: true }
  await mockSources(page, origin, [mysql])
  await page.route(origin + '/api/sources/' + mysql.id + '/schema', (route) => route.fulfill({ json: [] }))
  await page.route(origin + '/api/changes', (route) =>
    route.fulfill({
      json: {
        ...report,
        orders: [
          {
            ...report.orders[0],
            kind: mysql.kind,
            name: mysql.name,
            matchColumns: 'sampled_at',
            keyed: false,
            matched: 1,
          },
        ],
      },
    }),
  )
  await page.reload()
  const summary = page.locator('.cr-detail .cr-risk')
  await summary.getByText('UTC (+00:00)').waitFor()
  await summary.getByText('sampled_at').waitFor()
  assert.match(await summary.innerText(), /条件命中\s*1 行/)
  await fits()
  await btn('工作台').click()
  await page.locator('.source-picker').click()
  await page.locator('.toolbar .popup button').filter({ hasText: mysql.name }).click()
  await page.locator('.source-picker').getByText('UTC', { exact: true }).waitFor()
  assert.deepEqual(errors, [])
  console.log(
    'OK: SQL blocking, preview, approval key, confirmation, backup, rollback, rejection, scheduled execution, interrupted order review, filters and mobile',
  )
} finally {
  await browser?.close()
  await stop()
  await rm(dir, { recursive: true, force: true })
}
