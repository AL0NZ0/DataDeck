import { randomUUID } from 'node:crypto'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-team-'))
const password = randomUUID(),
  memberPassword = randomUUID()
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
  stdio: ['ignore', 'pipe', 'inherit'],
  env: {
    ...Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('DATADECK_'))),
    DATADECK_TEAM_REQUIRED: 'true',
    DATADECK_ADMIN_PASSWORD: password,
  },
})
let browser
try {
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(15000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const errors = []
  const open = async () => {
    const p = await browser.newPage({ viewport: { width: 1440, height: 940 } })
    p.setDefaultTimeout(8000)
    p.on('pageerror', (e) => errors.push(e.message))
    await p.goto(origin + '/#team')
    return p
  }
  const btn = (p, name) => p.getByRole('button', { name, exact: true })
  const shot = async (p, name) => {
    await p.screenshot({ path: 'test-results/team-' + name + '.png', animations: 'disabled' })
    assert(await p.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
  }
  async function login(p, name, pass) {
    await p.getByLabel('账号', { exact: true }).fill(name)
    await p.getByLabel('密码', { exact: true }).fill(pass)
    await btn(p, '登录').click()
    await p.getByTitle('我的账号').waitFor()
  }
  const admin = await open()
  await btn(admin, '登录').waitFor()
  await shot(admin, 'login')
  await login(admin, 'admin', password)
  await btn(admin, '添加成员').click()
  await admin.getByLabel('成员账号').fill('reader')
  await admin.getByLabel('初始密码').fill(memberPassword)
  await admin.getByLabel('成员角色').selectOption('analyst')
  await admin.getByLabel(/shop_demo/).check()
  await btn(admin, '保存成员').click()
  await admin.locator('.team-row').filter({ hasText: 'reader' }).waitFor()
  await shot(admin, 'users')
  await admin.reload()
  await btn(admin, '编辑').waitFor()
  const p = await open()
  await login(p, 'reader', memberPassword)
  await p.getByText('只读工作台').waitFor()
  await p.getByLabel('生成查询').selectOption({ label: 'products' })
  await btn(p, '运行查询').click()
  await p.locator('.data-grid tbody tr').first().waitFor()
  assert.equal(await p.locator('select[aria-label="当前数据源"] option').count(), 1)
  assert.equal(await p.getByText('添加成员').count(), 0)
  await shot(p, 'query')
  const run = async (text) => {
    await p.locator('.team-code .cm-content').click()
    await p.keyboard.press(process.platform === 'darwin' ? 'Meta+a' : 'Control+a')
    await p.keyboard.insertText(text)
    await btn(p, '运行查询').click()
  }
  const results = p.locator('.team-result')
  const rows = results.locator('.data-grid tbody tr')
  await run('SELECT id FROM orders LIMIT 85')
  await results.getByText('85 行', { exact: true }).waitFor()
  await results.locator('th button').first().click()
  await results.getByTitle('筛选结果').click()
  await results.getByTitle('下一页').click()
  assert.equal(await rows.count(), 35)
  await run('SELECT 1 AS single')
  await results.getByText('single', { exact: true }).waitFor()
  assert.equal(await rows.count(), 1)
  assert.equal(await rows.locator('td').last().textContent(), '1')
  assert.equal(await results.locator('th[aria-sort]').count(), 0)
  assert.equal(await results.getByPlaceholder('筛选结果').count(), 0)
  const invalid = 'SELECT * FROM missing_member_fixture'
  await run(invalid)
  await results.locator('.query-error').waitFor()
  assert.equal(await results.locator('.messages pre').textContent(), invalid)
  await run('SELECT 1 AS single')
  await rows.first().waitFor()
  await p.setViewportSize({ width: 390, height: 844 })
  await shot(p, 'mobile')
  await btn(admin, '编辑').click()
  await admin.getByLabel('成员角色').selectOption('observer')
  await btn(admin, '保存成员').click()
  await admin.getByText('观察员', { exact: true }).waitFor()
  await p.reload()
  await login(p, 'reader', memberPassword)
  await p.getByText('监控概览').waitFor()
  await p.locator('.team-values b').first().waitFor()
  assert.equal(await btn(p, '运行查询').count(), 0)
  await p.getByTitle('我的账号').click()
  const nextPassword = randomUUID()
  await p.getByLabel('当前密码', { exact: true }).fill(memberPassword)
  await p.getByLabel('新密码', { exact: true }).fill(nextPassword)
  await p.getByLabel('再次输入新密码', { exact: true }).fill(nextPassword)
  await btn(p, '修改密码').click()
  await btn(p, '登录').waitFor()
  await login(p, 'reader', nextPassword)
  await p.getByTitle('我的账号').click()
  await btn(p, '退出登录').click()
  await btn(p, '登录').waitFor()
  await btn(admin, '操作审计').click()
  await admin.getByText('POST /api/team/logout').first().waitFor()
  await shot(admin, 'audit')
  await admin.setViewportSize({ width: 390, height: 844 })
  await shot(admin, 'audit-mobile')
  await admin.getByTitle('我的账号').click()
  await btn(admin, '退出登录').click()
  await btn(admin, '登录').waitFor()
  assert.deepEqual(errors, [])
  console.log(
    'OK: login, assigned source, analyst query and result reset, role change, observer metrics, password rotation, audit, mobile, logout',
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
