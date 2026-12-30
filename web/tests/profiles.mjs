import { adminEnv, authenticate } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import { randomBytes } from 'node:crypto'
import { mkdir, mkdtemp, rm, readFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { chromium } from 'playwright-core'

const docker = (args, opts = {}) => {
  const p = spawnSync('docker', ['--context', 'orbstack', ...args], {
    encoding: 'utf8',
    timeout: 15000,
    ...opts,
  })
  assert.equal(p.status, 0, 'Docker ' + args[0] + ' failed')
  return p.stdout.trim()
}
assert(
  docker(['context', 'inspect', 'orbstack', '--format', '{{.Endpoints.docker.Host}}']).startsWith('unix://'),
)
const dir = await mkdtemp(join(tmpdir(), 'datadeck-profiles-'))
const state = join(dir, 'state')
const secret = randomBytes(20).toString('hex')
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('DATADECK_')))
await mkdir('test-results', { recursive: true })
let service, db, browser, page, origin
const errors = []
async function stop() {
  if (service && service.exitCode === null && service.signalCode === null) {
    const exit = once(service, 'exit')
    service.kill('SIGINT')
    await exit
  }
}
let headers
async function start() {
  service = spawn('../datadeck', ['-port', '0', '-sync-state', state], {
    env: adminEnv,
    stdio: ['ignore', 'pipe', 'inherit'],
  })
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  const context = await browser.newContext({ viewport: { width: 1440, height: 960 } })
  page = await context.newPage()
  headers = await authenticate(page.context(), origin)
  page.setDefaultTimeout(9000)
  page.on('pageerror', (e) => errors.push(e.message))
  await page.goto(origin + '/#sources')
  await button('新建资产').waitFor()
}
const button = (name, view = page) => view.getByRole('button', { name, exact: true })
const card = (view = page) => view.locator('.profile-item').filter({ hasText: '订单库' })
const field = (name) => page.getByRole('dialog').getByLabel(name, { exact: true })
const fits = async () =>
  assert(
    await page.evaluate(() =>
      [...document.querySelectorAll('main.page,.profiles,.profile-item,dialog[open],.profile-editor')].every(
        (el) => el.scrollWidth <= el.clientWidth + 1,
      ),
    ),
  )
const read = async (name) => {
  const r = await page.request.get(origin + '/api/' + name, { headers })
  assert(r.ok())
  const data = await r.json()
  assert(!JSON.stringify(data).includes(secret))
  return data
}
async function checkDisconnect(src) {
  const second = await page.context().newPage()
  second.setDefaultTimeout(9000)
  second.on('pageerror', (e) => errors.push(e.message))
  await second.goto(origin + '/#sources')
  await card(second).getByText('已连接').waitFor()
  await card(second).getByRole('button', { name: '打开工作台' }).click()
  await second.locator('.cm-content').click()
  await second.keyboard.insertText('SELECT 17')
  await button('数据源', second).click()
  await card(second).getByText('已连接').waitFor()

  // Let the server disconnect first, but hold its response until another
  // tab has been created and edited in the initiating window.
  const url = origin + '/api/sources/' + src.id
  const started = Promise.withResolvers()
  const gate = Promise.withResolvers()
  await page.route(url, async (route) => {
    if (route.request().method() !== 'DELETE') return route.continue()
    const response = await route.fetch()
    started.resolve(response.ok())
    await gate.promise
    await route.fulfill({ response })
  })
  const tabs = page.locator('.tab-strip .tab')
  const before = await tabs.count()
  try {
    await card().getByRole('button', { name: '断开', exact: true }).click()
    await button('确认').click()
    assert(await Promise.race([started.promise, sleep(9000, false, { ref: false })]), 'disconnect failed')
    await button('工作台').click()
    await page.getByTitle('新建查询').click()
    await page.locator('.cm-content').click()
    await page.keyboard.insertText('SELECT 42')
  } finally {
    gate.resolve()
  }
  await page.locator('.toast').filter({ hasText: '已断开' }).waitFor()
  await page.unroute(url)
  assert.equal(await tabs.count(), before + 1)
  assert.equal(await page.locator('.cm-content').textContent(), 'SELECT 42')

  await button('工作台', second).click()
  await second.locator('.workspace').filter({ hasText: '已断开' }).waitFor()
  await second.locator('.toolbar .run:disabled').waitFor()
  assert.equal(await second.locator('.cm-content').textContent(), 'SELECT 17')
  await button('数据源', second).click()
  await card(second)
    .getByText(/未连接/)
    .waitFor()
  await button('数据源').click()
  await card().getByRole('button', { name: '连接', exact: true }).click()
  await card().getByText('已连接').waitFor()
  await button('工作台', second).click()
  await button('数据源', second).click()
  await card(second).getByText('已连接').waitFor()
  await button('工作台', second).click()
  await second.locator('.toolbar .run:disabled').waitFor()
  await button('选择数据源', second).click()
  await second.locator('.toolbar .popup button').filter({ hasText: '订单库' }).click()
  await second.locator('.toolbar .run:enabled').waitFor()
  assert.equal(await second.locator('.cm-content').textContent(), 'SELECT 17')
  await second.close()
}
async function checkMiddlewareProfiles() {
  await page.setViewportSize({ width: 1440, height: 960 })
  const dialog = page.getByRole('dialog')
  await button('新建资产').click()
  for (const name of ['ClickHouse', 'SelectDB / Doris', 'MySQL']) {
    await button(name).click()
    await field('只读模式').click()
    const warning = await dialog.innerText()
    assert.equal(warning.includes('执行前自动备份'), name === 'MySQL')
    assert.equal(warning.includes('自动备份与一键回滚'), name !== 'MySQL')
  }
  await button('取消').click()

  await page.route('**/api/test', (route) =>
    route.fulfill({ status: 400, json: { error: '不应发起未提供凭据的测试请求' } }),
  )
  const item = (name) => page.locator('.profile-item').filter({ hasText: '合成-' + name })
  for (const [engine, account] of [
    ['Kafka', 'Kafka/SASL 用户名'],
    ['RabbitMQ', '用户名'],
    ['MongoDB', '用户名（可选）'],
    ['Elasticsearch', '用户名（可选）'],
    ['RocketMQ', 'AccessKey（可选）'],
    ['Kafka', ''],
  ]) {
    const name = account ? engine : '匿名'
    await button('新建资产').click()
    await button(engine).click()
    await field('连接名称').fill('合成-' + name)
    await field('主机地址').fill('fixture.invalid')
    if (account) {
      if (engine === 'Kafka') await field('SASL 认证').selectOption('scram-sha-256')
      await field(account).fill('reader')
      const password = dialog.locator('input[type=password]')
      assert.equal(await password.inputValue(), '')
      await button('测试连接').click()
      await dialog.getByText(engine === 'RocketMQ' ? '请输入 SecretKey' : '请输入密码').waitFor()
      if (engine === 'RabbitMQ') await password.fill(secret)
    }
    assert(await field('服务启动时自动连接').isDisabled())
    const request = page.waitForRequest((r) => r.method() === 'POST' && r.url() === origin + '/api/profiles')
    await button('保存资产').click()
    assert(!(await request).postDataJSON().password)
    await item(name)
      .getByText(account ? '需本次密码' : '无认证', { exact: true })
      .waitFor()
  }
  const saved = (await read('profiles')).filter((p) => p.name.startsWith('合成-'))
  assert.equal(saved.length, 6)
  assert(saved.every((p) => !p.hasPassword && !p.startup))
  // Never send probes to the synthetic broker. Check only the chosen IDs and
  // whether the operator supplied a secret, without retaining its contents.
  const probes = []
  await page.route('**/api/profiles/*/check', async (route) => {
    const req = route.request()
    const id = req.url().split('/').at(-2)
    probes.push([saved.find((p) => p.id === id)?.name, req.postDataJSON().password === secret])
    await route.fulfill({ json: {} })
  })
  await page.getByLabel('名称、主机、负责人、标签').fill('合成-')
  await button('批量检测').click()
  await dialog.getByText(/跳过 5 条/).waitFor()
  const batch = page.waitForResponse('**/api/profiles/*/check')
  await button('确认').click()
  await batch
  await item('RabbitMQ').getByRole('button', { name: '检测', exact: true }).click()
  const prompt = field('合成-RabbitMQ · 本次密码')
  assert(await prompt.evaluate((input) => input.required))
  await prompt.fill(secret)
  const individual = page.waitForResponse('**/api/profiles/*/check')
  await button('确认').click()
  await individual
  assert.deepEqual(probes, [
    ['合成-匿名', false],
    ['合成-RabbitMQ', true],
  ])
}
try {
  db = docker(
    [
      'run',
      '--detach',
      '--rm',
      '--pull=never',
      '--publish',
      '127.0.0.1::5432',
      '--env',
      'POSTGRES_PASSWORD',
      'postgres:16-alpine',
    ],
    { env: { ...env, POSTGRES_PASSWORD: secret } },
  )
  const port = docker(['port', db, '5432/tcp']).match(/^127\.0\.0\.1:(\d+)$/)?.[1]
  assert(port)
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  await start()
  await button('新建资产').click()
  await button('PostgreSQL').click()
  await field('连接名称').fill('订单库')
  await field('主机地址').fill('127.0.0.1')
  await field('端口').fill(port)
  await field('用户名').fill('postgres')
  await field('数据库名').fill('postgres')
  await field('业务系统').fill('订单')
  await field('所属项目').fill('交易中心')
  await field('负责人').fill('值班组')
  await field('标签').fill('交易,主库')
  await page.getByRole('combobox', { name: '环境分组' }).selectOption('prod')
  await page.getByLabel('TLS 验证').click()
  assert(await page.getByLabel('只读模式').isDisabled())
  assert.equal(await page.getByLabel('只读模式').getAttribute('aria-checked'), 'true')
  await fits()
  await page.screenshot({ path: 'test-results/profile-form.png' })
  await field('密码').fill(secret)
  await field('加密保存密码').check()
  await field('服务启动时自动连接').check()
  await field('连接成功后恢复已启用的告警').check()
  await button('保存资产').click()
  await card().waitFor()
  const [p] = await read('profiles')
  assert(p.hasPassword && p.startup && p.restoreAlerts && !p.writable)
  const raw = await readFile(state + '.profiles.json', 'utf8')
  assert(!raw.includes(secret) && !raw.includes('订单库') && !raw.includes('127.0.0.1'))
  const until = Date.now() + 25000
  while (
    spawnSync(
      'docker',
      ['--context', 'orbstack', 'exec', db, 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres'],
      { stdio: 'ignore' },
    ).status !== 0
  ) {
    assert(Date.now() < until)
    await sleep(300)
  }
  await button('批量检测').click()
  await button('确认').click()
  await card().getByText('可达 · 未连接').waitFor()
  await card().getByRole('button', { name: '连接', exact: true }).click()
  await card().getByText('已连接').waitFor()
  const first = (await read('sources')).find((s) => s.profileId === p.id)
  assert(first && !first.writable)
  await checkDisconnect(first)
  const src = (await read('sources')).find((s) => s.profileId === p.id)
  assert(src && !src.writable && src.id !== first.id)
  await card().getByRole('button', { name: '告警配置' }).click()
  assert.equal(await field('监控连接').inputValue(), src.id)
  await field('规则名称').fill('主库可用性')
  await button('保存规则').click()
  await page.locator('article').waitFor()
  await page.context().close()
  await stop()
  await start()
  await card().getByText('已连接').waitFor()
  const [rule] = (await read('alerts')).rules
  assert(rule.enabled && rule.source !== src.id)
  await button('批量导入').click()
  const csv =
    '连接名称,引擎,环境,主机,端口,数据库,用户名,TLS,业务系统,项目,负责人,标签,备注\n缓存服务,redis,测试,example.invalid,6379,0,,是,订单,缓存,开发组,只读,示例'
  await page
    .locator('input[type=file]')
    .setInputFiles({ name: 'demo.csv', mimeType: 'text/csv', buffer: Buffer.from(csv) })
  await button('确认导入').waitFor()
  assert.equal((await read('profiles')).length, 1)
  await button('确认导入').click()
  await page.getByText('缓存服务', { exact: true }).waitFor()
  await fits()
  await page.screenshot({ path: 'test-results/profiles.png' })
  await page.setViewportSize({ width: 390, height: 844 })
  await fits()
  await page.screenshot({ path: 'test-results/profiles-mobile.png' })
  await card().getByRole('button', { name: '编辑' }).click()
  await fits()
  await field('负责人').fill('新组')
  await button('保存资产').click()
  await card().getByText('新组').waitFor()
  await card().getByRole('button', { name: '编辑' }).click()
  await field('连接成功后恢复已启用的告警').uncheck()
  await button('保存资产').click()
  await page.getByText('告警规则 · 主库可用性').waitFor()
  await page.getByText('下次连接不再自动恢复该规则').waitFor()
  await fits()
  const changed = await page.request.post(origin + '/api/alerts/' + rule.id + '/mute', {
    headers,
    data: { minutes: 15 },
  })
  assert(changed.ok())
  await button('确认保存').click()
  await page.getByText(/请重新预览/).waitFor()
  assert((await read('profiles')).find((item) => item.id === p.id).restoreAlerts)
  await button('重新预览').click()
  await button('确认保存').click()
  await page.getByRole('dialog').waitFor({ state: 'detached' })
  assert(!(await read('profiles')).find((item) => item.id === p.id).restoreAlerts)
  await card().getByRole('button', { name: '巡检' }).click()
  assert.equal(await page.getByLabel('巡检连接').inputValue(), rule.source)
  await button('数据源').click()
  await card().getByRole('button', { name: '备份' }).click()
  await page.locator('.db-select select').first().waitFor()
  assert.equal(await page.locator('.db-select select').first().inputValue(), rule.source)
  await button('数据源').click()
  await card().getByRole('button', { name: '断开', exact: true }).click()
  await button('确认').click()
  await card().getByTitle('删除资产').click()
  await page.getByText('告警规则 · 主库可用性').waitFor()
  await fits()
  await button('确认删除').click()
  await card().waitFor({ state: 'detached' })
  assert.equal((await read('profiles')).length, 1)
  await checkMiddlewareProfiles()
  assert.deepEqual(errors, [])
  console.log(
    'OK: isolated PG asset, multi-window disconnect and drafts, write guard, encryption, probes, restart with alerts, import preview, mobile, shortcuts, middleware prompts, anonymous batch and backup warnings',
  )
} finally {
  await browser?.close()
  await stop()
  if (db) docker(['stop', '--time', '3', db])
  await rm(dir, { recursive: true, force: true })
}
