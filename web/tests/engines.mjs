import { adminEnv, authenticate } from './admin.mjs'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'
import assert from 'node:assert/strict'

const dir = await mkdtemp(join(tmpdir(), 'dd-engines-'))
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
  stdio: ['ignore', 'pipe', 'inherit'],
  env: adminEnv,
})
let browser
try {
  const origin = String(
    (await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0],
  ).match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const page = await browser.newPage({ viewport: { width: 1340, height: 890 } })
  const headers = await authenticate(page.context(), origin)
  page.setDefaultTimeout(7500)
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  const kinds = ['clickhouse', 'doris', 'elasticsearch', 'mongodb', 'rabbitmq', 'rocketmq', 'kafka']
  const fixtures = kinds.map((kind) => ({
    id: 'test-' + kind,
    name: 'Test ' + kind,
    kind,
    database: 'example',
    demo: false,
    writable: kind === 'kafka',
  }))
  const result = (rows, cols = ['name', 'count']) => ({
    rows,
    columns: cols.map((name) => ({ name, type: 'String' })),
    elapsed: 13,
    truncated: false,
  })
  const rules = []
  const original = await (await page.request.get(origin + '/api/alerts', { headers })).json()
  const queries = []
  const routeLog = []
  const vhost = 'team /"\\;?#'
  const exchange = '订单 /"\\;?#'
  const scopedBindings = 'LIST BINDINGS ' + JSON.stringify(vhost) + ' ' + JSON.stringify(exchange)
  await page.route('**/api/**', async (route) => {
    const r = route.request()
    const path = new URL(r.url()).pathname.slice(5)
    const done = (json) => route.fulfill({ json })
    if (path === 'sources' && r.method() === 'GET')
      return done([...(await (await route.fetch()).json()), ...fixtures])
    if (path.startsWith('live/test-'))
      return done({
        at: new Date().toISOString(),
        values: { latency: 1 },
        history: [],
        issues: {},
        sessions: [],
        locks: [],
        slow: [],
      })
    if (path.startsWith('diagnostics/test-')) {
      routeLog.push(path)
      const [, kind, view] = path.split('/')
      if (view === 'capacity' && kind === 'test-elasticsearch')
        return done(result([['logs-test', 22]], ['index', 'store_bytes']))
      return done(result(Array.from({ length: 27 }, (_, i) => [kind + '-' + view + '-' + i, i])))
    }
    if (path === 'sources/test-elasticsearch/es-logs') {
      const q = r.postDataJSON()
      assert.equal(r.method(), 'POST')
      assert.equal(q.index, 'logs-test')
      assert.equal(q.keyword, 'fixture')
      assert.equal(q.timeField, '@timestamp')
      assert.equal(q.field, 'message')
      assert.equal(Date.parse(q.end) - Date.parse(q.start), 15 * 60000)
      return done(result([['log-fixture']], ['message']))
    }
    if (path === 'query' && r.postDataJSON().source.startsWith('test-')) {
      const q = r.postDataJSON()
      queries.push(q)
      if (q.text === 'TOPICS') return done(result([['sample-topic', 2]], ['Topic', 'Partitions']))
      if (q.text === 'LIST QUEUES') return done(result([['queue/a', 'v host']], ['name', 'vhost']))
      if (q.text.startsWith('ALTER TOPIC ')) {
        assert.equal(q.text, 'ALTER TOPIC sample-topic PARTITIONS 3')
        if (!q.token)
          return done({ token: 'test-ticket', kafkaTopic: { id: 'fixture-topic-id', partitions: 2 } })
        assert.equal(q.token, 'test-ticket')
        assert.equal(q.confirm, 'Test kafka')
        return done(result([['已回读']], ['结果']))
      }
      if (q.text === 'LIST EXCHANGES')
        return done(
          result(
            [
              ['orders', 'v host'],
              ['', 'v host'],
            ],
            ['name', 'vhost'],
          ),
        )
      const bindingColumns = ['source', 'vhost', 'destination']
      if (q.text === 'LIST BINDINGS') return done(result([['other', 'v host', 'unrelated']], bindingColumns))
      if (q.text === 'LIST BINDINGS "v host" "orders"') {
        assert.equal(q.limit, 500)
        const rows = Array.from({ length: q.limit }, (_, i) => ['orders', 'v host', 'target-q-' + i])
        return done({ ...result(rows, bindingColumns), truncated: true })
      }
      if (q.text === 'LIST BINDINGS "v host" ""')
        return done(result([['', 'v host', 'implicit-q']], bindingColumns))
      if (q.text === scopedBindings) return done(result([[exchange, vhost, 'scoped-q']], bindingColumns))
      if (q.text === 'GROUPS') return done(result([['consumer-a', 1]]))
      return done(result([[q.text, 2]]))
    }
    if (path === 'alerts' && r.method() === 'POST') {
      const config = r.postDataJSON()
      const actual = fixtures.find((f) => f.id === config.source)
      const id = 'rule-' + rules.length
      const trend = [1, 3, null, 4, 2].map((value, i) => ({
        at: new Date(Date.now() - (4 - i) * 10000).toISOString(),
        value,
      }))
      rules.push({
        ...config,
        id,
        kind: actual.kind,
        sourceName: actual.name,
        last: trend.at(-1).at,
        trend,
        value: 2,
      })
      return done({ id })
    }
    if (path === 'alerts' && r.method() === 'GET') return done({ ...original, rules })
    if (path.startsWith('sources/test-') && path.endsWith('/schema')) return done([])
    return route.continue()
  })
  const button = (name) => page.getByRole('button', { name, exact: true })
  const fits = async () =>
    assert(
      await page.evaluate(
        () =>
          document.documentElement.scrollWidth <= innerWidth &&
          [...document.querySelectorAll('.page-inner,.alert-rule,.engine-panel')].every(
            (el) => el.scrollWidth <= el.clientWidth + 1,
          ),
      ),
    )
  const choose = async (kind) => {
    await page
      .locator('.live-controls select')
      .first()
      .selectOption('test-' + kind)
    await button('引擎诊断').click()
  }
  const text = (s) => page.locator('.engine-scroll').getByText(s, { exact: true })
  if (process.env.DATADECK_ICON_PREVIEW) await mkdir('test-results', { recursive: true })
  await page.goto(origin + '/#sources')
  const ports = {
    mysql: 3306,
    postgres: 5432,
    redis: 6379,
    clickhouse: 9000,
    kafka: 9092,
    doris: 9030,
    elasticsearch: 9200,
    mongodb: 27017,
    rabbitmq: 15672,
    rocketmq: 9876,
  }
  const picker = page.getByRole('group', { name: '数据库和中间件类型' })
  const marks = picker.locator('svg[data-engine]')
  const keys = await page
    .locator('svg[data-engine="sqlite"]')
    .first()
    .evaluate((el) => el.innerHTML)
  for (const [name, width] of [
    ['新建资产', 1340],
    ['新建连接', 390],
  ]) {
    await page.setViewportSize({ width, height: 844 })
    await button(name).click()
    await picker.waitFor()
    const shapes = await marks.evaluateAll((icons) =>
      icons.map((icon) => ({
        kind: icon.dataset.engine,
        art: icon.innerHTML,
        drawn:
          icon.getBBox().width > 0 && icon.getBBox().height > 0 && icon.getBoundingClientRect().width >= 18,
      })),
    )
    assert.deepEqual(shapes.map((s) => s.kind).sort(), Object.keys(ports).sort())
    assert.equal(new Set([keys, ...shapes.map((s) => s.art)]).size, 11)
    assert(shapes.every((s) => s.drawn))
    for (const [kind, port] of Object.entries(ports)) {
      const option = picker
        .getByRole('button')
        .filter({ has: page.locator('svg[data-engine="' + kind + '"]') })
      await option.press('Enter')
      assert.equal(await option.getAttribute('aria-pressed'), 'true')
      assert.equal(await picker.getByRole('button', { pressed: true }).count(), 1)
      assert.equal(await page.getByLabel('端口', { exact: true }).inputValue(), String(port))
    }
    for (const w of [width, 390, 320]) {
      await page.setViewportSize({ width: w, height: 844 })
      assert(
        await picker.evaluate((el) =>
          [el, ...el.querySelectorAll('button')].every((item) => item.scrollWidth <= item.clientWidth + 1),
        ),
        name + ' at ' + w,
      )
      if (process.env.DATADECK_ICON_PREVIEW)
        await picker.screenshot({ path: 'test-results/icons-' + name + '-' + w + '.png' })
    }
    await page.keyboard.press('Escape')
    await picker.waitFor({ state: 'hidden' })
  }
  await page.setViewportSize({ width: 1340, height: 890 })
  console.log(
    'OK: 11 distinct engine marks, asset and connection pickers, keyboard, ports and narrow screens',
  )
  await page.goto(origin + '/#live')
  for (const [kind, views] of Object.entries({
    clickhouse: { slow: '慢查询排行', merges: 'Merge 积压', mutations: 'Mutation 异常', capacity: '表容量' },
    doris: { frontends: 'FE 健康', backends: 'BE 健康', tablets: 'Tablet 健康', loads: '导入任务' },
    mongodb: { replica: '副本集健康', slow: '慢操作', indexes: '索引使用' },
    elasticsearch: { nodes: '节点用量', shards: '异常分片', capacity: '索引容量' },
  })) {
    await choose(kind)
    for (const [id, label] of Object.entries(views)) {
      await button(label).click()
      await text(
        kind === 'elasticsearch' && id === 'capacity' ? 'logs-test' : 'test-' + kind + '-' + id + '-0',
      ).waitFor()
      assert.equal(routeLog.at(-1), 'diagnostics/test-' + kind + '/' + id)
    }
  }
  await button('Mapping').click()
  await text('MAPPING logs-test').waitFor()
  await button('索引容量').click()
  await button('日志').click()
  await page.getByLabel('关键词').fill('fixture')
  await button('查询日志').click()
  await text('log-fixture').waitFor()
  await button('节点用量').click()
  await button('下一页').click()
  await text('test-elasticsearch-nodes-26').waitFor()
  await page.getByLabel('筛选当前结果').fill('nodes-17')
  await text('test-elasticsearch-nodes-17').waitFor()
  assert.equal(await page.locator('.engine-scroll tbody tr').count(), 1)
  await choose('rocketmq')
  await button('消费进度').click()
  await text('LAG consumer-a').waitFor()
  await choose('kafka')
  await button('管理').click()
  await button('预览命令').click()
  await page.locator('pre.topic-preview').waitFor()
  await page.getByText('fixture-topic-id', { exact: true }).waitFor()
  assert.equal(await page.locator('.topic-preview').textContent(), 'ALTER TOPIC sample-topic PARTITIONS 3')
  await page.getByLabel('输入完整连接名确认').fill('Wrong')
  assert(await button('确认执行').isDisabled())
  await page.getByLabel('输入完整连接名确认').fill('Test kafka')
  await button('确认执行').click()
  await page.getByText('已回读', { exact: true }).waitFor()
  await text('sample-topic').waitFor()
  assert.deepEqual(
    queries.filter((q) => q.text.startsWith('ALTER TOPIC ')).map((q) => q.token),
    [undefined, 'test-ticket'],
  )
  assert.equal(queries.at(-1).text, 'TOPICS')
  await button('分区').click()
  await text('DESCRIBE sample-topic').waitFor()
  await button('返回Topic 管理').click()
  await button('消息').click()
  await text('MESSAGES sample-topic LIMIT 20').waitFor()
  await button('消费组').click()
  await button('消费进度').click()
  await text('LAG "consumer-a"').waitFor()
  await choose('rabbitmq')
  await button('队列详情').click()
  await text('SHOW QUEUE "v host" "queue/a"').waitFor()
  await button('交换机').click()
  await button('查看绑定').first().click()
  await text('target-q-0').waitFor()
  await page.getByText(/500 条 · 已达返回上限/).waitFor()
  await button('下一页').click()
  await text('target-q-25').waitFor()
  assert.equal(await text('unrelated').count(), 0)
  await button('返回交换机').click()
  await button('查看绑定').last().click()
  await text('implicit-q').waitFor()
  assert.equal(await page.getByText(/已达返回上限/).count(), 0)
  await button('绑定关系').click()
  await text('unrelated').waitFor()
  await page.setViewportSize({ width: 390, height: 844 })
  await page.getByLabel('源交换机范围').selectOption('named')
  await page.getByLabel('源交换机名称').fill(exchange)
  assert.equal(await page.getByLabel('限定 vhost').evaluate((el) => el.checkValidity()), false)
  await page.getByLabel('限定 vhost').fill(vhost)
  await button('查询绑定').click()
  await text('scoped-q').waitFor()
  await fits()
  await page.getByLabel('源交换机范围').selectOption('default')
  await page.getByLabel('限定 vhost').fill('v host')
  await button('查询绑定').click()
  await text('implicit-q').waitFor()
  await button('清除范围').click()
  await text('unrelated').waitFor()
  assert.equal(await page.getByLabel('源交换机范围').inputValue(), 'all')
  await fits()
  await button('告警中心').click()
  const form = page.locator('.alert-form')
  for (const [kind, metric, scope] of [
    ['kafka', 'groupLag', { group: 'workers', topic: 'sample-topic' }],
    ['rocketmq', 'deadLetters', { group: 'retry', deadLetters: true }],
    ['rabbitmq', 'queueConsumers', { vhost: 'v host', queue: 'queue/a' }],
    ['elasticsearch', 'nodeDiskUsedPercent', { node: 'node-one' }],
  ]) {
    await button('新建规则').click()
    await form.getByLabel('规则名称').fill(kind + '-rule')
    await form.getByLabel('监控连接').selectOption('test-' + kind)
    await form.getByLabel('监控指标').selectOption(metric)
    for (const [field, value] of Object.entries(scope))
      if (typeof value === 'string') await form.locator('[name="' + field + '"]').fill(value)
    await button('保存规则').click()
    await page.getByText(kind + '-rule', { exact: true }).waitFor()
    assert.deepEqual(rules.at(-1).scope, scope)
  }
  assert.equal(await page.getByRole('img', { name: /4 个有效采样点/ }).count(), 4)
  await fits()
  assert.deepEqual(errors, [])
  console.log(
    'OK: 7 engines, 14 detail views, ES logs, Kafka confirmation, RabbitMQ bindings, scoped alert targets, trend gaps, pagination, mobile and connection switches',
  )
} finally {
  await browser?.close()
  if (service.exitCode === null && service.signalCode === null) {
    const stopped = once(service, 'exit')
    service.kill('SIGINT')
    await stopped
  }
  await rm(dir, { recursive: true, force: true })
}
