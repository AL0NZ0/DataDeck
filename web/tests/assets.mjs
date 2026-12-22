import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'

// The asset store is the persistence layer for the whole platform: if a saved
// connection does not come back after a restart, alerts and sync tasks silently
// stay idle. This covers save, encrypt-at-rest, restart recovery, the four
// environment groups, bulk check, xlsx import, the production write guard and
// the shortcuts that hand a source to the other modules.
//
// A throwaway PostgreSQL container provides the one asset that is actually
// online, because the shortcuts and the health/version columns only render for
// a live connection.
const dockerArgs = ['--context', 'orbstack']
const docker = (args, opts = {}) => {
  const result = spawnSync('docker', [...dockerArgs, ...args], {
    encoding: 'utf8',
    timeout: 20000,
    ...opts,
  })
  assert.equal(result.status, 0, 'docker command failed: ' + args[0])
  return result.stdout.trim()
}
const canDocker = spawnSync('docker', [...dockerArgs, 'info'], { stdio: 'ignore', timeout: 8000 }).status === 0
const admin = randomBytes(18).toString('hex')
let pgID, pgPort

await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-assets-'))
const state = join(dir, 'tasks.json')
const args = ['-port', '0', '-sync-state', state]
const env = Object.fromEntries(
  Object.entries(process.env).filter(([key]) => !key.startsWith('DATADECK_')),
)
let service
let browser

async function start() {
  service = spawn('../datadeck', args, { stdio: ['ignore', 'pipe', 'inherit'], env })
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin, 'service did not print its address')
  return origin
}
async function stop() {
  service.kill('SIGTERM')
  await once(service, 'exit', { signal: AbortSignal.timeout(10000) })
}

// A minimal single-sheet workbook with inline strings, which is what Excel
// writes for hand-typed cells and what readXLSX is expected to understand.
function buildXLSX(rows) {
  const col = (n) => {
    let name = ''
    do {
      name = String.fromCharCode(65 + (n % 26)) + name
      n = Math.floor(n / 26) - 1
    } while (n >= 0)
    return name
  }
  const sheet =
    '<?xml version="1.0" encoding="UTF-8"?>' +
    '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>' +
    rows
      .map(
        (cells, r) =>
          `<row r="${r + 1}">` +
          cells
            .map(
              (v, c) =>
                v === ''
                  ? ''
                  : `<c r="${col(c)}${r + 1}" t="inlineStr"><is><t>${v
                      .replace(/&/g, '&amp;')
                      .replace(/</g, '&lt;')}</t></is></c>`,
            )
            .join('') +
          '</row>',
      )
      .join('') +
    '</sheetData></worksheet>'

  // Stored (no compression) zip entries keep the fixture readable and avoid
  // pulling in a zip writer dependency.
  const files = [
    { name: '[Content_Types].xml', data: '<?xml version="1.0"?><Types/>' },
    { name: 'xl/worksheets/sheet1.xml', data: sheet },
  ]
  const chunks = []
  const central = []
  let offset = 0
  const crcTable = Array.from({ length: 256 }, (_, n) => {
    let c = n
    for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1
    return c >>> 0
  })
  const crc32 = (buf) => {
    let c = 0xffffffff
    for (const b of buf) c = crcTable[(c ^ b) & 0xff] ^ (c >>> 8)
    return (c ^ 0xffffffff) >>> 0
  }
  for (const f of files) {
    const name = Buffer.from(f.name)
    const data = Buffer.from(f.data)
    const crc = crc32(data)
    const local = Buffer.alloc(30)
    local.writeUInt32LE(0x04034b50, 0)
    local.writeUInt16LE(20, 4)
    local.writeUInt16LE(0, 6) // stored
    local.writeUInt32LE(crc, 14)
    local.writeUInt32LE(data.length, 18)
    local.writeUInt32LE(data.length, 22)
    local.writeUInt16LE(name.length, 26)
    const at = offset
    chunks.push(local, name, data)
    offset += local.length + name.length + data.length
    const dir = Buffer.alloc(46)
    dir.writeUInt32LE(0x02014b50, 0)
    dir.writeUInt16LE(20, 4)
    dir.writeUInt16LE(20, 6)
    dir.writeUInt16LE(0, 8)
    dir.writeUInt32LE(crc, 16)
    dir.writeUInt32LE(data.length, 20)
    dir.writeUInt32LE(data.length, 24)
    dir.writeUInt16LE(name.length, 28)
    dir.writeUInt32LE(at, 42)
    central.push(dir, name)
  }
  const centralBuf = Buffer.concat(central)
  const end = Buffer.alloc(22)
  end.writeUInt32LE(0x06054b50, 0)
  end.writeUInt16LE(files.length, 8)
  end.writeUInt16LE(files.length, 10)
  end.writeUInt32LE(centralBuf.length, 12)
  end.writeUInt32LE(offset, 16)
  return Buffer.concat([...chunks, centralBuf, end])
}

try {
  if (canDocker) {
    pgID = docker([
      'run',
      '--detach',
      '--rm',
      '--pull=never',
      '--publish',
      '127.0.0.1::5432',
      '--env',
      'POSTGRES_PASSWORD=' + admin,
      'postgres:16-alpine',
    ])
    const address = docker(['port', pgID, '5432/tcp'])
    pgPort = Number(address.match(/^127\.0\.0\.1:(\d+)$/)?.[1])
    assert(pgPort > 0, 'expected a loopback-only fixture port')
    const deadline = Date.now() + 30000
    while (Date.now() < deadline) {
      const ready = spawnSync(
        'docker',
        [...dockerArgs, 'exec', pgID, 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres'],
        { stdio: 'ignore', timeout: 4000 },
      )
      if (ready.status === 0) break
      await new Promise((r) => setTimeout(r, 400))
    }
  }

  let origin = await start()
  const headers = { 'X-DataDeck': '1' }
  const request = async (method, path, data) => {
    const res = await fetch(origin + '/api/' + path, {
      method,
      headers: data ? { ...headers, 'Content-Type': 'application/json' } : headers,
      body: data ? JSON.stringify(data) : undefined,
    })
    return { ok: res.ok, status: res.status, body: await res.json() }
  }

  // --- Four environment groups always exist, even with an empty store.
  let book = (await request('GET', 'assets')).body
  assert.deepEqual(
    book.groups.map((g) => g.key),
    ['production', 'staging', 'testing', 'development'],
  )
  assert.deepEqual(
    book.groups.map((g) => g.name),
    ['生产', '预发', '测试', '开发'],
  )

  // --- Saved asset persists its secret encrypted, never in the clear.
  const created = await request('POST', 'assets', {
    name: '回归-离线库',
    kind: 'postgres',
    environment: 'production',
    host: '127.0.0.1',
    port: 1,
    user: 'app',
    database: 'orders',
    tls: false,
    writable: false,
    tags: ['核心'],
    business: '订单中心',
    project: '电商中台',
    owner: '阿洛',
    autoConnect: true,
    password: 'regression-secret',
  })
  assert(created.ok, JSON.stringify(created.body))
  assert.equal(created.body.asset.hasSecret, true)
  assert.equal(created.body.asset.secret, undefined, 'secret must not be returned')
  assert.equal(created.body.error, undefined, 'port 1 is unreachable, but saving must succeed')
  assert.equal(created.body.asset.business, '订单中心')
  assert.equal(created.body.asset.project, '电商中台')
  assert.equal(created.body.asset.health, 'offline')

  const raw = await readFile(join(dir, 'assets.json'), 'utf8')
  assert(!raw.includes('regression-secret'), 'assets.json must not contain the plaintext password')
  const key = await readFile(join(dir, 'secret.key'), 'utf8')
  assert(key.trim().length === 64, 'key file should hold a hex-encoded 32 byte key')

  // --- Production write access needs the explicit second confirmation.
  const refused = await request('POST', 'assets', {
    name: '回归-生产可写',
    kind: 'postgres',
    environment: 'production',
    host: '10.0.0.9',
    port: 5432,
    user: 'app',
    database: 'orders',
    writable: true,
  })
  assert.equal(refused.ok, false, 'production + writable must be rejected without confirmWrite')
  assert.match(refused.body.error, /生产环境默认只读/)
  const allowed = await request('POST', 'assets', {
    name: '回归-生产可写',
    kind: 'postgres',
    environment: 'production',
    host: '10.0.0.9',
    port: 5432,
    user: 'app',
    database: 'orders',
    writable: true,
    confirmWrite: true,
  })
  assert(allowed.ok, JSON.stringify(allowed.body))
  assert.equal(allowed.body.asset.writable, true)
  await request('DELETE', 'assets/' + allowed.body.asset.id)

  // --- Bulk import creates the rest, and rejects unknown environments.
  const csv =
    'name,kind,environment,host,port,user,database,tls,writable,tags,business,project,owner,note,autoConnect\n' +
    '回归-预发库,postgres,staging,10.0.0.2,5432,app,stage,true,false,报表|只读,报表中心,数据平台,张三,,false\n' +
    '回归-测试库,postgres,testing,10.0.0.3,5432,app,qa,true,false,测试,,,,\n'
  const imported = await fetch(origin + '/api/assets/import', {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'text/csv' },
    body: csv,
  })
  assert(imported.ok)
  const importedBody = await imported.json()
  assert.equal(importedBody.created, 2)
  const bad = await fetch(origin + '/api/assets/import', {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'text/csv' },
    body: 'name,kind,environment,host,port,user,database\n坏行,postgres,qa,1.1.1.1,5432,u,d\n',
  })
  const badBody = await bad.json()
  assert.equal(badBody.created, 0)
  assert.equal(badBody.problems.length, 1, 'an unknown environment must be reported per row')

  // --- Excel import lands in the same store as CSV.
  const xlsx = buildXLSX([
    ['name', 'kind', 'environment', 'host', 'port', 'user', 'database', 'business', 'project'],
    ['回归-开发库', 'mysql', 'development', '10.0.0.4', '3306', 'app', 'dev', '会员中心', '电商中台'],
  ])
  const xlsxRes = await fetch(origin + '/api/assets/import/xlsx', {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'application/octet-stream' },
    body: xlsx,
  })
  assert(xlsxRes.ok, 'a valid workbook should import')
  const xlsxBody = await xlsxRes.json()
  assert.equal(xlsxBody.created, 1)
  book = (await request('GET', 'assets')).body
  const fromSheet = book.assets.find((a) => a.name === '回归-开发库')
  assert(fromSheet, 'the xlsx row should be saved')
  assert.equal(fromSheet.environment, 'development')
  assert.equal(fromSheet.business, '会员中心')
  assert.equal(fromSheet.port, 3306)

  // --- One asset is genuinely online, so health and version can be asserted.
  // Without it the whole list is 离线 and the shortcuts never render.
  let liveName = ''
  let liveID = ''
  if (pgPort) {
    liveName = '回归-在线库'
    const live = await request('POST', 'assets', {
      name: liveName,
      kind: 'postgres',
      environment: 'testing',
      host: '127.0.0.1',
      port: pgPort,
      user: 'postgres',
      database: 'postgres',
      tls: false,
      writable: false,
      business: '回归测试',
      project: '平台自检',
      autoConnect: true,
      // autoConnect is about restarts; connect opens the source right away so
      // the health and version fields are populated in the response.
      connect: true,
      password: admin,
    })
    assert(live.ok, JSON.stringify(live.body))
    assert.equal(live.body.error, undefined, JSON.stringify(live.body))
  }

  if (pgPort) {
    book = (await request('GET', 'assets')).body
    const opened = book.assets.find((a) => a.name === liveName)
    assert.equal(opened.health, 'online', 'the fixture database is reachable')
    liveID = opened.sourceId
    assert(liveID, 'an online asset must expose the runtime source id')
    assert.match(opened.version, /^PostgreSQL /, 'the server version should be probed')
    assert(opened.lastLatencyMs >= 0)
  }

  // --- Grouping and labels survive a reload.
  book = (await request('GET', 'assets')).body
  assert.equal(book.assets.length, pgPort ? 5 : 4)
  const target = book.assets.find((a) => a.name === '回归-预发库')
  await request('POST', 'assets/bulk', {
    ids: [target.id],
    environment: 'production',
    owner: '运维组',
    addTags: ['待接入'],
  })
  book = (await request('GET', 'assets')).body
  const moved = book.assets.find((a) => a.id === target.id)
  assert.equal(moved.environment, 'production')
  assert.equal(moved.owner, '运维组')
  assert(moved.tags.includes('待接入') && moved.tags.includes('报表'))

  // --- Bulk check reports per-asset results instead of failing the request.
  const checked = await request('POST', 'assets/check', { ids: [target.id, fromSheet.id] })
  assert(checked.ok, JSON.stringify(checked.body))
  assert.equal(checked.body.total, 2)
  assert.equal(checked.body.ok, 0, 'both hosts are unreachable from the test machine')
  book = (await request('GET', 'assets')).body
  assert(
    book.assets.find((a) => a.id === target.id).lastError,
    'a failed check must record why it failed',
  )

  // --- Restart: assets are retried, failures are recorded, the live one returns.
  const total = pgPort ? 5 : 4
  await stop()
  origin = await start()
  book = (await request('GET', 'assets')).body
  assert(book.restore, 'a restore report should be published at startup')
  assert.equal(book.restore.total, total)
  assert.equal(book.restore.ok, pgPort ? 1 : 0, 'only the reachable asset reconnects')
  // failed lists failures only, and the two imported assets were never given a
  // password, so they are skipped rather than retried.
  assert.equal(book.restore.failed.length, 1, 'only assets with a stored password are retried')
  const restored = book.assets.find((a) => a.name === '回归-离线库')
  assert(restored.lastError, 'the failure reason must be visible in the list')
  assert.equal(restored.hasSecret, true, 'a failed restore must not drop the saved secret')
  if (pgPort) {
    const back = book.assets.find((a) => a.name === liveName)
    assert.equal(back.health, 'online', 'the live asset must reconnect on its own')
    assert.match(back.version, /^PostgreSQL /, 'the version survives the restart')
    // Runtime source ids are regenerated at startup, so the shortcut has to be
    // compared against the id the page currently serves.
    liveID = back.sourceId
    assert(liveID, 'the reconnected asset must expose its new source id')
  }

  // --- The page renders without console errors and groups by environment.
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const errors = []
  const context = await browser.newContext({ viewport: { width: 1440, height: 930 } })
  const page = await context.newPage()
  page.setDefaultTimeout(8000)
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('console', (m) => {
    if (m.type() === 'error') errors.push(m.text())
  })
  // The asset centre lives on the existing 数据源 page, so #sources must work.
  await page.goto(origin + '/#sources')
  await page.locator('.asset-card').first().waitFor()
  assert.equal(await page.locator('.asset-card').count(), total)
  assert((await page.locator('.asset-group').count()) >= 1, 'assets should be grouped')
  assert(
    (await page.locator('.asset-notice').first().innerText()).includes('自动重连'),
    'the restore report should be shown',
  )
  // Production assets are visibly marked.
  assert(
    (await page.locator('.asset-card.production').count()) >= 1,
    'production assets need a persistent marker',
  )
  assert.equal(await page.locator('.prod-badge').first().innerText(), '生产')
  // Built-in demos and unsaved connections keep their own section instead of
  // being dropped when the old 数据源 page was replaced.
  const transient = page.locator('.asset-group.transient')
  await transient.waitFor()
  assert.match(await transient.innerText(), /shop_demo/)
  assert.match(await transient.innerText(), /本地示例/)
  assert(
    (await transient.getByRole('button', { name: '打开工作台' }).count()) > 0,
    'a transient connection must still open the workbench',
  )
  // Health and version are surfaced on the card, not only in the dialog.
  const card = page.locator('.asset-card', { hasText: '回归-预发库' })
  assert.match(await card.innerText(), /业务 报表中心/)
  assert.match(await card.innerText(), /项目 数据平台/)
  if (pgPort) {
    const online = page.locator('.asset-card', { hasText: liveName })
    assert.match(await online.innerText(), /在线/)
    assert.match(await online.innerText(), /PostgreSQL 1\d/)
    assert.match(await online.innerText(), /业务 回归测试/)
  }

  // Filtering by environment and searching by owner both narrow the list.
  await page.locator('.asset-toolbar .tabs button', { hasText: '生产' }).click()
  assert.equal(await page.locator('.asset-card').count(), 2)
  await page.getByPlaceholder('搜索名称、地址、负责人、标签').fill('运维组')
  assert.equal(await page.locator('.asset-card').count(), 1)
  await page.getByPlaceholder('搜索名称、地址、负责人、标签').fill('不存在的东西')
  await page.getByText('没有匹配的资产').waitFor()
  await page.getByPlaceholder('搜索名称、地址、负责人、标签').fill('')
  await page.locator('.asset-toolbar .tabs button', { hasText: '全部' }).click()

  // Bulk check from the toolbar reports and stays on the page.
  // Unreachable hosts are probed serially, so allow for the dial timeouts.
  await page.getByRole('button', { name: '批量检测' }).click()
  await page.locator('.toast').waitFor({ timeout: 30000 })
  assert.match(await page.locator('.toast').innerText(), /个/)

  // A shortcut hands the source id to another module. Only an online asset
  // renders the shortcut row, so this needs the fixture database.
  if (pgPort) {
    await page.locator('.asset-card', { hasText: liveName }).getByRole('button', { name: '巡检' }).click()
    await page.waitForFunction(() => location.hash === '#inspection')
    // The inspection page picked up the connection that was clicked.
    const picker = page.getByLabel('巡检连接', { exact: true })
    await picker.waitFor()
    assert.equal(await picker.inputValue(), liveID)
  }

  // Creating an asset from the UI keeps the environment the operator picked.
  await page.goto(origin + '/#sources')
  await page.locator('.asset-card').first().waitFor()
  await page.getByRole('button', { name: '新建资产' }).click()
  const form = page.locator('.asset-form')
  await form.locator('input').first().fill('回归-界面新建')
  // Pick an environment explicitly; the form defaults to 开发.
  await form.locator('.env-pick button', { hasText: '测试' }).click()
  await form.locator('input[placeholder="主机名或 IP"]').fill('127.0.0.1')
  await form.locator('input[type=number]').first().fill('1')
  await form.locator('input[placeholder="数据库用户"]').fill('app')
  await form.locator('input[placeholder="数据库密码"]').fill('ui-secret')
  await form.locator('input[placeholder="如 订单中心"]').fill('结算中心')
  await form.locator('input[placeholder="如 电商中台"]').fill('交易平台')
  // The database name input has no placeholder, it is the last text field
  // before the tag editor.
  await form.locator('.form-body > label > input[type=text]').last().fill('ui')
  await page.getByRole('button', { name: '保存' }).click()
  await page.locator('.asset-toolbar .tabs button', { hasText: '全部' }).click()
  await page.getByText('回归-界面新建').first().waitFor()
  book = (await request('GET', 'assets')).body
  const made = book.assets.find((a) => a.name === '回归-界面新建')
  assert(made, 'the asset created in the UI should be saved')
  assert.equal(made.environment, 'testing')
  assert.equal(made.hasSecret, true)
  assert.equal(made.business, '结算中心')
  assert.equal(made.project, '交易平台')

  // The secret entered in the UI is also encrypted on disk.
  const rawUI = await readFile(join(dir, 'assets.json'), 'utf8')
  assert(!rawUI.includes('ui-secret'))

  // Switching a production asset to writable without confirming is blocked in
  // the form, so the operator cannot walk past the backend guard by accident.
  await page.locator('.asset-card', { hasText: '回归-离线库' }).getByRole('button', { name: '编辑' }).click()
  const edit = page.locator('.asset-form')
  await edit.getByRole('switch', { name: '只读模式' }).click()
  await page.getByRole('button', { name: '保存' }).click()
  await page.locator('.asset-form .form-alert').waitFor()
  assert.match(await page.locator('.asset-form .form-alert').innerText(), /勾选/)
  book = (await request('GET', 'assets')).body
  assert.equal(
    book.assets.find((a) => a.name === '回归-离线库').writable,
    false,
    'an unconfirmed production write switch must not be persisted',
  )
  await page.getByRole('button', { name: '取消' }).click()

  // Deletion removes the asset but leaves the others alone.
  await page
    .locator('.asset-card', { hasText: '回归-界面新建' })
    .getByRole('button', { name: '删除' })
    .click()
  await page.getByRole('button', { name: '确认' }).click()
  await page.getByText('回归-界面新建').first().waitFor({ state: 'detached' })
  book = (await request('GET', 'assets')).body
  assert.equal(book.assets.length, total)

  assert.deepEqual(errors, [], 'the assets page must not raise console errors')
  await page.screenshot({ path: 'test-results/assets-page.png', fullPage: true })
  await page.setViewportSize({ width: 430, height: 900 })
  await page.reload()
  await page.locator('.asset-card').first().waitFor()
  assert.equal(await page.locator('.asset-card').count(), total)
  console.log(
    'OK: encrypted store, four groups, CSV+xlsx import, bulk check, restart recovery, production guard, shortcuts',
  )
} finally {
  await browser?.close()
  if (service && service.exitCode === null) await stop().catch(() => {})
  if (pgID) spawnSync('docker', [...dockerArgs, 'rm', '-f', pgID], { stdio: 'ignore', timeout: 20000 })
  await rm(dir, { recursive: true, force: true })
}