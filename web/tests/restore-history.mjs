import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as wait } from 'node:timers/promises'
import { chromium } from 'playwright-core'
import { adminEnv, authenticate } from './admin.mjs'

const dir = await mkdtemp(join(tmpdir(), 'datadeck-restore-history-'))
const archives = join(dir, 'archives')
const journal = join(archives, 'restores.json')
let browser, service
async function start() {
  service = spawn(
    '../datadeck',
    ['-port', '0', '-sync-state', join(dir, 'tasks.json'), '-backup-dir', archives],
    {
      stdio: ['ignore', 'pipe', 'inherit'],
      env: adminEnv,
    },
  )
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  const page = await browser.newPage({ viewport: { width: 1440, height: 960 } })
  const headers = await authenticate(page.context(), origin)
  await page.route('**/*', (route) =>
    new URL(route.request().url()).origin === origin ? route.continue() : route.abort(),
  )
  page.setDefaultTimeout(10000)
  async function call(path = '', data) {
    const url = origin + '/api/backups' + path
    const res = data
      ? await page.request.post(url, { headers, data })
      : await page.request.get(url, { headers })
    assert(res.ok(), 'backup API returned ' + res.status())
    return res.json()
  }
  async function idle() {
    for (let i = 0; i < 100; i++) {
      const snapshot = await call()
      if (!snapshot.active) {
        assert(!snapshot.last?.error)
        return snapshot
      }
      await wait(50)
    }
    assert.fail('backup task did not finish')
  }
  return { page, origin, call, idle }
}
async function stop() {
  if (service && service.exitCode === null && service.signalCode === null) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
}

try {
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const first = await start()
  await first.call('', { source: 'shop_demo', scope: 'selected', tables: [{ name: 'products' }] })
  const [archive] = (await first.idle()).backups
  const { token } = await first.call('/' + archive.id + '/preview', { target: 'sync_demo' })
  await first.call('/restore', { token, confirm: 'sync_demo' })
  const completed = await first.idle()
  const [row] = completed.restores
  assert.equal(row.status, 'success')
  assert.equal(row.actor, 'admin')
  assert.equal(row.archiveId, archive.id)
  assert.equal(row.safetyId, completed.backups[0].id)
  assert(!('endpoint' in row))
  await first.page.close()
  await stop()

  // Simulate an interrupted service using only this isolated demo journal.
  const [record] = JSON.parse(await readFile(journal, 'utf8'))
  record.status = 'running'
  delete record.finished
  delete record.message
  await writeFile(journal, JSON.stringify([record]))
  const { page, origin, call } = await start()
  const errors = []
  let replays = 0
  page.on('pageerror', (err) => errors.push(err.message))
  page.on('request', (req) => {
    if (req.url() === origin + '/api/backups/restore') replays++
  })
  const button = (name) => page.getByRole('button', { name, exact: true })
  const label = (name) => page.getByLabel(name, { exact: true })
  const layout = async () => {
    assert(
      await page.evaluate(() => {
        const root = document.querySelector('dialog[open]') || document.querySelector('.restore-history')
        return (
          root.scrollWidth <= root.clientWidth && document.documentElement.scrollWidth <= window.innerWidth
        )
      }),
    )
  }
  await page.goto(origin + '/#backup')
  const history = page.locator('.restore-history')
  await history.getByText('待核实', { exact: true }).waitFor()
  const locked = page.getByTitle('关联回滚预览、进行中或待核实的写入，暂不能清理')
  assert.deepEqual((await call()).pinned.sort(), [row.archiveId, row.safetyId].sort())
  assert.equal(await locked.count(), 2)
  assert(await locked.first().isDisabled())
  await history.locator('summary').click()
  await history.getByText('products', { exact: true }).waitFor()
  await button('定位保护备份').click()
  assert.equal(await label('搜索连接、表名或 ID').inputValue(), row.safetyId)
  assert.equal(await page.locator('.backup-file').count(), 1)
  await layout()
  await page.setViewportSize({ width: 390, height: 844 })
  await layout()
  await button('登记核实结果').click()
  await layout()
  const submit = button('确认登记')
  assert(await submit.isDisabled())
  await label('核实结论').selectOption('rolled_back')
  await label('核实依据').fill('demo fixture check')
  await label('核实目标连接名').fill('wrong')
  assert(await submit.isDisabled())
  await label('核实目标连接名').fill('sync_demo')
  await submit.click()
  await history.getByText('已核实', { exact: true }).waitFor()
  await history.getByText(/demo fixture check/).waitFor()
  const reviewed = await call()
  assert.equal(reviewed.restores[0].status, 'unknown')
  assert.equal(reviewed.restores[0].review.outcome, 'rolled_back')
  assert.equal(reviewed.restores[0].review.actor, 'admin')
  assert.equal(reviewed.restores.length, 1)
  assert.equal(reviewed.backups.length, 2)
  assert(!reviewed.active)
  assert(!reviewed.pinned?.length)
  assert.equal(replays, 0)
  assert.equal(await locked.count(), 0)
  assert(await page.getByTitle('删除本地备份').isEnabled())
  assert.deepEqual(errors, [])
  console.log('OK: restore journal, interruption, archive locks, mobile review, no replay')
} finally {
  await browser?.close()
  await stop()
  await rm(dir, { recursive: true, force: true })
}
