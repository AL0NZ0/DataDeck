import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'
import { adminEnv, authenticate } from './admin.mjs'

const dir = await mkdtemp(join(tmpdir(), 'datadeck-write-history-'))
const state = join(dir, 'tasks.json')
const journal = state + '.writes.json'
let service, browser

async function start() {
  service = spawn('../datadeck', ['-port', '0', '-sync-state', state, '-backup-dir', join(dir, 'archives')], {
    stdio: ['ignore', 'pipe', 'inherit'],
    env: adminEnv,
  })
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  const page = await browser.newPage({ viewport: { width: 1440, height: 960 } })
  page.setDefaultTimeout(10000)
  const headers = await authenticate(page.context(), origin)
  await page.route('**/*', (route) =>
    new URL(route.request().url()).origin === origin ? route.continue() : route.abort(),
  )
  async function api(path, data, status = 200, method = data ? 'POST' : 'GET') {
    const response = await page.request.fetch(origin + '/api/' + path, { method, headers, data })
    assert.equal(response.status(), status, path)
    return response.json()
  }
  return { page, origin, api }
}
async function stop() {
  if (service && service.exitCode === null && !service.signalCode) {
    const exited = once(service, 'exit')
    service.kill('SIGINT')
    await exited
  }
}

try {
  browser = await chromium.launch({
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const first = await start()
  const source = 'shop_demo'
  const target = 'sync_demo'
  const pair = { source, target, table: { name: 'products' } }
  await first.api('backups/protection', { enabled: true })
  const ddl = await first.api('sync/ddl/preview', { source, target, tables: [{ name: 'inventory' }] })
  await first.api('sync/ddl/apply', { token: ddl.token, confirm: target })
  const repair = await first.api('sync/compare/preview', { ...pair, kind: 'data' })
  await first.api('sync/compare/apply', { token: repair.token, confirm: target })
  const { jobs, writes } = await first.api('sync')
  assert.equal(jobs.length, 0)
  assert.deepEqual(
    writes.map((r) => [r.kind, r.status, r.actor]),
    [
      ['data', 'success', 'admin'],
      ['create', 'success', 'admin'],
    ],
  )
  assert(writes.every((r) => !('endpoint' in r)))
  const { id, safetyId } = writes[0]
  assert.equal(safetyId, (await first.api('backups')).backups[0].id)
  await first.page.close()
  await stop()

  // The only changed state is the stopped fixture's journal. The demo
  // target itself is regenerated on restart, so no repair should be replayed.
  const records = JSON.parse(await readFile(journal, 'utf8'))
  records[0].status = 'running'
  delete records[0].finished
  delete records[0].message
  await writeFile(journal, JSON.stringify(records))
  const { page, origin, api } = await start()
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  page.on('request', (r) => {
    if (/\/api\/sync\/(ddl|compare)\/apply$/.test(r.url())) errors.push('unexpected write replay')
  })
  assert.deepEqual((await api('backups')).pinned, [safetyId])
  await api('backups/' + safetyId, undefined, 409, 'DELETE')
  const history = page.locator('.write-history')
  const layout = async () => {
    assert(
      await page.evaluate(() => {
        const root = document.querySelector('dialog[open]') || document.querySelector('.write-history')
        return root.scrollWidth <= root.clientWidth && document.documentElement.scrollWidth <= innerWidth
      }),
    )
  }
  await page.goto(origin + '/#sync')
  const pending = history.locator('article').first()
  await pending.getByText('待核实', { exact: true }).waitFor()
  assert.match(await pending.innerText(), /products/)
  assert((await pending.innerText()).includes(safetyId))
  assert.match(await history.innerText(), /inventory/)
  await layout()
  await page.setViewportSize({ width: 390, height: 844 })
  await layout()
  await pending.getByRole('button', { name: '登记核实结果', exact: true }).click()
  const submit = page.getByRole('button', { name: '确认登记', exact: true })
  assert(await submit.isDisabled())
  await layout()
  await page.getByLabel('核实结论', { exact: true }).selectOption('rolled_back')
  await page.getByLabel('核实依据', { exact: true }).fill('fixture verified')
  const confirm = page.getByLabel('核实目标连接名', { exact: true })
  await confirm.fill('wrong')
  assert(await submit.isDisabled())
  await confirm.fill(target)
  await submit.click()
  await history.getByText('已核实', { exact: true }).waitFor()
  await history.getByText(/fixture verified/).waitFor()
  const reviewed = await api('sync')
  assert.equal(reviewed.jobs.length, 0)
  assert.equal(reviewed.writes.length, 2)
  const record = reviewed.writes.find((r) => r.id === id)
  assert.equal(record.status, 'unknown')
  assert.equal(record.review.outcome, 'rolled_back')
  assert.equal(record.review.actor, 'admin')
  const comparison = await api('sync/compare', pair)
  assert.deepEqual([comparison.missing, comparison.changed], [1, 1])
  assert(!(await api('sources/sync_demo/schema')).some((table) => table.name === 'inventory'))
  assert(!(await api('backups')).pinned?.length)
  await api('backups/' + safetyId, undefined, 200, 'DELETE')
  assert.deepEqual(errors, [])
  console.log(
    'OK: DDL and repair history without sync jobs, interrupted repair, archive lock, mobile review, no replay',
  )
} finally {
  await browser?.close()
  await stop()
  await rm(dir, { recursive: true, force: true })
}
