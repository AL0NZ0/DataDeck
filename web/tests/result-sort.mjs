import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { chromium } from 'playwright-core'
import { adminEnv, authenticate } from './admin.mjs'

const dir = await mkdtemp(join(tmpdir(), 'datadeck-sort-'))
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'state')], {
  env: adminEnv,
  stdio: ['ignore', 'pipe', 'inherit'],
})
let browser
try {
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  browser = await chromium.launch({
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 }, acceptDownloads: true })
  await authenticate(page.context(), origin)
  page.setDefaultTimeout(10000)
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  await page.route('**/*', (route) =>
    new URL(route.request().url()).origin === origin ? route.continue() : route.abort(),
  )
  const title = (name) => page.getByTitle(name, { exact: true })
  const grid = page.locator('.data-grid')
  const labels = () => grid.locator('tbody tr td:nth-child(2)').allTextContents()
  const sort = (name) => grid.getByRole('button', { name, exact: true }).click()
  const query = async (text) => {
    const mod = process.platform === 'darwin' ? 'Meta' : 'Control'
    await page.locator('.cm-content').click()
    await page.keyboard.press(mod + '+a')
    await page.keyboard.insertText(text)
    await page.keyboard.press(mod + '+Enter')
  }
  const download = async (format) => {
    await title('导出结果').click()
    const [file] = await Promise.all([
      page.waitForEvent('download'),
      page.getByRole('button', { name: '导出 ' + format, exact: true }).click(),
    ])
    return readFile(await file.path(), 'utf8')
  }

  await page.goto(origin)
  await grid.locator('tbody tr').first().waitFor()
  await title('新建查询').click()
  // Real SQLite numeric cells must match their exported values regardless
  // of column names. In particular a small non-zero amount must stay visible.
  await query('SELECT 0.004 AS amount, 1.239 AS price, 5.567 AS revenue, -0.007 AS sale_price')
  await grid.getByText('sale_price', { exact: true }).waitFor()
  const visible = (await grid.locator('tbody tr td').allTextContents()).slice(1)
  assert.deepEqual(visible, ['0.004', '1.239', '5.567', '-0.007'])
  const [exported] = JSON.parse(await download('JSON'))
  assert.deepEqual(visible, Object.values(exported).map(String))

  const rows = [
    ['keep-a', '9007199254740993', '1.00000000000000000002'],
    ['keep-b', '9007199254740992', '1.00000000000000000001'],
    ['keep-c', '-9007199254740992', '-1.00000000000000000001'],
    ['keep-d', '-9007199254740993', '-1.00000000000000000002'],
    ['skip-e', '0', '0.0100'],
    ['skip-f', '1', '1e-2'],
    ['skip-g', null, null],
  ]
  const full = {
    columns: [
      { name: 'label', type: 'TEXT' },
      { name: 'long_id', type: 'BIGINT' },
      { name: 'amount', type: 'DECIMAL(38,20)' },
    ],
    rows,
  }
  const narrow = { columns: [{ name: 'next_col', type: 'TEXT' }], rows: [['keep-z'], ['keep-y']] }
  let calls = 0
  await page.route(origin + '/api/query', (route) =>
    route.fulfill({ json: { ...(calls++ === 0 ? full : narrow), elapsed: 1 } }),
  )
  await query('SELECT 1')
  await sort('long_id')
  assert.deepEqual(await labels(), ['skip-g', 'keep-d', 'keep-c', 'skip-e', 'skip-f', 'keep-b', 'keep-a'])
  await sort('long_id')
  assert.deepEqual(await labels(), ['keep-a', 'keep-b', 'skip-f', 'skip-e', 'keep-c', 'keep-d', 'skip-g'])
  await sort('long_id')
  assert.deepEqual(
    await labels(),
    rows.map(([label]) => label),
  )

  await sort('amount')
  assert.deepEqual(await labels(), ['skip-g', 'keep-d', 'keep-c', 'skip-e', 'skip-f', 'keep-b', 'keep-a'])
  await sort('amount')
  // Equal values retain input order even when direction changes.
  assert.deepEqual(await labels(), ['keep-a', 'keep-b', 'skip-e', 'skip-f', 'keep-c', 'keep-d', 'skip-g'])
  await sort('long_id')
  await title('筛选结果').click()
  await page.getByPlaceholder('筛选结果').fill('keep')
  await grid.locator('tbody tr').nth(4).waitFor({ state: 'detached' })
  const expected = [rows[3], rows[2], rows[1], rows[0]]
  assert.deepEqual(
    await labels(),
    expected.map(([label]) => label),
  )
  assert.deepEqual(
    JSON.parse(await download('JSON')),
    expected.map(([label, long_id, amount]) => ({ label, long_id, amount })),
  )
  const csv = (await download('CSV')).split('\r\n').slice(1)
  assert.deepEqual(
    csv.map((line) => line.split(',')[0]),
    expected.map(([label]) => '"' + label + '"'),
  )

  // Both new rows match the previous filter, so a stale sort would still
  // execute a comparison against the now missing second column.
  await query('SELECT 2')
  await grid.getByText('next_col', { exact: true }).waitFor()
  assert.deepEqual(await labels(), ['keep-z', 'keep-y'])
  assert.equal(await grid.locator('.sort.on').count(), 0)
  assert(await title('筛选结果').isVisible())
  assert.equal(calls, 2)
  assert.deepEqual(errors, [])
  console.log(
    'OK: raw prices and amounts, exact integer and decimal ordering, stable ties, filtered downloads, narrower result reset',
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
