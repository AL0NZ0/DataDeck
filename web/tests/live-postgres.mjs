import { adminEnv, authenticate } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { setTimeout as delay } from 'node:timers/promises'
import { chromium } from 'playwright-core'

const dockerArgs = ['--context', 'orbstack']
const docker = (args, opts = {}) => {
  const result = spawnSync('docker', [...dockerArgs, ...args], { encoding: 'utf8', timeout: 15000, ...opts })
  assert.equal(result.status, 0, 'isolated Docker command failed: ' + args[0])
  return result.stdout.trim()
}
const socket = docker(['context', 'inspect', 'orbstack', '--format', '{{.Endpoints.docker.Host}}'])
assert(socket.startsWith('unix://'), 'local OrbStack socket required')
await mkdir('test-results', { recursive: true })
const dir = await mkdtemp(join(tmpdir(), 'datadeck-live-postgres-'))
const password = () => randomBytes(24).toString('hex')
const admin = password()
const reader = password()
const privateValue = 'fixture-' + password()
const workers = []
let id, service, browser
try {
  id = docker(
    [
      'run',
      '--detach',
      '--rm',
      '--pull=never',
      '--publish',
      '127.0.0.1::5432',
      '--env',
      'POSTGRES_PASSWORD',
      '--env',
      'DD_READER_PASSWORD',
      'postgres:16-alpine',
      '-c',
      'shared_preload_libraries=pg_stat_statements',
    ],
    {
      env: { ...process.env, POSTGRES_PASSWORD: admin, DD_READER_PASSWORD: reader },
    },
  )
  assert(/^[a-f0-9]{64}$/.test(id))
  const address = docker(['port', id, '5432/tcp'])
  const port = Number(address.match(/^127\.0\.0\.1:(\d+)$/)?.[1])
  assert(port > 0 && port <= 65535, 'expected loopback-only fixture')
  const deadline = Date.now() + 30000
  while (
    spawnSync('docker', [...dockerArgs, 'exec', id, 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres'], {
      stdio: 'ignore',
      timeout: 4000,
    }).status !== 0
  ) {
    assert(Date.now() < deadline, 'fixture startup timeout')
    await delay(350)
  }
  const psql = [
    'exec',
    '-i',
    id,
    'psql',
    '-X',
    '-qAt',
    '-v',
    'ON_ERROR_STOP=1',
    '-U',
    'postgres',
    '-d',
    'postgres',
  ]
  const sql = (input) => docker(psql, { input: input + '\n' })
  sql(
    [
      '\\getenv readerpw DD_READER_PASSWORD',
      "CREATE ROLE dd_observer LOGIN PASSWORD :'readerpw';",
      'ALTER ROLE dd_observer SET default_transaction_read_only=on;',
      'GRANT pg_read_all_stats TO dd_observer;',
      'CREATE EXTENSION pg_stat_statements;',
      'CREATE TABLE inventory (id int PRIMARY KEY, status text);',
      "INSERT INTO inventory VALUES (1, 'initial'), (2, 'initial');",
      'SELECT pg_sleep(0.12) FROM inventory WHERE id=1;',
      'SELECT pg_sleep(0.14) FROM inventory WHERE id=2;',
    ].join('\n'),
  )
  // Leave stdin open between statements to keep the root transaction idle.
  const update = (key) => "UPDATE inventory SET status='" + privateValue + "' WHERE id=" + key
  const session = async (hold, wait) => {
    const child = spawn('docker', [...dockerArgs, ...psql], { stdio: ['pipe', 'pipe', 'ignore'] })
    workers.push(child)
    const lines = createInterface({ input: child.stdout })
    const received = once(lines, 'line', { signal: AbortSignal.timeout(8000) })
    // RETURNING ensures the holder owns its row before launching the next session.
    const first = hold ? update(hold) + ' RETURNING pg_backend_pid()' : 'SELECT pg_backend_pid()'
    child.stdin.write('BEGIN;\n' + first + ';\n')
    const [pid] = await received
    assert(/^\d+$/.test(pid))
    if (wait) child.stdin.write(update(wait) + ';\n')
    return pid
  }
  const root = await session(1, null)
  const blocked = await session(2, 1)
  const tail = await session(null, 2)
  const chainReady = () =>
    sql(
      'SELECT ' +
        root +
        '=ANY(pg_blocking_pids(' +
        blocked +
        ')) AND ' +
        blocked +
        '=ANY(pg_blocking_pids(' +
        tail +
        '));',
    ) === 't'
  const start = Date.now()
  while (!chainReady()) {
    assert(Date.now() - start < 10000, 'expected two independent blocking edges')
    await delay(200)
  }
  const readyAt = Date.now()
  service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
    stdio: ['ignore', 'pipe', 'ignore'],
    env: adminEnv,
  })
  const line = String((await once(service.stdout, 'data', { signal: AbortSignal.timeout(10000) }))[0])
  const origin = line.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  browser = await chromium.launch({
    headless: true,
    executablePath:
      process.env.BROWSER_PATH || '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
  })
  const page = await browser.newPage({ viewport: { width: 1440, height: 1150 } })
  const headers = await authenticate(page.context(), origin)
  page.setDefaultTimeout(10000)
  const errors = []
  page.on('pageerror', () => errors.push('browser error'))
  page.on('response', (res) => {
    if (!res.ok()) errors.push(res.status())
  })
  await page.route('**/*', (route) =>
    new URL(route.request().url()).origin === origin ? route.continue() : route.abort(),
  )
  const added = await page.request.post(origin + '/api/sources', {
    headers,
    data: {
      kind: 'postgres',
      name: '库存库 · 本地联调',
      database: 'postgres',
      host: '127.0.0.1',
      port,
      user: 'dd_observer',
      password: reader,
      writable: false,
      tls: false,
    },
  })
  assert(added.ok(), 'readonly source unavailable')
  const source = await added.json()
  assert(source.id && source.writable === false)
  await page.goto(origin + '/#live')
  const picker = page.getByLabel('监控连接', { exact: true })
  await picker.waitFor()
  await delay(Math.max(0, readyAt + 5500 - Date.now()))
  const [response] = await Promise.all([
    page.waitForResponse(origin + '/api/live/' + source.id),
    picker.selectOption(source.id),
  ])
  const sample = await response.json()
  const safe = (text) => {
    for (const s of [privateValue, admin, reader, 'dd_observer'])
      assert(!text.includes(s), 'private details in telemetry')
  }
  safe(JSON.stringify(sample))
  assert.equal(sample.values.waiting, 2)
  assert.equal(sample.values.slowActive, 2)
  const button = (name) => page.getByRole('button', { name, exact: true })
  const detail = page.locator('.live-details')
  const shot = async (name) => {
    safe(await detail.innerText())
    await page.screenshot({
      path: 'test-results/live-postgres-' + name + '.png',
      animations: 'disabled',
      fullPage: true,
    })
  }
  await button('暂停刷新').click()
  await button('锁阻塞链').click()
  const chain = detail.locator('.live-chain')
  await chain.first().waitFor()
  assert.equal(await chain.count(), 1)
  assert.deepEqual(
    await chain.locator('.live-hop button').allTextContents(),
    [root, blocked, tail].map((p) => '#' + p),
  )
  assert.equal(await chain.locator('.live-hop-detail code').count(), 3)
  assert((await chain.innerText()).includes('idle in transaction'))
  assert(
    (await chain.locator('code').allTextContents()).every((s) =>
      /UPDATE inventory SET status = \? WHERE id = \?/.test(s),
    ),
  )
  await shot('locks')
  await button('#' + root).click()
  assert.equal(await detail.locator('.live-sessions tbody tr').count(), 1)
  assert((await detail.innerText()).includes('idle in transaction'))
  await button('慢 SQL').click()
  const running = await detail.locator('.live-running tbody strong').allTextContents()
  assert.deepEqual(running.sort(), ['#' + blocked, '#' + tail].sort())
  const slow = detail.locator('.live-statements tbody tr').filter({ hasText: 'pg_sleep' })
  await slow.first().waitFor()
  assert.equal(await slow.first().locator('td').nth(1).textContent(), '2')
  assert(parseFloat(await slow.first().locator('td').nth(2).innerText()) >= 100)
  await shot('slow')
  await button('锁与事务').click()
  await page.getByLabel('长事务阈值（秒）').fill('0')
  const rows = page.locator('.perf-block tbody tr')
  const tx = (pid) => rows.filter({ has: page.getByText('#' + pid, { exact: true }) })
  await tx(root).waitFor()
  assert.match(await tx(root).innerText(), /阻塞方/)
  assert.match(await tx(blocked).innerText(), /阻塞方 \/ 等待方/)
  assert.match(await tx(tail).innerText(), /等待方/)
  safe(await rows.allInnerTexts().then((v) => v.join(' ')))
  await shot('transactions')
  assert.deepEqual(errors, [])
  console.log(
    'OK: isolated PostgreSQL 16, real three-PID lock chain, idle blocker, two active slow queries, masked SQL and statement timings',
  )
} finally {
  for (const child of workers) child.stdin.end()
  try {
    await browser?.close()
    if (service && service.exitCode === null && service.signalCode === null) {
      const exited = once(service, 'exit')
      service.kill('SIGINT')
      await exited
    }
  } finally {
    if (id) docker(['stop', '--time', '3', id])
    await rm(dir, { recursive: true, force: true })
  }
}
