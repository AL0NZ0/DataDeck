import { adminEnv } from './admin.mjs'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const dir = await mkdtemp(join(tmpdir(), 'dd-metrics-'))
const token = randomBytes(32).toString('hex')
const service = spawn('../datadeck', ['-port', '0', '-sync-state', join(dir, 'tasks.json')], {
  stdio: ['ignore', 'pipe', 'inherit'],
  env: { ...adminEnv, DATADECK_METRICS_TOKEN: token },
})
try {
  const origin = String(
    (await once(service.stdout, 'data', { signal: AbortSignal.timeout(15000) }))[0],
  ).match(/http:\/\/127\.0\.0\.1:\d+/)?.[0]
  assert(origin)
  const url = origin + '/metrics'
  assert.equal((await fetch(url)).status, 401)
  const headers = { Authorization: 'Bearer ' + token }
  const r = await fetch(url, { headers })
  assert.equal(r.status, 200)
  const text = await r.text()
  assert(!text.includes(token) && !text.includes(adminEnv.DATADECK_ADMIN_PASSWORD))
  assert(!text.includes('shop_demo'))
  assert(text.includes('datadeck_ready 1\n'))
  assert(text.includes('datadeck_sync_pending_reviews 0\n'))
  for (const kind of ['sync', 'create', 'schema', 'data', 'restore', 'change']) {
    assert(text.includes(`datadeck_pending_writes{kind="${kind}"} 0\n`))
  }
  assert(text.includes('datadeck_alert_queue_pending 0\n'))
  for (const field of [
    'delivery_sent_total',
    'delivery_failed_total',
    'delivery_unknown_total',
    'queue_oldest_seconds',
  ]) {
    assert(text.includes('datadeck_alert_' + field + ' 0\n'))
  }
  assert(!text.includes('datadeck_alert_delivery_last_success_timestamp_seconds'))
  assert(text.includes('datadeck_pools_supported 4\n'))
  assert.equal(
    (await fetch(origin + '/api/platform/status', { headers: { ...headers, 'X-DataDeck': '1' } })).status,
    401,
  )
  if (process.argv.includes('--print')) process.stdout.write(text)
  else console.log('OK: authenticated, aggregate-only metrics and session isolation')
} finally {
  if (service.exitCode === null && service.signalCode === null) {
    const exit = once(service, 'exit')
    service.kill('SIGINT')
    await exit
  }
  await rm(dir, { recursive: true, force: true })
}
