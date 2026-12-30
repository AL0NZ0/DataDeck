import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'

export const adminEnv = {
  ...Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('DATADECK_'))),
  DATADECK_ADMIN_PASSWORD: randomUUID(),
}

// Exercise the ordinary login endpoint for all isolated fixtures, including
// API assertions. The browser context keeps the HttpOnly cookie.
export async function authenticate(context, origin) {
  const headers = { 'X-DataDeck': '1' }
  const login = await context.request.post(origin + '/api/team/login', {
    headers,
    data: { name: 'admin', password: adminEnv.DATADECK_ADMIN_PASSWORD },
  })
  assert.equal(login.status(), 200)
  const { session, personal } = await login.json()
  assert.equal(personal, true)
  await context.addInitScript(
    ({ origin, session }) => {
      if (location.origin === origin) sessionStorage.setItem('dd:session', session)
    },
    { origin, session },
  )
  return { ...headers, 'X-DataDeck-Session': session }
}

// Register after broader routes so the initial list and subsequent runtime
// snapshots both include these connections without changing the pending flag.
export function mockSources(page, origin, fixtures) {
  return page.route(
    (url) => url.origin === origin && ['/api/sources', '/api/profiles/runtime'].includes(url.pathname),
    async (route) => {
      if (route.request().method() !== 'GET') return route.fallback()
      const response = await route.fetch()
      if (!response.ok()) return route.fulfill({ response })
      const data = await response.json()
      const json = Array.isArray(data)
        ? [...data, ...fixtures]
        : { ...data, sources: [...data.sources, ...fixtures] }
      await route.fulfill({ response, json })
    },
  )
}
