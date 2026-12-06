import assert from 'node:assert/strict'
import { readdirSync, readFileSync, statSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import test from 'node:test'

// Dec 5 2026 (user): pages read their data when they open and when the header's refresh is pressed; nothing re-reads on
// a timer, so 50 open tabs do not keep the API busy. Stocks Overview (the ticker page and its publication poll) keeps its
// automatic refresh. The shell's small status reads (portal identity, staleness banner, today's market hours) are not
// page data and are listed here so a new timer is a deliberate change.
const src = fileURLToPath(new URL('../src/', import.meta.url))
const files = dir => readdirSync(dir).flatMap(name => {
  const full = path.join(dir, name)
  return statSync(full).isDirectory() ? files(full) : /\.(ts|tsx)$/.test(name) ? [full] : []
})
const ALLOWED = {
  'pages/TickerDetail.tsx': 'Stocks Overview keeps its automatic refresh',
  'pages/publicationNavigation.ts': 'the ticker workspace publication poll (Stocks Overview only)',
  'layout/sessionDate.tsx': "shell: today's market hours, every 10 minutes",
  'pages/DashboardNext.tsx': "the header's market-hours query, shared by key with layout/sessionDate.tsx",
}

test('no page re-reads its data on a timer except Stocks Overview', () => {
  const found = files(src).filter(file => /refetchInterval/.test(readFileSync(file, 'utf8')))
    .map(file => path.relative(src, file).split(path.sep).join('/'))
  assert.deepEqual(found.filter(file => !ALLOWED[file]), [])
  const board = readFileSync(path.join(src, 'pages/DashboardNext.tsx'), 'utf8')
  assert.equal((board.match(/refetchInterval/g) ?? []).length, 1, 'Market Board: only the shared market-hours query')
  assert.match(board, /queryKey: \['market-session-close'\][^\n]*refetchInterval: 10 \* 60_000/)
  assert.match(readFileSync(path.join(src, 'pages/publicationNavigation.ts'), 'utf8'), /refetchInterval: readingLive && tickerWorkspace/)
})

test('the header refresh re-reads every query on the page', () => {
  assert.match(readFileSync(path.join(src, 'layout/AppShell.tsx'), 'utf8'), /await queryClient\.invalidateQueries\(\)/)
})
