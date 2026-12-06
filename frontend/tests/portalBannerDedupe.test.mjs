import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

// Nov 26 (user): the in-page session / data-stamp strips repeated the page header (session, "prices as of", chain
// captured). Market Board shows its strip only as a not-current warning; Market Conditions and Options Research make
// the summary under the header their blue banner and carry the stamp's unique facts as its second line.
const read = path => readFileSync(new URL(path, import.meta.url), 'utf8').replace(/\r/g, '')
const board = read('../src/pages/DashboardNext.tsx')
const conditions = read('../src/pages/MarketConditionsPage.tsx')
const sectors = read('../src/pages/SectorPerformancePage.tsx')
const research = read('../src/pages/OptionsOverviewPage.tsx')
const css = read('../src/pages/OptionsOverviewPage.css')

test('Market Board: the status strip stays, without the session / time line; facts beside Equity and Options', () => {
  // User, Nov 26 (second look): keep the strip's look; drop only its date / time line, which the header repeats.
  assert.match(board, /<section className=\{`flow-command__context ov-stamp db-strip\$\{board\.stale \? ' is-stale' : ''\}`\} aria-label="Session status" role="status">/)
  assert.equal((board.match(/aria-label="Session status"/g) ?? []).length, 1)
  assert.doesNotMatch(board, /prices as of \{formatTime\(board\.as_of\)\}/)
  assert.match(board, /\{board\.stale && <strong>Not current · expected \{formatSession\(board\.expected_session, true\)\}<\/strong>\}/)
  assert.match(board, /part\('Options', identity\.options, optionNames \? `\$\{optionNames\} names` : null\)/)
  assert.match(board, /<strong>Tickers<\/strong> \{tickers\.total\}/)
  assert.match(board, /\{hours && <span><strong>Market<\/strong> \{hours\}<\/span>\}/)
  assert.match(board, /\{gaps\.length > 0 && <span className="db-strip__gap"><strong>No data<\/strong>/)
  assert.match(board, /queryKey: \['market-session-close'\], queryFn: fetchMarketNotificationWindow/)   // the header's query: no extra request
})

test('Market Conditions: one banner under the header, with the data facts; no separate data stamp', () => {
  assert.doesNotMatch(conditions, /aria-label="Data stamp"/)
  assert.doesNotMatch(conditions, /<strong>Session \{formatSession\(board\.session, true\)\} · prices as of/)
  assert.doesNotMatch(conditions, /updating…/)
  assert.match(conditions, /<section className=\{`ov-brief\$\{board\.stale \? ' is-stale' : ''\}`\} aria-label="Market summary">\n\s+<Radio size=\{15\} aria-hidden="true" \/>/)
  for (const fact of ['tracked tickers', 'stored daily sessions', 'no daily history'])
    assert.match(conditions, new RegExp(`ov-brief__facts[\\s\\S]*${fact}`))
  // Dec 5 (user): the sector reads moved to Sector Performance, and their facts with them.
  for (const fact of ['tracked tickers', 'stored daily sessions', 'seasonality from stored monthly bars', 'not in a sector'])
    assert.match(sectors, new RegExp(`ov-brief__facts[\\s\\S]*${fact}`))
  assert.doesNotMatch(sectors, /aria-label="Data stamp"/)
})

test('Options Research: the summary is the banner with the coverage line; no separate data stamp', () => {
  assert.doesNotMatch(research, /aria-label="Data stamp"/)
  assert.doesNotMatch(research, /updating…/)
  assert.match(research, /<Radio size=\{15\} aria-hidden="true" \/>\n\s+<div className="ov-brief__text">/)
  assert.match(research, /ov-brief__facts[\s\S]*captured contracts carry weight and a Greek[\s\S]*expiries/)
  assert.match(research, /const coverage = data\.available \? data\.coverage : undefined/)   // no facts line when unavailable
  assert.equal(research.match(/<SummaryLine data=\{data\} \/>\n\s+\{controls\}/g)?.length, 2)   // still first under the header
})

test('the banner style is the accent banner, amber when not current', () => {
  assert.match(css, /\.ov-brief \{[^}]*background: var\(--tm-accent-soft\);[^}]*border: 1px solid var\(--tm-accent\);/)
  assert.match(css, /\.ov-brief\.is-stale \{[^}]*background: var\(--tm-warn-soft\);[^}]*border-color: var\(--tm-warn\);/)
  assert.match(css, /\.ov-brief__facts \{/)
})
