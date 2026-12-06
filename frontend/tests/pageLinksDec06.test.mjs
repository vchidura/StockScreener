import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'

// Dec 6 2026 (user): Market Universe says what it covers and opens A to Z; Sector Intelligence shows the sector ETF's
// price; Stocks Overview, Stocks Research and Options Flow link to each other for the ticker in focus.
const source = path => readFileSync(new URL(`../src/pages/${path}`, import.meta.url), 'utf8')

test('Market Universe: the header names the tracked universe from the board, not "every ticker"', () => {
  const page = source('AllTickersBoard.tsx')
  assert.match(page, /detail: `\$\{universeText\(board\?\.rows\)\}: today’s move/)
  assert.match(page, /this platform tracks \(its own universe, not the whole market\)/)
  assert.doesNotMatch(page, /Scan and compare every tracked ticker/)
})

test('Market Universe: opens in ticker order A to Z; another column sorts high to low first and its second click flips it', () => {
  const page = source('AllTickersBoard.tsx')
  assert.match(page, /const sortKey = params\.get\('sort'\) \?\? 'ticker'/)
  assert.match(page, /const descending = params\.get\('dir'\) === 'desc' \|\| \(params\.get\('dir'\) !== 'asc' && sortKey !== 'ticker'\)/)
  assert.match(page, /setParam\('dir', descending \? 'asc' : 'desc'\)/)
})

test('Sector Intelligence and Sector Performance: the focus price and change beside the picker, from the shared quote read', () => {
  const quote = source('InstrumentQuote.tsx')
  assert.match(quote, /queryKey: \['stock-research-quote', ticker\], queryFn: \(\) => getLatestQuote\(ticker\)/)
  assert.match(quote, /className="ov-control mb-quote"/)
  assert.doesNotMatch(quote, /refetchInterval/)
  assert.match(source('SectorIntelligence.tsx'), /\{etf\?\.ticker && <InstrumentQuote item=\{etf\} name=\{choice\.name\} session=\{board\.session\} \/>\}/)
  // Sector Performance: the focus itself, or a sector group's proxy ETF.
  assert.match(source('SectorPerformancePage.tsx'), /const quoted = focus\.ticker \? focus : focus\.proxy \? byKey\.get\(focus\.proxy\) : undefined/)
  assert.match(source('MarketConditionsPage.css'), /\.mb-quote strong \{/)
})

test('Stocks Overview, Stocks Research and Options Flow link to each other for the ticker in focus', () => {
  assert.match(source('ticker/TickerWorkspace.tsx'), /className="ticker-tabs__out" to=\{`\/stocks\/research\?\$\{new URLSearchParams\(\{ ticker: symbol\.toUpperCase\(\) \}\)\}`\}/)
  assert.match(source('StockResearchPage.tsx'), /to=\{`\/ticker\/\$\{ticker\}`\}[^>]*>\{ticker\} overview →<\/Link>/)
  assert.match(source('StockResearchPage.tsx'), /to=\{`\/sector-performance\?\$\{new URLSearchParams\(\{ focus: sectorFocus \}\)\}`\}/)
  assert.match(source('OptionsFlowPage.tsx'), /className="flow-command__out" to=\{`\/ticker\/\$\{data\.selected\}`\}/)
})

test('Stocks Overview: no Refresh beside the intervals (the header refreshes); Hide chart is an icon at the row end', () => {
  const page = source('TickerDetail.tsx')
  assert.doesNotMatch(page, /\{loading \? 'Loading…' : 'Refresh'\}/)
  assert.match(page, /className="tk-collapse"/)
  assert.doesNotMatch(page, /label: 'Bars'/)
  assert.match(page, /title=\{`Over the \$\{visibleChartData\.length\} bars on the chart`\}/)
})

test('Stocks Research: Measure against lives on the relative-strength chart; the sentence and tile read against SPY', () => {
  const page = source('StockResearchPage.tsx')
  assert.equal((page.match(/label="Measure against"/g) ?? []).length, 1)
  assert.match(page, /aside=\{benchmarkNames\.length > 1 \? <Segmented label="Measure against"/)
  assert.match(page, /const market = benchmarks\.find\(item => item\.benchmark === 'SPY'\) \?\? benchmarks\[0\]/)
  assert.match(page, /<span>Strength vs \{market\?\.benchmark \?\? '—'\}<\/span>/)
})

test('Sector Performance opens on the sector Sector Intelligence opens on (pickSector, strongest against SPY)', () => {
  const page = source('SectorPerformancePage.tsx')
  assert.match(page, /const opening = pickSector\(sectorChoices\(board\), null, benchmark\)/)
  assert.match(page, /\?\? sectors\.find\(item => item\.key === openingKey && item\.series\)/)
  assert.match(source('SectorIntelligence.tsx'), /const choice = pickSector\(choices, params\.get\('sector'\), benchmark\)/)
})

test('Stocks Overview close: the dollar change after the price, then the percent', () => {
  assert.match(source('TickerDetail.tsx'), /\? ` \$\{priceChange >= 0 \? '\+' : '−'\}\$\{money\(Math\.abs\(priceChange\)\)\}` : ''\}\{` \(\$\{priceChangePercent >= 0 \? '\+' : ''\}\$\{priceChangePercent\.toFixed\(2\)\}%\)`\}/)
})
