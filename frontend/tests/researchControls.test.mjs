import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

// Nov 26 review of All Tickers and Stocks Research. react-router's setSearchParams gives its function form the
// parameters of the current render, so two updates in one handler keep only the second: a heading click never sorted,
// and three views could not be opened. Render tests start from a fixed URL and cannot see this, so the source is held.
const read = path => readFileSync(new URL(path, import.meta.url), 'utf8').replace(/\r/g, '')
const board = read('../src/pages/AllTickersBoard.tsx')
const research = read('../src/pages/StockResearchPage.tsx')
const strategy = read('../src/pages/DailyStrategyTicker.tsx')

test('All Tickers: each control changes the URL in one update', () => {
  assert.match(board, /else setParamsTo\(\{ sort: column\.key, dir: column\.key === 'ticker' \? 'asc' : '' \}\)/)
  assert.match(board, /onChange=\{value => setParamsTo\(\{ view: value === 'overview' \? '' : value, \.\.\./)
  assert.match(board, /else setParamsTo\(\{ \.\.\.flip\('hide', false\), \.\.\.\(base\.includes\(key\) \? \{\} : flip\('cols', true\)\) \}\)/)
  // No handler calls setParam twice in a row.
  assert.doesNotMatch(board, /setParam\([^)]*\)[;}]?\s*(if \([^)]*\)\s*)?setParam\(/)
})

test('Stocks Research: editing back in the ticker box never switches the stock', () => {
  assert.match(research, /if \(kind\?\.startsWith\('delete'\)\) return\n\s+const picked = kind !== 'insertText'/)
})

test('a strategy ticker page links to Stocks Research for the same stock', () => {
  assert.match(strategy, /<Link to=\{`\/stocks\/research\?ticker=\$\{encodeURIComponent\(ticker\)\}`\}>Stocks Research<\/Link>/)
  assert.doesNotMatch(strategy, />Persistence<\/Link>/)
})
