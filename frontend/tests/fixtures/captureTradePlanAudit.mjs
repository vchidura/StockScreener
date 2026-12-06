// Capture the trade-plan audit fixture from the local preview API (the Dec 4 2026 board copy).
// Usage (from frontend/): node tests/fixtures/captureTradePlanAudit.mjs http://127.0.0.1:<port> tests/fixtures/tradePlanAudit.json
// Read-only: two GETs per ticker. Point it at a local preview API, never the live host during market hours.
import { writeFileSync } from 'node:fs'

const [base, out] = process.argv.slice(2)
const get = async url => { const response = await fetch(base + url); if (!response.ok) throw new Error(`${response.status} ${url}`); return response.json() }
const board = await get('/api/stocks/market-board')
const all = board.instruments.filter(item => item.ticker && ['STOCK', 'SECTOR_ETF', 'BENCHMARK', 'ETF'].includes(item.kind)).map(item => item.ticker).sort()
// The cases the audit found (Dec 5) plus every fourth ticker of the rest, alphabetically.
const edge = ['NVDA', 'HL', 'CRDO', 'AAOI', 'TMO', 'ACN', 'ADBE', 'RIVN', 'COIN', 'IREN', 'RKLB', 'VRT', 'ORCL', 'DUK', 'AAL', 'SPY', 'QQQ', 'XLK']
const tickers = [...new Set([...edge.filter(ticker => all.includes(ticker)), ...all.filter((_, index) => index % 4 === 0)])].slice(0, 48)
const round = value => (typeof value === 'number' ? Math.round(value * 10000) / 10000 : value)
const level = item => [round(item.price), item.level, item.source]
const fixture = { generated_by: 'tests/fixtures/captureTradePlanAudit.mjs against a local portal API (Dec 4 2026 board copy); compact form, read by tests/tradePlanAudit.test.mjs',
  tickers: {} }
for (const ticker of tickers) {
  const [multi, quote] = await Promise.all([get(`/api/stock/${ticker}/trade-setup/multi?read_mode=retained`), get(`/api/stock/${ticker}/quote?read_mode=retained`)])
  const setups = {}
  for (const [interval, setup] of Object.entries(multi.setups ?? {})) {
    setups[interval] = { date: setup.date, close: round(setup.last_close), bias: setup.direction.bias, atr: round(setup.technicals.atr),
      market_time: multi.setup_read_metrics?.[interval]?.market_time ?? null,
      stops: (setup.stops ?? []).map(level), targets: (setup.targets ?? []).map(level) }
  }
  fixture.tickers[ticker] = {
    quote: [round(quote.price), quote.as_of, quote.trade_date],
    zones: (multi.confluence_zones ?? []).map(zone => [round(zone.low), round(zone.high), { STRONG_CONFLUENCE: 'S', CONFLUENCE: 'C', SINGLE_REFERENCE: '1' }[zone.strength], zone.intervals.join('+')]),
    setups,
  }
}
const text = JSON.stringify(fixture)
writeFileSync(out, text)
console.log(`${tickers.length} tickers, ${(text.length / 1024).toFixed(0)} KB`)
