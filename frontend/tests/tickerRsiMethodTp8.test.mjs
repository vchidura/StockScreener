// G102 TP8 (Nov 22): the chart RSI pane and the RSI definition follow `technicals.rsi_method`; absent = as before.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import Module from 'node:module'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import test from 'node:test'
import { build } from 'esbuild'

async function bundle(entry, exports) {
  const source = `export { ${exports.join(', ')} } from ${JSON.stringify(fileURLToPath(new URL(entry, import.meta.url)))}
export { createElement } from 'react'
export { renderToStaticMarkup } from 'react-dom/server'`
  const result = await build({
    stdin: { contents: source, resolveDir: fileURLToPath(new URL('..', import.meta.url)), loader: 'js' },
    bundle: true, write: false, platform: 'node', format: 'cjs', logLevel: 'silent',
    loader: { '.css': 'empty' }, jsx: 'automatic',
    define: { 'import.meta.env': '{"VITE_REALTIME_ONLY":"true"}' },
  })
  const filename = fileURLToPath(new URL(`./bundle-${path.basename(entry)}.cjs`, import.meta.url))
  const module = new Module(filename)
  module.filename = filename
  module.paths = Module._nodeModulePaths(path.dirname(filename))
  module._compile(result.outputFiles[0].text, filename)
  return module.exports
}

// A deterministic 60-bar close series with rises, falls and one unchanged bar.
const closes = Array.from({ length: 60 }, (_, index) =>
  Number((100 + 6 * Math.sin(index / 3) + 0.15 * index + (index % 7 === 0 ? -1.3 : 0.4) + (index === 20 ? 0 : 0)).toFixed(2)))
closes[21] = closes[20]
const bars = closes.map((close, index) => ({ time: 1_790_000_000 + index * 1800, open: close, high: close, low: close, close, volume: 1 }))

// The pane as it was before TP8.
const previousRsi = (data, period = 14) => data.map((point, index) => {
  if (index < period) return { time: point.time }
  let gains = 0
  let losses = 0
  for (let cursor = index - period + 1; cursor <= index; cursor += 1) {
    const change = data[cursor].close - data[cursor - 1].close
    if (change >= 0) gains += change
    else losses -= change
  }
  const averageGain = gains / period
  const averageLoss = losses / period
  const value = averageLoss === 0 ? 100 : 100 - 100 / (1 + averageGain / averageLoss)
  return { time: point.time, value: Number(value.toFixed(2)) }
})

// Wilder's RSI written from the definition, independently of the page code.
const referenceWilder = (data, period = 14) => {
  const changes = data.slice(1).map((point, index) => point.close - data[index].close)
  const gains = changes.map(change => Math.max(change, 0))
  const losses = changes.map(change => Math.max(-change, 0))
  const mean = values => values.reduce((sum, value) => sum + value, 0) / values.length
  const out = [{ time: data[0].time }]
  let averageGain = 0
  let averageLoss = 0
  changes.forEach((_, index) => {
    if (index < period - 1) { out.push({ time: data[index + 1].time }); return }
    if (index === period - 1) {
      averageGain = mean(gains.slice(0, period))
      averageLoss = mean(losses.slice(0, period))
    } else {
      averageGain = (averageGain * (period - 1) + gains[index]) / period
      averageLoss = (averageLoss * (period - 1) + losses[index]) / period
    }
    const value = averageLoss === 0 ? 100 : 100 - 100 / (1 + averageGain / averageLoss)
    out.push({ time: data[index + 1].time, value: Number(value.toFixed(2)) })
  })
  return out
}

test('TP8: without a reported method the RSI pane is the simple-average series, exactly as before', async () => {
  const { buildRsiSeries } = await bundle('../src/pages/ticker/tickerShared.tsx', ['buildRsiSeries'])
  assert.deepEqual(buildRsiSeries(bars), previousRsi(bars))
  assert.deepEqual(buildRsiSeries(bars, 14, undefined), previousRsi(bars))
  assert.deepEqual(buildRsiSeries(bars, 14, 'OFF'), previousRsi(bars))
  assert.deepEqual(buildRsiSeries(bars.slice(0, 10)), previousRsi(bars.slice(0, 10)))
})

test('TP8: with rsi_method WILDER the pane is the Wilder series', async () => {
  const { buildRsiSeries } = await bundle('../src/pages/ticker/tickerShared.tsx', ['buildRsiSeries'])
  const wilder = buildRsiSeries(bars, 14, 'WILDER')
  const reference = referenceWilder(bars)
  assert.equal(wilder.length, bars.length)
  wilder.forEach((point, index) => {
    assert.equal(point.time, reference[index].time)
    if (reference[index].value === undefined) assert.equal(point.value, undefined, `bar ${index}`)
    else assert.ok(Math.abs(point.value - reference[index].value) <= 0.011, `bar ${index}: ${point.value} vs ${reference[index].value}`)
  })
  // the first value is the seed (the simple mean of the first 14 changes); later bars differ from the simple series
  const simple = buildRsiSeries(bars)
  assert.equal(wilder[13].value, undefined)
  assert.equal(wilder[14].value, simple[14].value)
  assert.ok(wilder.slice(15).some((point, index) => Math.abs(point.value - simple[index + 15].value) > 1))
  assert.deepEqual(buildRsiSeries(bars.slice(0, 10), 14, 'WILDER').map(point => point.value), Array(10).fill(undefined))
  const rising = bars.map((bar, index) => ({ ...bar, close: 100 + index }))
  assert.equal(buildRsiSeries(rising, 14, 'WILDER').at(-1).value, 100)
})

test('TP8: the RSI definition names the method the setup reports', async () => {
  const { GLOSSARY, TIMEFRAME_TERMS, glossaryTitle, Abbr, AbbreviationLegend, createElement, renderToStaticMarkup } = await bundle(
    '../src/pages/ticker/tickerGlossary.tsx', ['GLOSSARY', 'TIMEFRAME_TERMS', 'glossaryTitle', 'Abbr', 'AbbreviationLegend'])
  assert.match(GLOSSARY.RSI.meaning, /Uses simple averages/)
  assert.equal(glossaryTitle('RSI'), `${GLOSSARY.RSI.name}: ${GLOSSARY.RSI.meaning}`)
  assert.equal(glossaryTitle('RSI', undefined), glossaryTitle('RSI'))
  assert.match(glossaryTitle('RSI', 'WILDER'), /Wilder smoothing, as charting platforms show it/)
  assert.doesNotMatch(glossaryTitle('RSI', 'WILDER'), /simple averages/)
  assert.equal(glossaryTitle('ATR', 'WILDER'), glossaryTitle('ATR'))
  const plain = renderToStaticMarkup(createElement(AbbreviationLegend, { terms: TIMEFRAME_TERMS }))
  const wilder = renderToStaticMarkup(createElement(AbbreviationLegend, { terms: TIMEFRAME_TERMS, rsiMethod: 'WILDER' }))
  assert.match(plain, /Uses simple averages/)
  assert.match(wilder, /Wilder smoothing, as charting platforms show it/)
  assert.doesNotMatch(wilder, /Uses simple averages/)
  assert.equal(wilder.match(/<dt>/g).length, TIMEFRAME_TERMS.length)
  assert.match(renderToStaticMarkup(createElement(Abbr, { term: 'RSI' })), /Uses simple averages/)
  assert.match(renderToStaticMarkup(createElement(Abbr, { term: 'RSI', rsiMethod: 'WILDER' })), /Wilder smoothing/)
})

test('TP8: the ticker page passes the reported method to the pane and the definitions', () => {
  const page = readFileSync(new URL('../src/pages/TickerDetail.tsx', import.meta.url), 'utf8')
  assert.match(page, /const rsiMethod = tradeSetup\?\.technicals\.rsi_method/)
  assert.match(page, /buildRsiSeries\(finalizedChartData, 14, rsiMethod\)/)
  assert.match(page, /\[showRsi, finalizedChartData, interval, rsiMethod\]/)
  assert.match(page, /<Abbr term="RSI" rsiMethod=\{setup\.technicals\.rsi_method\} \/>/)
  assert.match(page, /<AbbreviationLegend terms=\{TIMEFRAME_TERMS\} rsiMethod=\{rsiMethod\} \/>/)
  const api = readFileSync(new URL('../src/services/api.ts', import.meta.url), 'utf8')
  assert.match(api, /rsi_method\?: 'WILDER'/)
  assert.match(api, /atr_method\?: 'WILDER'/)
})
