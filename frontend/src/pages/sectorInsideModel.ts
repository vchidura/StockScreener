import type { MarketBoardInstrument, MarketBoardResponse, MarketBoardRotation, StockResearchBoard } from '../services/api'
import { isNumber } from './marketBoardModel'

/** Dec 5 2026 (user, Sector Intelligence): the pure reads of one sector's inside - which tracked stocks belong to it,
    their returns, how they move with the sector ETF and with each other, breadth over time and each stock's rotation
    against the ETF. Everything is computed from the market board's own rows (each stock's 252 stored daily closes,
    aligned with the board's calendar), so a ticker added to the universe joins its sector's panels with no code change. */

/** Below this many stocks the correlation, spread and rotation panels say so instead of drawing a noisy number. */
export const MIN_STATS_MEMBERS = 5
/** Same rules as the board (backend market_board.py): 60 sessions for beta and correlation, 20 for rotation strength
    and its change over 5 sessions, five trail steps; a close within 2% of the 52-week high or low is "near" it. */
export const STATISTICS_WINDOW = 60
export const ROTATION_WINDOW = 20
export const ROTATION_STEP = 5
export const ROTATION_TRAIL = 5
export const DISPERSION_WINDOW = 20
export const NEAR_EXTREME = 0.02

/** Industry and theme ETFs shown beside the sector ETF they belong to, when they are tracked. Not sector rows. */
export const RELATED_ETFS: Record<string, string> = {
  SMH: 'XLK', SOXX: 'XLK', IGV: 'XLK', SKYY: 'XLK', HACK: 'XLK', CIBR: 'XLK',
  KRE: 'XLF', KBE: 'XLF', IAI: 'XLF',
  XBI: 'XLV', IBB: 'XLV', IHI: 'XLV',
  XOP: 'XLE', OIH: 'XLE', AMLP: 'XLE',
  XRT: 'XLY', XHB: 'XLY', ITB: 'XLY', IBUY: 'XLY',
  ITA: 'XLI', JETS: 'XLI', IYT: 'XLI', PAVE: 'XLI',
  GDX: 'XLB', XME: 'XLB', COPX: 'XLB', LIT: 'XLB',
  VNQ: 'XLRE', IYR: 'XLRE',
  SOCL: 'XLC',
  ICLN: 'XLU', TAN: 'XLU',
}

export interface SectorChoice {
  /** The address value: the sector ETF's ticker, or the sector key of a stock sector without a tracked ETF. */
  key: string
  name: string
  etf: MarketBoardInstrument | null
  /** The stock sectors (SIC groups) inside it; XLK holds two. */
  groups: MarketBoardInstrument[]
  members: MarketBoardInstrument[]
  related: MarketBoardInstrument[]
}

export const shortSectorName = (label: string) => label.replace(/^IT - /, '')

/** Every sector the board can look inside: each tracked sector ETF with the stocks of the stock sectors it stands for,
    then each stock sector whose ETF is not tracked. */
export function sectorChoices(board: Pick<MarketBoardResponse, 'instruments'> | undefined): SectorChoice[] {
  const instruments = board?.instruments ?? []
  const stocks = instruments.filter(item => item.kind === 'STOCK')
  const groups = instruments.filter(item => item.kind === 'SECTOR')
  const etfs = instruments.filter(item => item.kind === 'SECTOR_ETF')
  const membersOf = (keys: Set<string>) => stocks.filter(item => item.sector_key != null && keys.has(item.sector_key))
    .sort((left, right) => left.key.localeCompare(right.key))
  const choices: SectorChoice[] = etfs.map(etf => {
    const inside = groups.filter(group => group.proxy === etf.key)
    return {
      key: etf.key, name: etf.label, etf, groups: inside, members: membersOf(new Set(inside.map(group => group.key))),
      related: instruments.filter(item => item.kind === 'ETF' && item.ticker && RELATED_ETFS[item.ticker] === etf.key),
    }
  })
  for (const group of groups) {
    if (group.proxy && etfs.some(etf => etf.key === group.proxy)) continue
    choices.push({ key: group.key, name: shortSectorName(group.label), etf: null, groups: [group], members: membersOf(new Set([group.key])), related: [] })
  }
  return choices
}

/** The requested sector, else the one strongest against `benchmark` over 20 sessions among those with stocks. */
export function pickSector(choices: SectorChoice[], requested: string | null, benchmark: string): SectorChoice | undefined {
  const wanted = requested?.trim()
  const found = wanted ? choices.find(choice => choice.key.toUpperCase() === wanted.toUpperCase()) : undefined
  if (found) return found
  const strength = (choice: SectorChoice) => (choice.etf ?? choice.groups[0])?.relative?.[benchmark]?.['20']
  const ranked = choices.filter(choice => choice.members.length && isNumber(strength(choice)))
    .sort((left, right) => (strength(right) as number) - (strength(left) as number))
  return ranked[0] ?? choices.find(choice => choice.members.length) ?? choices[0]
}

/** The Sector Intelligence address of the sector a Sector Performance row belongs to, or null (a broad ETF). */
export function sectorAddressOf(item: MarketBoardInstrument | undefined, instruments: MarketBoardInstrument[]): string | null {
  if (!item) return null
  if (item.kind === 'SECTOR_ETF') return item.key
  const listed = (key: string | null) => key && instruments.some(other => other.key === key && other.kind === 'SECTOR_ETF') ? key : null
  if (item.kind === 'SECTOR') return listed(item.proxy) ?? item.key
  if (item.kind === 'STOCK' && item.sector_key) return listed(item.proxy) ?? item.sector_key
  if (item.kind === 'ETF' && item.ticker && RELATED_ETFS[item.ticker]) return listed(RELATED_ETFS[item.ticker])
  return null
}

/** The change of a close series over its last `sessions` sessions. */
export function changeOver(series: Array<number | null> | undefined, sessions: number, end?: number): number | null {
  const values = series ?? []
  const last = end ?? values.length - 1
  const first = last - sessions
  if (first < 0 || last >= values.length) return null
  const close = values[last]
  const start = values[first]
  return isNumber(close) && isNumber(start) && start > 0 ? close / start - 1 : null
}

/** The sessions a page range covers: '1d' one, '1w' five, else the number. */
export const rangeSessions = (range: string) => range === '1d' ? 1 : range === '1w' ? 5 : Number(range)

/** A row's return over the page range: today's change for 1D (it follows the running session), else from its closes. */
export function rangeReturn(item: MarketBoardInstrument | undefined, range: string): number | null {
  if (!item) return null
  if (range === '1d') return item.return1 ?? changeOver(item.series, 1)
  return changeOver(item.series, rangeSessions(range))
}

/** One-session returns aligned with the closes (null at the first close and around gaps). */
export function dailyReturns(series: Array<number | null> | undefined): Array<number | null> {
  const values = series ?? []
  return values.map((close, index) => {
    const before = index ? values[index - 1] : null
    return isNumber(close) && isNumber(before) && before > 0 ? close / before - 1 : null
  })
}

/** Beta and correlation of `own` daily returns against `reference` over the last `window` sessions; null with fewer
    than half the window of paired sessions (the board's rule). */
export function statisticsAgainst(own: Array<number | null> | undefined, reference: Array<number | null> | undefined, window = STATISTICS_WINDOW) {
  const left = dailyReturns(own)
  const right = dailyReturns(reference)
  const length = Math.min(left.length, right.length)
  const pairs: Array<[number, number]> = []
  for (let at = 0; at < Math.min(window, length); at += 1) {
    const a = left[left.length - 1 - at]
    const b = right[right.length - 1 - at]
    if (isNumber(a) && isNumber(b)) pairs.push([a, b])
  }
  if (pairs.length < window / 2) return { beta: null, correlation: null, sessions: pairs.length }
  const meanA = pairs.reduce((sum, pair) => sum + pair[0], 0) / pairs.length
  const meanB = pairs.reduce((sum, pair) => sum + pair[1], 0) / pairs.length
  let covariance = 0, varianceA = 0, varianceB = 0
  for (const [a, b] of pairs) {
    covariance += (a - meanA) * (b - meanB)
    varianceA += (a - meanA) ** 2
    varianceB += (b - meanB) ** 2
  }
  return {
    beta: varianceB > 0 ? covariance / varianceB : null,
    correlation: varianceA > 0 && varianceB > 0 ? covariance / Math.sqrt(varianceA * varianceB) : null,
    sessions: pairs.length,
  }
}

/** An equal-weight index of the members (1 at its first session) from their one-session returns, aligned with the
    closes - the same construction as the board's sector rows. */
export function equalWeight(members: Array<Array<number | null> | undefined>): Array<number | null> {
  const returns = members.map(dailyReturns)
  const length = Math.max(0, ...members.map(series => series?.length ?? 0))
  const result: Array<number | null> = []
  let level: number | null = null
  for (let at = 0; at < length; at += 1) {
    const values = returns.map(series => series[at]).filter(isNumber)
    if (level == null) {
      if (members.some(series => isNumber(series?.[at]))) level = 1
    } else if (values.length) {
      level *= 1 + values.reduce((sum, value) => sum + value, 0) / values.length
    }
    result.push(level)
  }
  return result
}

/** Per session, the share of members whose close is above its own `length`-session average (members without that
    many closes yet are not counted); null where none is counted. */
export function aboveAverageHistory(members: Array<Array<number | null> | undefined>, length: number) {
  const size = Math.max(0, ...members.map(series => series?.length ?? 0))
  const above = new Array<number>(size).fill(0)
  const counted = new Array<number>(size).fill(0)
  for (const series of members) {
    const values = series ?? []
    let sum = 0, run = 0
    for (let at = 0; at < values.length; at += 1) {
      const close = values[at]
      if (!isNumber(close)) { sum = 0; run = 0; continue }
      sum += close
      run += 1
      if (run > length) { sum -= values[at - length] as number; run = length }
      if (run === length) {
        counted[at] += 1
        if (close > sum / length) above[at] += 1
      }
    }
  }
  return { share: counted.map((count, at) => (count ? above[at] / count : null)), counted }
}

/**
 * Per session, how the members moved together over the `window` sessions before it: the average correlation of every
 * pair of members' daily returns (from the variance of the sum of standardised returns, exact for members with a full
 * window), and the spread (standard deviation) of their `spreadWindow`-session returns. Null where fewer than
 * MIN_STATS_MEMBERS members have the data.
 */
export function comovementHistory(members: Array<Array<number | null> | undefined>, window = STATISTICS_WINDOW, spreadWindow = DISPERSION_WINDOW) {
  const returns = members.map(dailyReturns)
  const size = Math.max(0, ...members.map(series => series?.length ?? 0))
  const correlation: Array<number | null> = []
  const spread: Array<number | null> = []
  const counted: number[] = []
  for (let end = 0; end < size; end += 1) {
    const standardised: number[][] = []
    if (end - window + 1 >= 1) {
      for (const series of returns) {
        const slice = series.slice(end - window + 1, end + 1)
        if (slice.length !== window || !slice.every(isNumber)) continue
        const values = slice as number[]
        const mean = values.reduce((sum, value) => sum + value, 0) / window
        const deviation = Math.sqrt(values.reduce((sum, value) => sum + (value - mean) ** 2, 0) / window)
        if (deviation > 0) standardised.push(values.map(value => (value - mean) / deviation))
      }
    }
    const n = standardised.length
    if (n >= MIN_STATS_MEMBERS) {
      let variance = 0
      for (let at = 0; at < window; at += 1) {
        let total = 0
        for (const values of standardised) total += values[at]
        variance += total * total
      }
      variance /= window
      correlation.push((variance - n) / (n * (n - 1)))
    } else {
      correlation.push(null)
    }
    counted.push(n)
    const moves = members.map(series => changeOver(series, spreadWindow, end)).filter(isNumber)
    if (moves.length >= MIN_STATS_MEMBERS) {
      const mean = moves.reduce((sum, value) => sum + value, 0) / moves.length
      spread.push(Math.sqrt(moves.reduce((sum, value) => sum + (value - mean) ** 2, 0) / moves.length))
    } else {
      spread.push(null)
    }
  }
  return { correlation, spread, counted }
}

export function rotationState(strength: number, change: number) {
  if (strength > 0) return change > 0 ? 'LEADING_STRENGTHENING' : 'LEADING_WEAKENING'
  return change > 0 ? 'LAGGING_IMPROVING' : 'LAGGING_DETERIORATING'
}

/** A member's rotation against a reference series (the sector ETF, or the sector average without one), by the board's
    rule; `sessions` labels the closes (the board calendar's tail). Null unless the latest step exists. */
export function rotationAgainst(own: Array<number | null> | undefined, reference: Array<number | null> | undefined, sessions: string[]): MarketBoardRotation | null {
  const length = Math.min(own?.length ?? 0, reference?.length ?? 0)
  if (!length) return null
  const a = (own ?? []).slice(-length)
  const b = (reference ?? []).slice(-length)
  const labels = sessions.slice(-length)
  const end = length - 1
  const strength = (at: number) => {
    const mine = changeOver(a, ROTATION_WINDOW, at)
    const theirs = changeOver(b, ROTATION_WINDOW, at)
    return mine == null || theirs == null ? null : mine - theirs
  }
  const trail: MarketBoardRotation['trail'] = []
  for (let step = ROTATION_TRAIL - 1; step >= 0; step -= 1) {
    const at = end - step * ROTATION_STEP
    const now = strength(at)
    const before = strength(at - ROTATION_STEP)
    if (now != null && before != null) trail.push({ session: labels[at] ?? String(at), strength: now, change: now - before })
  }
  if (!trail.length || trail[trail.length - 1].session !== (labels[end] ?? String(end))) return null
  const last = trail[trail.length - 1]
  return { state: rotationState(last.strength, last.change), trail }
}

/** Now: advancers, stocks above their 20/50/200-day averages, and near their 52-week high or low (within 2%). */
export function breadthNow(members: MarketBoardInstrument[]) {
  const above = (length: string) => {
    const known = members.map(item => item.above_sma?.[length]).filter((value): value is boolean => value != null)
    return { above: known.filter(Boolean).length, evaluated: known.length }
  }
  const near = (side: 'high' | 'low') => members.filter(item => {
    const close = item.close
    const level = item.range252?.[side]
    if (!isNumber(close) || !isNumber(level)) return false
    return side === 'high' ? close >= level * (1 - NEAR_EXTREME) : close <= level * (1 + NEAR_EXTREME)
  }).map(item => item.key)
  const moved = members.filter(item => isNumber(item.return1))
  return {
    advancing: moved.filter(item => (item.return1 as number) > 0).length,
    declining: moved.filter(item => (item.return1 as number) < 0).length,
    moved: moved.length,
    sma20: above('20'), sma50: above('50'), sma200: above('200'),
    nearHigh: near('high'), nearLow: near('low'),
  }
}

/** Each member's share of the members' equal-weight move over the range: its return divided by the member count, in
    the same units as the average (so the shares add up to it). Not a share of the ETF's move: the ETF is cap-weighted
    and its holdings are not stored. */
export function contributions(returns: Record<string, number | null>) {
  const known = Object.entries(returns).filter((entry): entry is [string, number] => isNumber(entry[1]))
  const count = known.length
  const average = count ? known.reduce((sum, [, value]) => sum + value, 0) / count : null
  return { average, count, byTicker: Object.fromEntries(known.map(([ticker, value]) => [ticker, value / count])) as Record<string, number> }
}

/** The average pairwise correlation of the members' daily returns over the last `window` sessions (the latest point of
    `comovementHistory`), or null with fewer than MIN_STATS_MEMBERS members with a full window. */
export function averageCorrelationNow(members: Array<Array<number | null> | undefined>, window = STATISTICS_WINDOW): number | null {
  const standardised: number[][] = []
  for (const series of members) {
    const returns = dailyReturns(series)
    const slice = returns.slice(-window)
    if (slice.length !== window || !slice.every(isNumber)) continue
    const values = slice as number[]
    const mean = values.reduce((sum, value) => sum + value, 0) / window
    const deviation = Math.sqrt(values.reduce((sum, value) => sum + (value - mean) ** 2, 0) / window)
    if (deviation > 0) standardised.push(values.map(value => (value - mean) / deviation))
  }
  const n = standardised.length
  if (n < MIN_STATS_MEMBERS) return null
  let variance = 0
  for (let at = 0; at < window; at += 1) {
    let total = 0
    for (const values of standardised) total += values[at]
    variance += total * total
  }
  return (variance / window - n) / (n * (n - 1))
}

export interface SectorParticipation {
  choice: SectorChoice
  stocks: number
  breadth: ReturnType<typeof breadthNow>
  /** The stocks' equal-weight return over the range minus the sector ETF's; null without a tracked ETF. */
  averageEdge: number | null
  cohesion: number | null
}

/** Dec 5 (user, Sector Performance): how broad each sector's move is - one row per sector with tracked stocks. */
export function sectorParticipation(choices: SectorChoice[], range: string): SectorParticipation[] {
  return choices.filter(choice => choice.members.length).map(choice => {
    const average = contributions(Object.fromEntries(choice.members.map(item => [item.key, rangeReturn(item, range)]))).average
    const etfReturn = choice.etf ? rangeReturn(choice.etf, range) : null
    return {
      choice,
      stocks: choice.members.length,
      breadth: breadthNow(choice.members),
      averageEdge: isNumber(average) && isNumber(etfReturn) ? average - etfReturn : null,
      cohesion: averageCorrelationNow(choice.members.map(item => item.series)),
    }
  })
}

export interface SectorSetup {
  key: string
  label: string
  long: string[]
  short: string[]
  /** Tickers whose setup in this strategy became active on the last session. */
  fresh: string[]
}

/** Dec 5 (user, Sector Intelligence): the active strategy setups among a sector's stocks, one entry per strategy with
    at least one, most stocks first. A lane's last cell is [direction, strength]; strength 2 is an active setup (the
    rule the All Tickers chips and the Stocks Research board use). `new_today` carries strategy labels. */
export function sectorSetups(research: Pick<StockResearchBoard, 'strategies' | 'rows'> | undefined, tickers: string[]) {
  const wanted = new Set(tickers)
  const rows = (research?.rows ?? []).filter(row => wanted.has(row.ticker))
  const setups: SectorSetup[] = (research?.strategies ?? []).map(strategy => {
    const entry: SectorSetup = { key: strategy.key, label: strategy.label, long: [], short: [], fresh: [] }
    for (const row of rows) {
      const cells = row.lanes?.[strategy.key]
      const last = cells?.[cells.length - 1]
      if (!last || last[1] !== 2 || !last[0]) continue
      ;(last[0] > 0 ? entry.long : entry.short).push(row.ticker)
      if (row.new_today.includes(strategy.label)) entry.fresh.push(row.ticker)
    }
    entry.long.sort()
    entry.short.sort()
    return entry
  }).filter(entry => entry.long.length + entry.short.length > 0)
    .sort((left, right) => right.long.length + right.short.length - (left.long.length + left.short.length) || left.label.localeCompare(right.label))
  const withSetup = new Set(setups.flatMap(entry => [...entry.long, ...entry.short]))
  return { setups, stocks: withSetup.size, fresh: new Set(setups.flatMap(entry => entry.fresh)).size, read: rows.length }
}
