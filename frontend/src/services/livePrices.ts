import { useMemo } from 'react'
import { useQuery } from '@tanstack/react-query'
import {
  getAllTickersClosingSessions,
  getChartData,
  getLatestQuote,
  getLatestQuotesBatch,
  getSessionBarsBatch,
  type ChartDataPoint,
  type LatestQuote,
  type TickerOverviewRow,
} from './api'

/**
 * Daily pages hold the last close until today's close is saved. During a session this adds today's
 * price from the latest published window, so a page never shows yesterday's price as current.
 * Moving averages, momentum, setups and screen criteria stay on the last close: they are daily results.
 */
export interface LivePrice {
  ticker: string
  price: number
  changePercent: number | null
  asOf: string
  open: number | null
  high: number | null
  low: number | null
  volume: number | null
}

const QUOTE_POLL_MS = 60_000
const newYorkDate = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York' })

/**
 * Dec 1: a '1m_live' quote carries the day's bar so far, built from the same final 1-minute bars as its price, so its
 * open, high, low and volume are today's from the open (the session bars hold the last session's until the first 5m
 * publication, and lag the price by up to five minutes after it).
 */
const minuteSessionBar = (quote: LatestQuote) => (quote.source === '1m_live' && quote.session_bar ? quote.session_bar : null)

/** Today's price and session range, or null when the quote is from an earlier session. */
export function toLivePrice(quote: LatestQuote, bars: ChartDataPoint[] | undefined, session: string): LivePrice | null {
  if (quote.trade_date !== session) return null
  const day = minuteSessionBar(quote)
  if (day) {
    return {
      ticker: quote.ticker,
      price: quote.price,
      changePercent: quote.change_percent,
      asOf: quote.as_of,
      open: day.open,
      high: day.high,
      low: day.low,
      volume: day.volume,
    }
  }
  const today = (bars ?? []).filter(bar => newYorkDate.format(new Date(bar.time * 1000)) === session)
  return {
    ticker: quote.ticker,
    price: quote.price,
    changePercent: quote.change_percent,
    asOf: quote.as_of,
    open: today.length ? today[0].open : null,
    high: today.length ? Math.max(...today.map(bar => bar.high)) : null,
    low: today.length ? Math.min(...today.map(bar => bar.low)) : null,
    volume: today.length ? today.reduce((total, bar) => total + bar.volume, 0) : null,
  }
}

const percentFrom = (price: number, base: number | null) => (base ? (price / base - 1) * 100 : null)

export function withLiveOverview(row: TickerOverviewRow, live: LivePrice | undefined, session: string): TickerOverviewRow {
  if (!live) return row
  return {
    ...row,
    date: session,
    open: live.open ?? row.open,
    high: live.high ?? row.high,
    low: live.low ?? row.low,
    close: live.price,
    volume: live.volume ?? row.volume,
    chg_pct: live.changePercent ?? row.chg_pct,
    // A part-day volume against a full-day average would read as a collapse in volume.
    rel_vol: null,
    pct_from_high: percentFrom(live.price, row.high_52w),
    pct_from_low: percentFrom(live.price, row.low_52w),
    dist_200: percentFrom(live.price, row.sma_200),
    dist_200w: percentFrom(live.price, row.wsma_200),
  }
}

export function withLiveScreeningRow<T extends { ticker: string; values: Record<string, number | string | null> }>(
  row: T, live: LivePrice | undefined,
): T {
  if (!live) return row
  return {
    ...row,
    values: {
      ...row.values,
      price: live.price,
      change: live.changePercent === null ? row.values.change : live.changePercent / 100,
      volume: live.volume ?? row.values.volume,
    },
  } as T
}

/**
 * A stored alert holds no current price. During its session the latest published price fills that in,
 * with the direction-adjusted move from the trigger. It is a comparison, not a fill: paper entry, exit
 * and paper return stay empty until something produces them.
 */
export function withLiveAlert<T extends {
  direction: number
  trigger_price: number | null
  latest_price: number | null
  latest_price_at: string | null
  price_return: number | null
  price_return_status: string
}>(row: T, live: LivePrice | undefined): T {
  if (!live || row.latest_price !== null || !row.trigger_price || Math.abs(row.direction) !== 1) return row
  return {
    ...row,
    latest_price: live.price,
    latest_price_at: live.asOf,
    price_return: row.direction * (live.price / row.trigger_price - 1),
    price_return_status: 'LATEST_PUBLISHED_WINDOW',
  }
}

/** Market Conditions pairs each price with its day change, so the two must come from the same moment. */
export function withLiveFact<T extends { value?: { close?: number | null; return1?: number | null } | null }>(
  fact: T, live: LivePrice | undefined,
): T {
  if (!live || !fact.value) return fact
  return {
    ...fact,
    value: {
      ...fact.value,
      close: live.price,
      return1: live.changePercent === null ? fact.value.return1 : live.changePercent / 100,
    },
  } as T
}

export const formatLiveTime = (asOf: string) => `${new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York', hour: 'numeric', minute: '2-digit',
}).format(new Date(asOf))} ET`

/**
 * The session live prices follow, from a closing-sessions answer. Dec 1: an API that names `running_session` (the
 * exchange session open at its clock, REALTIME_V2_API_LIVE_1M_QUOTES=ON) is followed from the open, before today's
 * first window publishes; without the field, today's publication decides, as before.
 */
export function runningSessionOf(data: {
  running_session?: string | null; current_session?: string | null; current_is_session_close?: boolean
} | undefined): string | null {
  if (typeof data?.running_session === 'string' && data.running_session) return data.running_session
  return data?.current_is_session_close === false ? data.current_session ?? null : null
}

/** Today while its session runs, on any page. Null once its close is saved, or outside the realtime portal. */
export function useRunningSession(): string | null {
  const { data } = useQuery({
    queryKey: ['running-session'],
    queryFn: getAllTickersClosingSessions,
    staleTime: QUOTE_POLL_MS,
    refetchInterval: QUOTE_POLL_MS,
    enabled: import.meta.env.VITE_REALTIME_ONLY === 'true',
  })
  return runningSessionOf(data)
}

/** One ticker's failed read leaves that row on the last close; it never blanks the page. */
const settled = async <T,>(tickers: string[], read: (ticker: string) => Promise<T>) => {
  const results = await Promise.allSettled(tickers.map(read))
  return new Map(tickers.flatMap((ticker, index) => {
    const result = results[index]
    return result.status === 'fulfilled' ? [[ticker, result.value] as const] : []
  }))
}

/**
 * Nov 24: one read for every member instead of one per ticker (a page of 100 names sent 100 quote reads a minute).
 * An API without the batch route answers null once; from then on, and for a ticker the batch does not hold, the
 * per-ticker read is used. A failed batch read (busy, offline) is an error like any other: it is retried, never
 * replaced by a fan-out.
 */
let batchReads = true
export const picked = <T,>(tickers: string[], all: Record<string, T>) =>
  new Map(tickers.flatMap(ticker => (Object.prototype.hasOwnProperty.call(all, ticker) ? [[ticker, all[ticker]] as const] : [])))

export async function batched<T>(
  tickers: string[], batch: () => Promise<Record<string, T> | null>, read: (ticker: string) => Promise<T>,
): Promise<Map<string, T>> {
  if (batchReads) {
    const all = await batch()
    if (all !== null) return picked(tickers, all)
    batchReads = false
  }
  return settled(tickers, read)
}

/** The newest `as_of` of today's quotes (`needsBars`: of those without their own 1m session bar), or null. */
export function newestAsOf(quotes: Map<string, LatestQuote> | undefined, session: string | null, needsBars: boolean): string | null {
  const times = [...(quotes?.values() ?? [])]
    .filter(quote => quote.trade_date === session && !(needsBars && minuteSessionBar(quote)))
    .map(quote => quote.as_of)
  return times.length ? times.reduce((newest, time) => (Date.parse(time) > Date.parse(newest) ? time : newest)) : null
}

export function useLivePrices(tickers: string[], session: string | null) {
  const scope = tickers.join(',')
  const active = session !== null && tickers.length > 0
  const { data: quotes } = useQuery({
    queryKey: ['live-quotes', session, scope],
    queryFn: () => batched(tickers, getLatestQuotesBatch, ticker => getLatestQuote(ticker)),
    enabled: active,
    refetchInterval: QUOTE_POLL_MS,
    placeholderData: previous => previous,
  })
  // Quotes are cheap and tell us when a window has published; bars are read only then.
  const asOf = useMemo(() => newestAsOf(quotes, session, false), [quotes, session])
  // Dec 1: a '1m_live' quote brings its own session range, so only the other quotes of today ask for the bars (with
  // every quote on 1m the bars are not read at all; without '1m_live' quotes this is `asOf`, as before).
  const barsAsOf = useMemo(() => newestAsOf(quotes, session, true), [quotes, session])
  const { data: bars } = useQuery({
    queryKey: ['live-bars', session, scope, barsAsOf],
    queryFn: () => batched(tickers, getSessionBarsBatch, ticker => getChartData(ticker, '1d', '5m')),
    enabled: active && barsAsOf !== null,
    staleTime: Infinity,
    placeholderData: previous => previous,
  })
  const prices = useMemo(() => {
    const result = new Map<string, LivePrice>()
    if (!active || !session) return result
    quotes?.forEach((quote, ticker) => {
      const live = toLivePrice(quote, bars?.get(ticker), session)
      if (live) result.set(ticker, live)
    })
    return result
  }, [active, session, quotes, bars])
  return { prices, asOf: active ? asOf : null }
}
