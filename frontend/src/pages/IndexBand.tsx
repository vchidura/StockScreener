import { useQuery } from '@tanstack/react-query'
import { getIndexBand, type IndexBandRead } from '../services/api'

/** Nov 30 (user): SPY / QQQ against the intraday noise band, with the same-day at-the-money call and put from the
 * stored chain capture. Only these two names have the read. An observation, never a trade signal. */
export const INDEX_BAND_NAMES = ['SPY', 'QQQ']

const eastern = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hour: 'numeric', minute: '2-digit' })
const clock = (value: string | null | undefined) => (value ? `${eastern.format(new Date(value))} ET` : '—')
const price = (value: number | null | undefined) => (value == null ? '—' : value.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 }))
const signed = (fraction: number | null | undefined) => (fraction == null ? '—' : `${fraction >= 0 ? '+' : '−'}${Math.abs(fraction * 100).toFixed(2)}%`)

const REASONS: Record<string, string> = {
  HISTORY_SHORT: 'fewer than 14 full sessions of 5-minute bars',
  NO_OPENING_BAR: 'the session’s opening bar is not stored yet',
  NO_BARS: 'no 5-minute bars',
}

export function useIndexBand(underlyer: string) {
  return useQuery({
    queryKey: ['index-band', underlyer], queryFn: () => getIndexBand(underlyer),
    enabled: INDEX_BAND_NAMES.includes(underlyer), staleTime: 60_000, refetchInterval: 60_000, retry: false,
  })
}

function Leg({ name, leg }: { name: string; leg: NonNullable<IndexBandRead['same_day']>['call'] }) {
  return (
    <div><dt>Same-day {name}</dt>
      <dd>{leg ? `${leg.strike.toLocaleString('en-US')} · ${price(leg.bid)} / ${price(leg.ask)}` : '—'}
        <small>{leg ? `bid / ask, quote ${clock(leg.quote_at)}` : 'no same-day contract in the capture'}</small></dd></div>
  )
}

/** The four values as `<div><dt><dd>` cells: put them inside a `<dl>` styled by the page. */
export function IndexBandCells({ band }: { band?: IndexBandRead }) {
  if (!band?.available) {
    return <div><dt>Intraday band</dt><dd>—<small>{band ? REASONS[band.reason ?? ''] ?? 'not available' : 'reading…'}</small></dd></div>
  }
  const position = band.position === 'ABOVE' ? 'Above the band' : band.position === 'BELOW' ? 'Below the band' : 'Inside the band'
  const signal = band.signal
  return (
    <>
      <div><dt>Intraday band</dt><dd>{position}<small>{price(band.lower)} to {price(band.upper)} · price {price(band.price)} at {clock(band.as_of)}</small></dd></div>
      <div><dt>Band break today</dt><dd>{signal ? `${signal.side === 1 ? 'Up' : 'Down'} at ${clock(signal.bar_end)}` : 'None'}
        <small>{signal ? `${signed(signal.move_since_fraction)} in its direction since` : 'no half-hour close outside the band'}</small></dd></div>
      <Leg name="call" leg={band.same_day?.call ?? null} />
      <Leg name="put" leg={band.same_day?.put ?? null} />
    </>
  )
}

export const INDEX_BAND_NOTE = 'Intraday band: the usual move from the open at this time of day over the last 14 sessions. A break is an observation, not a trade signal; on 2024–2025 it did not pass its test. Option prices are from the stored chain capture and are minutes old.'
