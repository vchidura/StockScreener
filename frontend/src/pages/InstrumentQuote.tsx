import { useQuery } from '@tanstack/react-query'
import { getLatestQuote, type MarketBoardInstrument } from '../services/api'
import { formatPercent, formatPrice, formatSession, isNumber, polarity } from './marketBoardModel'

/**
 * Dec 6 (user): the price and change of the instrument in focus beside a page's picker, as Stocks Research shows its stock.
 * The portal's latest stored quote (the same cache key as Stocks Research, so pages share one read; no polling, the page's
 * refresh reads it again), else the board's last close and one-day change.
 */
export default function InstrumentQuote({ item, name, session }: { item: MarketBoardInstrument; name: string; session: string }) {
  const ticker = item.ticker ?? ''
  const quote = useQuery({ queryKey: ['stock-research-quote', ticker], queryFn: () => getLatestQuote(ticker), enabled: Boolean(ticker), staleTime: 60_000, retry: false })
  if (!ticker) return null
  const live = quote.data?.ticker === ticker && isNumber(quote.data.price) ? quote.data : null
  const price = live ? live.price : item.close ?? null
  const change = live ? (isNumber(live.change_percent) ? live.change_percent / 100 : null) : item.return1
  const amount = live ? live.change : isNumber(price) && isNumber(change) ? price - price / (1 + change) : null
  const when = live
    ? `${live.source === 'daily' ? 'close' : 'as of'} ${new Date(live.as_of).toLocaleString('en-US', { timeZone: 'America/New_York', month: 'short', day: 'numeric', ...(live.source === 'daily' ? {} : { hour: 'numeric', minute: '2-digit' }) })}${live.source === 'daily' ? '' : ' ET'}`
    : `last close ${formatSession(item.session ?? session)}`
  return (
    <div className="ov-control mb-quote" aria-label={`${ticker} price, ${when}`} title={`${name} (${ticker}) · price ${when}`}>
      <span className="mb-quote__name">{name === ticker ? ticker : `${name} · ${ticker}`}</span>
      <div><strong>{formatPrice(price)}</strong>
        <b className={polarity(change)}>{isNumber(amount) ? `${amount >= 0 ? '+' : '−'}${formatPrice(Math.abs(amount))}` : ''} ({formatPercent(change)})</b></div>
    </div>
  )
}
