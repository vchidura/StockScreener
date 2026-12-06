import { useCallback, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Link, Navigate, useLocation, useParams } from 'react-router-dom'
import TickerDetail, { type TickerView } from '../TickerDetail'
import EntityRail from './EntityRail'
import FinancialsView from './FinancialsView'
import { usePublishPageContext } from '../../layout/pageContext'
import { getEquitySecurityProfile, getOptionEventCalendar, getTickerWorkspacePublication, type TradeSetup } from '../../services/api'
import { usePublicationQuery } from '../publicationNavigation'
import { type SetupTimeframe } from './tickerShared'
import { marketWindowBuilding } from '../../utils/refreshTiming'
import './ticker.css'

const VIEWS: Array<{ value: TickerView; label: string }> = [
  { value: 'overview', label: 'Overview' },
  { value: 'timeframes', label: 'Timeframes' },
  { value: 'levels', label: 'Levels' },
  { value: 'fibonacci', label: 'Fibonacci' },
  { value: 'financials', label: 'Financials' },
]

export default function TickerWorkspace() {
  const { symbol = '', view } = useParams<{ symbol: string; view?: string }>()
  const location = useLocation()
  const active = (VIEWS.find(item => item.value === view)?.value ?? 'overview') as TickerView
  const [analysisInterval, setAnalysisInterval] = useState<SetupTimeframe>('1d')
  const [analysisSetup, setAnalysisSetup] = useState<{ snapshotId?: string; setup: TradeSetup | null } | null>(null)
  const realtimeOnly = import.meta.env.VITE_REALTIME_ONLY === 'true'
  const release = usePublicationQuery(
    `ticker-workspace:${symbol}`,
    (pin, session) => getTickerWorkspacePublication(
      symbol,
      pin,
      session,
      session !== undefined,
    ),
  )
  const publication = release.data?.publication
  const snapshotId = publication?.snapshot_id
  const onAnalysisSetupChange = useCallback((setup: TradeSetup | null) => {
    setAnalysisSetup({ snapshotId, setup })
  }, [snapshotId])
  const closingView = publication?.read_mode === 'SESSION_CLOSE'
  const readsEnabled = !realtimeOnly || !!publication
  const publicationLoading = realtimeOnly && !publication && !release.error
  const queryScope = realtimeOnly ? [publication?.cohort_id, snapshotId, ...(closingView ? ['session_close'] : [])] : []
  const publicationError = realtimeOnly ? release.error : null
  const referenceWarning = publicationError ?? publication?.section_warnings?.reference ?? null
  const laterActionEvidence = closingView && publication?.action_status === 'CHANGED'
  // Nov 12 (user): for the minute or two after each 5-minute mark the API reports the previous window as not current
  // while the new one is being built; within the normal build time the page shows no message (user: no "updating"
  // text either), and the warning appears only when the window is late.
  const marketWarning = closingView ? null : publication?.section_warnings?.market
  const technicalWarning = release.error ?? ([
    laterActionEvidence ? null : publication?.section_warnings?.actions,
    marketWarning && !marketWindowBuilding(Date.now(), publication?.market_time) ? marketWarning : null,
  ].filter(Boolean).join(' ') || null)
  const publicationNotice = laterActionEvidence
    ? `This saved view uses the ${publication.session} closing inputs. Newer corporate-action evidence is not included in these frozen inputs.`
    : null

  const { data: profile = null, isFetching: profileLoading } = useQuery({
    queryKey: ['equity-security-profile', symbol, ...queryScope],
    queryFn: () => getEquitySecurityProfile(symbol, snapshotId, closingView),
    enabled: !!symbol && readsEnabled,
    staleTime: 24 * 60 * 60 * 1000,
  })
  const {
    data: calendar = null,
    isFetching: calendarLoading,
    isError: calendarError,
  } = useQuery({
    queryKey: ['option-event-calendar', symbol, 30, ...queryScope],
    queryFn: () => getOptionEventCalendar(symbol, 30, snapshotId, closingView),
    enabled: !!symbol && active === 'overview' && readsEnabled,
    staleTime: 15 * 60 * 1000,
  })

  const company = profile?.security?.company_name ?? null

  // Nov 12 (user): the close price moved from the header to the chart's stats, before Period high.
  usePublishPageContext({
    eyebrow: profile?.security?.sector ?? 'Equity',
    title: company ? `${symbol.toUpperCase()} · ${company}` : symbol.toUpperCase(),
    detail: [profile?.security?.primary_exchange, profile?.security?.industry]
      .filter(Boolean)
      .join(' · ') || undefined,
    session: realtimeOnly ? '1d' : undefined,
  })

  if (view === 'scanner') {
    return <Navigate to={`/ticker/${symbol}${location.search}`} replace />
  }

  return (
    <div className="ticker-workspace">
      <nav className="ticker-tabs" aria-label="Ticker views">
        {VIEWS.map(item => (
          <Link
            key={item.value}
            to={`/ticker/${symbol}${item.value === 'overview' ? '' : `/${item.value}`}${location.search}`}
            className={item.value === active ? 'is-active' : undefined}
            aria-current={item.value === active ? 'page' : undefined}
          >
            {item.label}
          </Link>
        ))}
        {/* Dec 6 (user): the same stock's daily research read, one click away. */}
        <Link className="ticker-tabs__out" to={`/stocks/research?${new URLSearchParams({ ticker: symbol.toUpperCase() })}`}
          title={`Open ${symbol.toUpperCase()} in Stocks Research: trend, strategy history, volatility and levels by session`}>
          Stocks Research →
        </Link>
      </nav>

      <div className={active === 'overview' ? 'ticker-body ticker-body--with-rail' : 'ticker-body'}>
        <div className="ticker-main">
          <TickerDetail view={active} publication={publication} readsEnabled={readsEnabled}
            publicationLoading={publicationLoading}
            availabilityError={realtimeOnly ? technicalWarning : null}
            onRefreshPublication={realtimeOnly ? async () => {
              if (release.error) await release.retry()
              else await release.refresh()
            } : undefined}
            onAnalysisIntervalChange={setAnalysisInterval}
            onAnalysisSetupChange={onAnalysisSetupChange} />
          {active === 'financials' && <FinancialsView profile={profile} loading={publicationLoading || profileLoading}
            availabilityError={referenceWarning} />}
        </div>
        {active === 'overview' && (
          <EntityRail
            profile={profile}
            loading={publicationLoading || profileLoading}
            calendar={calendar}
            calendarLoading={publicationLoading || calendarLoading}
            calendarError={calendarError}
            referenceWarning={referenceWarning}
            calendarAvailabilityError={publicationError}
            publication={publication}
            publicationNotice={realtimeOnly ? publicationNotice : null}
            analysisInterval={analysisInterval}
            setup={analysisSetup?.snapshotId === snapshotId ? analysisSetup?.setup ?? null : null}
          />
        )}
      </div>
    </div>
  )
}
