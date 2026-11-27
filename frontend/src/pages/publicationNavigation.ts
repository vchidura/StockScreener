import { useEffect, useRef, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import type { DashboardPublication } from '../services/api'
import { realtimeCohortId, usePortalIdentity } from '../services/portalIdentity'
import { useOptionalSessionDate } from '../layout/sessionDate'
import { EQUITY_FIRST_CHECK_MS, msUntilWindowRead, windowTimeMs } from '../utils/refreshTiming'

const isTickerPath = (path: string) => /^\/ticker\/[^/]+(?:\/|$)/.test(path)
export const isTickerWorkspaceQuery = (name: string) => name.startsWith('ticker-workspace:')

export function publicationPath(path: string, snapshotId?: string, cohortId?: string, interval?: '1d' | '1h', sessionDate?: string) {
  if (import.meta.env.VITE_REALTIME_ONLY !== 'true' || (snapshotId === undefined && cohortId === undefined && sessionDate === undefined)) return path
  const cohort = cohortId ?? realtimeCohortId()
  const params = new URLSearchParams(cohort ? { cohort_id: cohort } : undefined)
  // Ticker pages resolve their own snapshot; a foreign release pin never travels to them.
  if (snapshotId !== undefined && !isTickerPath(path) && !isStrategyBoardPath(path)) params.set('snapshot_id', snapshotId)
  if (interval === '1h') params.set('interval', interval)
  if (sessionDate && isDailyStrategyPath(path)) params.set(path.startsWith('/strategy-research/') ? 'evaluation_session' : 'session_date', sessionDate)
  if (sessionDate && (isTickerPath(path) || path === '/overview')) params.set('session_date', sessionDate)
  return `${path}?${params}`
}

/* Paths that read a pinned strategy release. Nov 27: the five strategy pages no longer do (they read
   /api/strategies/board, which holds the release in the API's memory), so the shell must not treat them as
   release pages: that made the header's date list and the freshness banner ask /api/strategies/daily, a read of
   the whole release, on every strategy page. What is left are the retired addresses, which only redirect. */
export function isDailyStrategyPath(path: string) {
  return path.startsWith('/strategy-research/') || path === '/stocks/persistence' || path === '/strategies/overview'
}

/** The five strategy pages (Nov 27): they read the latest evaluation and take no release pin, in or out. */
export function isStrategyBoardPath(path: string) {
  return /^\/(gaps|ma-crossover|momentum-pullback|bearish-bounce|fibonacci)(?:\/|$)/.test(path)
}

export function navigationPublicationPath(path: string, sourcePath: string, snapshotId?: string, cohortId?: string, interval?: '1d' | '1h', sessionDate?: string) {
  const sourceTicker = /^\/ticker\/([^/]+)(?:\/|$)/.exec(sourcePath)?.[1]?.toUpperCase()
  const targetTicker = /^\/ticker\/([^/]+)(?:\/|$)/.exec(path)?.[1]?.toUpperCase()
  const changesTicker = (sourceTicker !== undefined || targetTicker !== undefined) && sourceTicker !== targetTicker
  const changesSummary = (sourcePath === '/overview' || path === '/overview') && sourcePath !== path
  const changesStrategyRelease = isDailyStrategyPath(sourcePath) !== isDailyStrategyPath(path) || isStrategyBoardPath(sourcePath) || isStrategyBoardPath(path)
  return publicationPath(path, changesTicker || changesSummary || changesStrategyRelease ? undefined : snapshotId, cohortId,
    isDailyStrategyPath(path) && isDailyStrategyPath(sourcePath) ? interval : undefined,
    (isDailyStrategyPath(path) && isDailyStrategyPath(sourcePath))
      || ((sourceTicker || sourcePath === '/overview') && (targetTicker || path === '/overview')) ? sessionDate : undefined)
}

export function useStrategyInterval(searchState?: { current: { pending: URLSearchParams } }): { interval: '1d' | '1h'; setInterval: (selected: '1d' | '1h') => void } {
  const [params, setParams] = useSearchParams()
  const interval = params.get('interval') === '1h' ? '1h' : '1d'
  const setInterval = (selected: '1d' | '1h') => setParams(previous => {
    const next = new URLSearchParams(searchState?.current.pending ?? previous)
    if (selected === (next.get('interval') ?? '1d')) return next
    if (selected === '1h') next.set('interval', selected)
    else next.delete('interval')
    next.delete('snapshot_id')
    next.delete('evaluation_session')
    const filter = next.get('strategy_filter')
    if (filter) next.set('strategy_filter', selected === '1h'
      ? filter.replace('_1D', '_1H').replace('FIBONACCI_1H_5', 'FIBONACCI_1H_ATR')
      : filter.replace('_1H', '_1D').replace('FIBONACCI_1D_ATR', 'FIBONACCI_1D_5'))
    if (searchState) searchState.current.pending = next
    return next
  }, { replace: true })
  return { interval, setInterval }
}

/** A window publishes every 5 minutes; this finds it soon after, and each new one reloads the page's reads.
 * Nov 12 (user): the check follows the window (40 s after each 5-minute mark, then every 10 s until it lands);
 * this interval applies only while no live window is expected (before the day's first window). */
const LIVE_PUBLICATION_POLL_MS = 30_000
const publicationWindowMs = (data: unknown) =>
  windowTimeMs((data as { publication?: { market_time?: string } } | undefined)?.publication?.market_time)

export function usePublicationQuery<T extends { publication: Pick<DashboardPublication, 'cohort_id' | 'snapshot_id'> & { session?: string } }>(
  name: string, load: (snapshotId?: string, sessionDate?: string) => Promise<T>,
  requireIdentity = false,
) {
  const realtimeOnly = import.meta.env.VITE_REALTIME_ONLY === 'true'
  const cohort = usePortalIdentity()?.equity?.cohort_id
  const [params, setParams] = useSearchParams()
  // Closing workspaces resolve their own date-bound identity, not an inherited hot pin.
  const internalWorkspace = isTickerWorkspaceQuery(name) || name === 'all-tickers'
  const inheritedCohort = params.get('cohort_id')
  // A link from an earlier session re-resolves to the current publication, because
  // its snapshot belongs to another cohort. Research identities are never replaced.
  const earlierSession = !!inheritedCohort && !!cohort && inheritedCohort !== cohort
  const pin = internalWorkspace || (earlierSession && !requireIdentity) ? undefined : params.get('snapshot_id') ?? undefined
  const internalSelection = !requireIdentity && pin === undefined
    && (internalWorkspace || name.startsWith('daily-'))
  const interval = name.startsWith('daily-') ? params.get('interval') ?? '1d' : '1d'
  // With no date chosen, a closing workspace reads the newest closed session by date, which the
  // API serves from that session's cohort. The current cohort holds no close during a session.
  const sessionStore = useOptionalSessionDate()
  const sessionsLoading = sessionStore?.loading ?? false
  const defaultSession = realtimeOnly && internalWorkspace ? sessionStore?.date || undefined : undefined
  const chosenSession = params.get('session_date')
  // The ticker page follows a running session: it reads the latest published window and keeps up with new ones.
  // All Tickers is built on daily results, so it stays on the last close and adds today's prices itself.
  const tickerWorkspace = isTickerWorkspaceQuery(name)
  const runningSession = realtimeOnly && internalWorkspace ? sessionStore?.runningSession ?? null : null
  const readingLive = runningSession !== null && (chosenSession === null || chosenSession === runningSession)
  const lastClose = readingLive ? sessionStore?.sessions.filter(session => session !== runningSession).pop() : undefined
  const sessionDate = readingLive ? (tickerWorkspace ? undefined : lastClose)
    : name.startsWith('daily-') || internalWorkspace ? chosenSession ?? defaultSession : undefined
  const scopeError = name.startsWith('daily-') && !['1d', '1h'].includes(interval)
    ? 'Unsupported strategy interval; no substitution was made.' : requireIdentity && earlierSession
    ? 'This research link belongs to another session; no substitution was made.'
    : requireIdentity && (!inheritedCohort || !pin)
      ? 'Daily strategy research requires explicit cohort and snapshot identities.' : null
  const queryClient = useQueryClient()
  const queryKey = (snapshotId?: string) => [name, cohort, snapshotId, ...(interval === '1h' ? ['1h'] : []),
    ...(sessionDate !== undefined ? [sessionDate] : [])]
  const key = queryKey(pin)
  const readSession = async (snapshotId: string | undefined, session: string | undefined) => {
    const result = await load(snapshotId, session)
    if (session !== undefined && result.publication.session !== session) {
      throw new Error('Stored publication does not match the selected trading session; no substitution was made.')
    }
    return result
  }
  const read = (snapshotId?: string) => readSession(snapshotId, sessionDate).catch(error => {
    // Before the day's first window publishes, the last close is the newest thing to show.
    if (sessionDate !== undefined || lastClose === undefined) throw error
    return readSession(snapshotId, lastClose)
  })
  const [refreshError, setRefreshError] = useState<string | null>(null)
  const [refreshing, setRefreshing] = useState(false)
  const generation = useRef(0)
  const refreshInFlight = useRef(false)
  useEffect(() => {
    setRefreshError(null)
    setRefreshing(false)
    refreshInFlight.current = false
    return () => { generation.current += 1; refreshInFlight.current = false }
  }, [name, cohort, pin, interval, sessionDate])
  const query = useQuery({
    queryKey: key,
    queryFn: () => {
      if (scopeError) throw new Error(scopeError)
      if (!internalWorkspace && !earlierSession && params.has('snapshot_id') && !pin) throw new Error('Requested snapshot identity is empty')
      return read(pin)
    },
    enabled: realtimeOnly && !(internalWorkspace && sessionDate === undefined && sessionsLoading),
    retry: false,
    staleTime: Infinity,
    refetchOnMount: internalSelection ? 'always' : undefined,
    refetchOnWindowFocus: false,
    refetchInterval: readingLive && tickerWorkspace
      ? current => msUntilWindowRead(Date.now(), publicationWindowMs(current.state.data), EQUITY_FIRST_CHECK_MS,
        LIVE_PUBLICATION_POLL_MS)
      : false,
  })
  const commit = (result: T) => {
    const snapshot = result.publication.snapshot_id
    queryClient.setQueryData(queryKey(snapshot), result)
    if (internalSelection) {
      queryClient.setQueryData(key, result)
      return
    }
    setParams(previous => {
      const next = new URLSearchParams(previous)
      next.set('cohort_id', result.publication.cohort_id ?? '')
      next.set('snapshot_id', snapshot)
      return next
    }, { replace: true })
  }
  useEffect(() => {
    if (realtimeOnly && query.data && !pin && !scopeError && !internalSelection) commit(query.data)
  }, [realtimeOnly, query.data, pin, scopeError, internalSelection])
  const refresh = async () => {
    if (refreshInFlight.current) return
    refreshInFlight.current = true
    const requestedGeneration = generation.current
    setRefreshError(null)
    setRefreshing(true)
    try {
      if (scopeError) throw new Error(scopeError)
      const complete = await read()
      if (generation.current === requestedGeneration) commit(complete)
    } catch (error) {
      if (generation.current === requestedGeneration) {
        setRefreshError(error instanceof Error ? error.message : 'Stored publication refresh failed')
      }
    } finally {
      if (generation.current === requestedGeneration) {
        refreshInFlight.current = false
        setRefreshing(false)
      }
    }
  }
  return {
    data: scopeError ? undefined : query.data,
    error: scopeError ?? refreshError ?? query.error?.message,
    loading: query.isFetching || refreshing,
    refresh,
    retry: () => {
      setRefreshError(null)
      return query.refetch()
    },
  }
}
