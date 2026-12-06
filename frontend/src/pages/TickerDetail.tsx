import { useState, useEffect, useRef, useCallback, useMemo } from 'react'
import { useParams } from 'react-router-dom'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { ChevronDown, ChevronUp, Eraser, Layers, ScanLine, TrendingUp, X } from 'lucide-react'
import {
  createChart,
  IChartApi,
  ISeriesApi,
  CandlestickData,
  HistogramData,
  Time,
  CandlestickSeries,
  HistogramSeries,
  LineSeries,
  LineType,
  TickMarkType,
} from 'lightweight-charts'
import { 
  getChartData,
  getChartFormingBar,
  withFormingBar,
  getChartPatterns,
  getPriceChannel,
  scanTickerChartPatterns,
  getLatestQuote, 
  getMultiTradeSetup,
  setupReasonNote,
  getOptionDealerLevels,
  getOptionExposureNames,
  ChartDataPoint,
  FormingChartPattern,
  MultiTradeSetupResponse,
  type TickerWorkspacePublication,
  type TradeSetup,
} from '../services/api'
import { getStockContext } from '../services/stockContext'
import { TickerEquityContext } from './EquityContextPanels'
import { formingPatternRead, isShownPattern } from '../utils/formingPatterns'

import {
  INFO,
  INFO_SOFT,
  INK,
  INTERVAL_NOUN,
  LABEL,
  LINE,
  MUTED,
  NEG,
  NEG_SOFT,
  PANEL,
  PATTERN_INTERVAL_LABEL,
  PATTERN_INTERVAL_ORDER,
  POS,
  POS_SOFT,
  Pill,
  SESSION_BARS,
  SETUP_INTERVALS,
  SURFACE,
  type SetupTimeframe,
  StructureRead,
  Tile,
  VolatilityTrack,
  WARN,
  WARN_SOFT,
  DirectionStrengthTrack,
  buildBollingerBands,
  buildEmaSeries,
  buildRsiSeries,
  buildSmaSeries,
  crossFrameReading,
  defaultPeriodForInterval,
  formatChartTick,
  formatChartTime,
  formatQuoteTime,
  formatTickerReadError,
  getVisibleChartData,
  gradeDetail,
  gradeTone,
  money,
  parsePatternChoice,
  patternChoiceValue,
  plainPct,
  priceChannelReading,
  resolveAnalysisInterval,
  sideOfBias,
  signedPct,
  supportsPatternInterval,
  trendTone,
} from './ticker/tickerShared'
import { NO_TREND_ADX, trendLabel } from './setupPresentation'
import { MAX_STOP_PCT, buildTradePlan, evaluatePlan } from './ticker/tickerPlan'
import PriceLadder, { type LadderBadge, type LadderRow } from './ticker/PriceLadder'
import { Abbr, AbbreviationLegend, TIMEFRAME_TERMS } from './ticker/tickerGlossary'
import { VolumeFlowRead } from './ticker/VolumeFlow'
import { resolveChartTheme, useChartTheme } from './ticker/chartTheme'
import { confluenceZonesAtPrice, fibonacciPriceContext } from './ticker/priceContext'
import { CHART_PERIODS, selectChartPatterns, useChartPreferences } from './ticker/chartPreferences'
import { msUntilMinuteRead } from '../utils/refreshTiming'
import { keepsPreviousWindowSetup } from './ticker/setupPlaceholder'
import {
  DEALER_DEFINITION, DEALER_LEVELS_ON_CHART, DEALER_SCOPES, dealerOverlay, dealerSummary, dealerToolState, parseDealerScope,
} from './ticker/dealerLevelsModel'
import { DealerBandsPrimitive } from './ticker/dealerBandsPrimitive'

export type TickerView = 'overview' | 'timeframes' | 'levels' | 'fibonacci' | 'financials'

const DEVELOPING_CANDLE_INTERVALS = new Set(['15m', '30m', '1h', '1d'])
const FORMING_BAR_INTERVALS = new Set(['5m', '15m', '30m', '1h', '1d', '1wk', '1mo'])

function TickerDetail({ view, publication, readsEnabled = true, publicationLoading = false, availabilityError, onRefreshPublication, onAnalysisIntervalChange, onAnalysisSetupChange }: {
  view: TickerView
  publication?: TickerWorkspacePublication
  readsEnabled?: boolean
  publicationLoading?: boolean
  availabilityError?: string | null
  onRefreshPublication?: () => Promise<void>
  onAnalysisIntervalChange?: (interval: SetupTimeframe) => void
  onAnalysisSetupChange?: (setup: TradeSetup | null) => void
}) {
  const { symbol } = useParams<{ symbol: string }>()
  const realtimeOnly = import.meta.env.VITE_REALTIME_ONLY === 'true'
  const snapshotId = publication?.snapshot_id
  const closingView = publication?.read_mode === 'SESSION_CLOSE'
  const queryScope = realtimeOnly ? [publication?.cohort_id, snapshotId, ...(closingView ? ['session_close'] : [])] : []
  const { period, interval, showRsi, showAutoPatterns, showPriceChannel, showDealerLevels, dealerScope, patternSelection, updateChartPreferences } = useChartPreferences()
  const chartContainerRef = useRef<HTMLDivElement>(null)
  const chartRef = useRef<IChartApi | null>(null)
  const candleSeriesRef = useRef<ISeriesApi<'Candlestick'> | null>(null)
  const volumeSeriesRef = useRef<ISeriesApi<'Histogram'> | null>(null)
  const ma50SeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const ma100SeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const ma200SeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const ema8SeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const ema21SeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const ema50SeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const bbMiddleSeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const bbUpperSeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const bbLowerSeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const rsiSeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const patternSeriesRef = useRef<ISeriesApi<'Line'>[]>([])
  const channelSeriesRef = useRef<ISeriesApi<'Line'>[]>([])
  const rsiPaneIndexRef = useRef<number | null>(null)
  const legendRef = useRef<HTMLDivElement>(null)
  const chartTheme = useChartTheme()
  const chartThemeRef = useRef(chartTheme)

  const queryClient = useQueryClient()
  // Nov 22 (user, phone): a narrow screen gets the chart reads as one line each (see the overlay below).
  const [narrowChart, setNarrowChart] = useState(() => typeof matchMedia === 'function' && matchMedia('(max-width: 760px)').matches)
  useEffect(() => {
    if (typeof matchMedia !== 'function') return
    const media = matchMedia('(max-width: 760px)')
    const change = () => setNarrowChart(media.matches)
    media.addEventListener('change', change)
    return () => media.removeEventListener('change', change)
  }, [])
  const [chartHeight, setChartHeight] = useState(450)
  const [isFullscreen, setIsFullscreen] = useState(false)
  const [chartOverrides, setChartOverrides] = useState<Partial<Record<TickerView, boolean>>>({})
  const [selectedLevel, setSelectedLevel] = useState<{ key: string; price: number; label: string; snapshotId?: string } | null>(null)

  const chartLayout = view === 'overview'
    ? 'full'
    : view === 'levels' || view === 'fibonacci' ? 'split' : 'collapsed'
  const chartCollapsed = chartOverrides[view] ?? (chartLayout === 'collapsed')
  const effectiveChartHeight = chartLayout === 'split' ? Math.min(chartHeight, 380) : chartHeight

  const handleLevelSelect = (row: LadderRow) => {
    setSelectedLevel(current => current?.key === row.key
      ? null
      : { key: row.key, price: row.price, label: row.title, snapshotId })
    if (chartCollapsed) setChartOverrides(current => ({ ...current, [view]: false }))
  }

  const intervalRef = useRef(interval)
  const periodRef = useRef(period)
  const chartRequestPeriod = interval === '1h' ? '2y' : interval === '1wk' ? '5y' : period

  const {
    data: publishedChartData = [],
    isFetching: chartLoading,
    isError: chartError,
    error: chartReadError,
  } = useQuery<ChartDataPoint[]>({
    queryKey: ['chart', symbol, chartRequestPeriod, interval, ...queryScope],
    queryFn: () => getChartData(symbol!, chartRequestPeriod, interval, false, snapshotId, closingView),
    enabled: !!symbol && readsEnabled,
    placeholderData: (previous, previousQuery) =>
      previousQuery?.queryKey[3] === interval && (!realtimeOnly || previousQuery.queryKey[5] === snapshotId) ? previous : undefined,
    refetchInterval: !realtimeOnly && DEVELOPING_CANDLE_INTERVALS.has(interval) ? 60_000 : false,
  })
  // Nov 12 (user): the realtime chart's developing bar for 5m-1mo, read once a minute beside the published bars;
  // it is drawn as the provisional last candle and, like before, stays out of indicators and patterns.
  // Read 5 s after each minute, when the minute's stored 1m bar is there (stored ~2 s after the minute ends).
  const { data: formingBar = null } = useQuery({
    queryKey: ['chart-forming', symbol, interval, ...queryScope],
    queryFn: () => getChartFormingBar(symbol!, interval, snapshotId),
    enabled: !!symbol && readsEnabled && realtimeOnly && !closingView && FORMING_BAR_INTERVALS.has(interval),
    refetchInterval: () => msUntilMinuteRead(Date.now()),
  })
  const chartData = useMemo(
    () => realtimeOnly && !closingView ? withFormingBar(publishedChartData, formingBar) : publishedChartData,
    [publishedChartData, formingBar, realtimeOnly, closingView],
  )
  const loading = publicationLoading || chartLoading
  // Nov 26 (user): dealer gamma clusters, zero gamma and walls, only for names with an options chain capture. One small
  // names read gates the tool for every ticker; the levels read runs only while the tool is on for such a name.
  const dealerNames = useQuery({
    queryKey: ['option-exposure-names'],
    queryFn: getOptionExposureNames,
    enabled: DEALER_LEVELS_ON_CHART && readsEnabled,
    staleTime: 300_000,
    refetchInterval: 300_000,
    retry: false,
  })
  const dealerTool = dealerToolState(symbol, dealerNames.data, {
    loading: dealerNames.isLoading,
    error: dealerNames.error ? dealerNames.error.message : null,
  })
  const dealerActive = DEALER_LEVELS_ON_CHART && showDealerLevels && dealerTool.enabled
  const dealerRead = useQuery({
    queryKey: ['option-dealer-levels', symbol, dealerScope],
    queryFn: () => getOptionDealerLevels(symbol!, dealerScope),
    enabled: !!symbol && dealerActive,
    staleTime: 60_000,
    refetchInterval: 300_000,
    retry: false,
  })
  const dealerView = dealerRead.error
    ? { tone: 'unavailable' as const, headline: `Dealer gamma unavailable: ${dealerRead.error.message}`, detail: null, notes: [] }
    : dealerSummary(dealerRead.data, dealerScope)
  const visibleChartData = getVisibleChartData(chartData, period, interval)
  const finalizedChartData = useMemo(
    () => chartData.filter(point => !point.provisional),
    [chartData],
  )
  const patternSupported = supportsPatternInterval(interval)

  const { data: chartPatterns = null, isFetching: patternLoading, error: patternError } = useQuery({
    queryKey: ['chart-patterns', symbol, interval, ...queryScope],
    queryFn: () => getChartPatterns(symbol!, interval, false, snapshotId, closingView),
    enabled: !!symbol && showAutoPatterns && patternSupported && readsEnabled,
    staleTime: interval in SESSION_BARS ? 60_000 : 300_000,
  })
  const { data: crossFramePatterns = null, isFetching: crossFrameLoading } = useQuery({
    queryKey: ['chart-patterns', symbol, 'all', ...queryScope],
    queryFn: () => scanTickerChartPatterns(symbol!, false, snapshotId, closingView),
    enabled: !!symbol && showAutoPatterns && readsEnabled,
    staleTime: 60_000,
    refetchInterval: realtimeOnly ? false : 60_000,
  })
  const { data: priceChannelResponse = null, isFetching: channelLoading, error: channelError } = useQuery({
    queryKey: ['price-channel', symbol, interval, ...queryScope],
    queryFn: () => getPriceChannel(symbol!, interval, false, snapshotId, closingView),
    enabled: !!symbol && showPriceChannel && interval !== '1m' && readsEnabled,
    staleTime: interval in SESSION_BARS ? 60_000 : 300_000,
  })
  const priceChannel = priceChannelResponse?.channel ?? null
  const chartErrorMessage = formatTickerReadError(chartReadError, publication?.session)
  const patternErrorMessage = formatTickerReadError(patternError, publication?.session)
  const channelErrorMessage = formatTickerReadError(channelError, publication?.session)
  const channelReadVisible = showPriceChannel && !(chartReadError && channelError?.message === chartReadError.message)
  const availablePatterns = patternSupported ? (chartPatterns?.patterns ?? []).filter(isShownPattern) : []
  const displayedPatterns = useMemo(() => selectChartPatterns(availablePatterns, interval, patternSelection),
    [availablePatterns, interval, patternSelection])
  const selectedPatternChoice = parsePatternChoice(patternSelection)
  const selectedPatternAbsent = selectedPatternChoice !== null
    && !availablePatterns.some(pattern => pattern.type === selectedPatternChoice.type)
  const selectedPatternUnavailable = selectedPatternAbsent && readsEnabled && !publicationLoading
    && !patternLoading && chartPatterns !== null && !patternError
  const patternGroups = useMemo(() => {
    const grouped = new Map<string, FormingChartPattern[]>()
    for (const row of crossFramePatterns?.results ?? []) {
      if (supportsPatternInterval(row.interval) && row.interval !== interval) {
        grouped.set(row.interval, [...(grouped.get(row.interval) ?? []), row.pattern])
      }
    }
    if (availablePatterns.length > 0) grouped.set(interval, availablePatterns)
    const orderedIntervals = [interval, ...PATTERN_INTERVAL_ORDER.filter(value => value !== interval)]
    return orderedIntervals
      .filter(value => grouped.has(value))
      .map(value => {
        const patterns = grouped.get(value) ?? []
        const frame = crossFramePatterns?.cross_frame?.frames.find(item => item.interval === value)
        return {
          interval: value,
          patterns,
          bias: frame?.bias,
          primaryType: frame?.primary_pattern_type ?? patterns[0]?.type,
        }
      })
  }, [availablePatterns, crossFramePatterns?.cross_frame?.frames, crossFramePatterns?.results, interval])
  const crossFrameView = crossFrameReading(crossFramePatterns?.cross_frame)

  const { data: latestQuote = null } = useQuery({
    queryKey: ['latest-quote', symbol, ...queryScope],
    queryFn: () => getLatestQuote(symbol!, false, snapshotId, closingView),
    enabled: !!symbol && readsEnabled,
    refetchInterval: realtimeOnly ? false : 60_000,
  })

  // R89: on the realtime portal the key carries the cohort and the snapshot, so a read is not repeated on every mount
  // (one minute, not for ever: its freshness status is worked out when it is read). While a running session's next
  // window loads, the analysis of the same ticker's previous window stays on screen under "Refreshing…" instead of
  // the spinner; another ticker, another session and a closing view never borrow an analysis.
  const { data: multiSetup = null, isFetching: setupLoading, isPlaceholderData: setupFromPreviousWindow } = useQuery<MultiTradeSetupResponse | null>({
    queryKey: ['trade-setup-multi', symbol, ...queryScope],
    queryFn: () => getMultiTradeSetup(symbol!, false, snapshotId, closingView),
    enabled: !!symbol && readsEnabled,
    staleTime: realtimeOnly ? 60_000 : 0,
    placeholderData: (previous, previousQuery) => keepsPreviousWindowSetup(previousQuery?.queryKey,
      { realtimeOnly, closingView, symbol, cohortId: publication?.cohort_id, snapshotId }) ? previous : undefined,
    refetchInterval: realtimeOnly ? false : 120_000,
  })
  const setups = multiSetup?.setups ?? {}
  const selectableSetupIntervals: readonly string[] = setups['30m']
    ? [...SETUP_INTERVALS, '30m']
    : SETUP_INTERVALS
  // Nov 12 (TP1): analysis always follows the chart interval; finer intervals read the nearest published frame.
  const analysis = resolveAnalysisInterval(interval, selectableSetupIntervals)
  const setupInterval = analysis.interval
  const tradeSetup = multiSetup?.setups[setupInterval as SetupTimeframe] ?? null
  // TP8: the chart's RSI pane and the RSI definition follow the method the setup reports (absent = simple averages).
  const rsiMethod = tradeSetup?.technicals.rsi_method
  // P1-2 (Nov 28): a by-design reason reads as a note on the timeframe instead of its raw code.
  const tradeSetupReason = multiSetup?.errors[setupInterval as SetupTimeframe] ?? null
  const tradeSetupError = setupReasonNote(tradeSetupReason) ?? tradeSetupReason
  const setupReadMetrics = multiSetup?.setup_read_metrics?.[setupInterval as SetupTimeframe]
  const setupTimeframes: SetupTimeframe[] = setups['30m']
    ? ['1mo', '1wk', '1d', '1h', '30m']
    : ['1mo', '1wk', '1d', '1h']
  const fibonacciTimeframes = setupTimeframes.filter(timeframe => timeframe !== '1mo')
  const confluenceZones = multiSetup?.confluence_zones ?? []
  const analysisLabel = INTERVAL_NOUN[setupInterval] ?? PATTERN_INTERVAL_LABEL[setupInterval] ?? setupInterval

  const { data: equityContext = null, isError: equityContextError } = useQuery({
    queryKey: ['stock-context', symbol, ...queryScope],
    queryFn: () => getStockContext(symbol!, snapshotId, closingView),
    enabled: !!symbol && readsEnabled,
    refetchInterval: realtimeOnly ? false : 60_000,
  })
  const stockContext = !equityContextError && equityContext?.rows.length === 1 ? equityContext.rows[0] : null

  const techSide = tradeSetup ? sideOfBias(tradeSetup.direction.bias) : null
  // Dec 5 (user): during the session the plan follows the live price (newer than the analysis) and also reads the
  // multi-timeframe confluence zones; see buildTradePlan.
  const plan = tradeSetup ? buildTradePlan(tradeSetup, {
    livePrice: latestQuote?.price ?? null, liveAsOf: latestQuote?.as_of ?? null, liveTradeDate: latestQuote?.trade_date ?? null,
    setupMarketTime: setupReadMetrics?.market_time ?? null, zones: multiSetup?.confluence_zones ?? null,
  }) : null

  useEffect(() => {
    intervalRef.current = interval
    periodRef.current = period
    chartRef.current?.applyOptions({
      localization: {
        timeFormatter: (time: Time) => formatChartTime(time, interval),
      },
      timeScale: {
        tickMarkFormatter: (time: Time, type: TickMarkType) => formatChartTick(time, type, interval, period),
      },
    })
  }, [interval, period])
  useEffect(() => {
    onAnalysisIntervalChange?.(setupInterval as SetupTimeframe)
    // R89: the rail's run details name the current snapshot, so the previous window's analysis is not handed to it.
    onAnalysisSetupChange?.(setupFromPreviousWindow ? null : tradeSetup)
  }, [setupInterval, tradeSetup, setupFromPreviousWindow, onAnalysisIntervalChange, onAnalysisSetupChange])

  const clearPatternSeries = useCallback(() => {
    const chart = chartRef.current
    if (chart) {
      for (const series of patternSeriesRef.current) {
        try {
          chart.removeSeries(series)
        } catch {
          // The chart may already be disposed during route teardown.
        }
      }
    }
    patternSeriesRef.current = []
  }, [])

  const clearChannelSeries = useCallback(() => {
    const chart = chartRef.current
    if (chart) {
      for (const series of channelSeriesRef.current) {
        try {
          chart.removeSeries(series)
        } catch {
          // The chart may already be disposed during route teardown.
        }
      }
    }
    channelSeriesRef.current = []
  }, [])

  const clearResearchOverlays = useCallback(() => {
    clearPatternSeries()
    clearChannelSeries()
    updateChartPreferences({ showAutoPatterns: false, showPriceChannel: false, patternSelection: 'best' })
    queryClient.removeQueries({ queryKey: ['chart-patterns', symbol] })
    queryClient.removeQueries({ queryKey: ['price-channel', symbol] })
  }, [clearChannelSeries, clearPatternSeries, queryClient, symbol, updateChartPreferences])

  const fitSelectedPeriod = useCallback(() => {
    if (!chartRef.current) return
    const timeScale = chartRef.current.timeScale()
    const visibleData = getVisibleChartData(chartData, period, interval)
    if ((interval in SESSION_BARS || interval === '1wk') && visibleData.length > 0) {
      const lastIndex = chartData.length - 1
      timeScale.setVisibleLogicalRange({
        from: chartData.length - visibleData.length - 0.5,
        to: lastIndex + 0.5,
      })
    } else {
      timeScale.fitContent()
    }
  }, [chartData, period, interval])

  const handleRefresh = useCallback(async () => {
    void queryClient.invalidateQueries({ queryKey: ['option-dealer-levels', symbol] })
    if (onRefreshPublication) {
      await onRefreshPublication()
      return
    }
    const chartKey = ['chart', symbol, chartRequestPeriod, interval]
    const setupKey = ['trade-setup-multi', symbol]
    const quoteKey = ['latest-quote', symbol]
    const patternKey = ['chart-patterns', symbol, interval]
    const crossPatternKey = ['chart-patterns', symbol, 'all']
    const channelKey = ['price-channel', symbol, interval]
    queryClient.setQueryData(chartKey, undefined)
    queryClient.setQueryData(setupKey, undefined)
    queryClient.setQueryData(quoteKey, undefined)
    queryClient.removeQueries({ queryKey: patternKey, exact: true })
    queryClient.removeQueries({ queryKey: crossPatternKey, exact: true })
    queryClient.removeQueries({ queryKey: channelKey, exact: true })
    const requests: Promise<unknown>[] = [
      queryClient.fetchQuery({ queryKey: chartKey, queryFn: () => getChartData(symbol!, chartRequestPeriod, interval, true) }),
      queryClient.fetchQuery({ queryKey: setupKey, queryFn: () => getMultiTradeSetup(symbol!, true) }),
      queryClient.fetchQuery({ queryKey: quoteKey, queryFn: () => getLatestQuote(symbol!, true) }),
    ]
    await Promise.all(requests)
    if (showAutoPatterns) {
      await queryClient.fetchQuery({
        queryKey: crossPatternKey,
        queryFn: () => scanTickerChartPatterns(symbol!, true),
      })
      if (patternSupported) {
        await queryClient.fetchQuery({
          queryKey: patternKey,
          queryFn: () => getChartPatterns(symbol!, interval),
        })
      }
    }
    if (showPriceChannel && interval !== '1m') {
      await queryClient.fetchQuery({
        queryKey: channelKey,
        queryFn: () => getPriceChannel(symbol!, interval, true),
      })
    }
  }, [symbol, chartRequestPeriod, interval, queryClient, showAutoPatterns, showPriceChannel, patternSupported, onRefreshPublication])

  const handleChartIntervalChange = useCallback((nextInterval: string, nextPattern?: string) => {
    updateChartPreferences({
      interval: nextInterval,
      period: defaultPeriodForInterval(nextInterval),
      patternSelection: nextPattern ?? 'best',
    })
  }, [updateChartPreferences])

  const handlePatternSelectionChange = useCallback((selection: string) => {
    const choice = parsePatternChoice(selection)
    if (choice && choice.interval !== interval) {
      handleChartIntervalChange(choice.interval, selection)
      return
    }
    updateChartPreferences({ patternSelection: selection })
  }, [handleChartIntervalChange, interval, updateChartPreferences])

  // Effect 1: Create chart once on mount
  useEffect(() => {
    if (!chartContainerRef.current) return
    const theme = resolveChartTheme()

    const chart = createChart(chartContainerRef.current, {
      layout: {
        background: { color: theme.background },
        textColor: theme.text,
      },
      localization: {
        timeFormatter: (time: Time) => formatChartTime(time, intervalRef.current),
      },
      grid: {
        vertLines: { color: theme.grid },
        horzLines: { color: theme.grid },
      },
      crosshair: {
        mode: 1,
      },
      rightPriceScale: {
        borderColor: theme.border,
      },
      timeScale: {
        borderColor: theme.border,
        timeVisible: true,
        secondsVisible: false,
        tickMarkFormatter: (time: Time, type: TickMarkType) => formatChartTick(time, type, intervalRef.current, periodRef.current),
      },
      width: chartContainerRef.current.clientWidth,
      height: 450,
    })

    chartRef.current = chart

    const candleSeries = chart.addSeries(CandlestickSeries, {
      upColor: theme.up,
      downColor: theme.down,
      borderDownColor: theme.down,
      borderUpColor: theme.up,
      wickDownColor: theme.down,
      wickUpColor: theme.up,
    })
    candleSeriesRef.current = candleSeries

    const volumeSeries = chart.addSeries(HistogramSeries, {
      color: theme.bb,
      priceFormat: { type: 'volume' },
      priceScaleId: '',
    })
    volumeSeries.priceScale().applyOptions({
      scaleMargins: { top: 0.8, bottom: 0 },
    })
    volumeSeriesRef.current = volumeSeries

    ma50SeriesRef.current = chart.addSeries(LineSeries, {
      color: theme.ma['MA 50'], lineWidth: 1, priceLineVisible: false, lastValueVisible: false,
    })
    ma100SeriesRef.current = chart.addSeries(LineSeries, {
      color: theme.ma['MA 100'], lineWidth: 1, priceLineVisible: false, lastValueVisible: false,
    })
    ma200SeriesRef.current = chart.addSeries(LineSeries, {
      color: theme.ma['MA 200'], lineWidth: 2, priceLineVisible: false, lastValueVisible: false,
    })
    ema8SeriesRef.current = chart.addSeries(LineSeries, {
      color: theme.ma['EMA 8'], lineWidth: 1, priceLineVisible: false, lastValueVisible: false,
    })
    ema21SeriesRef.current = chart.addSeries(LineSeries, {
      color: theme.ma['EMA 21'], lineWidth: 1, priceLineVisible: false, lastValueVisible: false,
    })
    ema50SeriesRef.current = chart.addSeries(LineSeries, {
      color: theme.ma['EMA 50'], lineWidth: 1, priceLineVisible: false, lastValueVisible: false,
    })
    bbMiddleSeriesRef.current = chart.addSeries(LineSeries, {
      color: theme.bb, lineWidth: 1, lineStyle: 2, priceLineVisible: false, lastValueVisible: false,
    })
    bbUpperSeriesRef.current = chart.addSeries(LineSeries, {
      color: theme.bb, lineWidth: 1, lineStyle: 2, priceLineVisible: false, lastValueVisible: false,
    })
    bbLowerSeriesRef.current = chart.addSeries(LineSeries, {
      color: theme.bb, lineWidth: 1, lineStyle: 2, priceLineVisible: false, lastValueVisible: false,
    })

    // Crosshair legend — write directly to DOM to avoid React re-renders
    chart.subscribeCrosshairMove((param) => {
      const el = legendRef.current
      if (!el) return
      if (!param.time || param.seriesData.size === 0) {
        el.style.opacity = '0.6'
        return
      }
      el.style.opacity = '1'
      const active = chartThemeRef.current
      const seriesMap = [
        { series: candleSeriesRef.current!, label: 'OHLC', color: active.ink, isCandle: true },
        { series: ma50SeriesRef.current!, label: 'MA 50', color: active.ma['MA 50'], isCandle: false },
        { series: ma100SeriesRef.current!, label: 'MA 100', color: active.ma['MA 100'], isCandle: false },
        { series: ma200SeriesRef.current!, label: 'MA 200', color: active.ma['MA 200'], isCandle: false },
        { series: ema8SeriesRef.current!, label: 'EMA 8', color: active.ma['EMA 8'], isCandle: false },
        { series: ema21SeriesRef.current!, label: 'EMA 21', color: active.ma['EMA 21'], isCandle: false },
        { series: ema50SeriesRef.current!, label: 'EMA 50', color: active.ma['EMA 50'], isCandle: false },
        { series: bbMiddleSeriesRef.current!, label: 'BB Mid', color: active.bb, isCandle: false },
        { series: bbUpperSeriesRef.current!, label: 'BB Up', color: active.bb, isCandle: false },
        { series: bbLowerSeriesRef.current!, label: 'BB Lo', color: active.bb, isCandle: false },
      ]
      let line1 = ''
      let line2 = ''
      for (const item of seriesMap) {
        const d = param.seriesData.get(item.series) as any
        if (!d) continue
        if (item.isCandle) {
          line1 += `<span style="color:${item.color}"><b>O</b> ${d.open?.toFixed(2)}  <b>H</b> ${d.high?.toFixed(2)}  <b>L</b> ${d.low?.toFixed(2)}  <b>C</b> ${d.close?.toFixed(2)}</span> `
        } else if (d.value != null) {
          line2 += `<span style="color:${item.color}">● ${item.label}: ${d.value.toFixed(2)}</span>  `
        }
      }
      const vol = param.seriesData.get(volumeSeriesRef.current!) as any
      if (vol?.value != null) {
        line1 += `<span style="color:${active.muted}">Vol: ${(vol.value / 1e6).toFixed(2)}M</span>`
      }
      el.innerHTML = line1 + '<br/>' + line2
    })

    // Collapsing the rail or switching to the split view resizes the container without any
    // window resize, and applyOptions({ width }) does not repaint, so resize() is used instead.
    const resizeObserver = new ResizeObserver(() => {
      const element = chartContainerRef.current
      if (!chartRef.current || !element) return
      const { width, height } = element.getBoundingClientRect()
      if (width > 0 && height > 0) chartRef.current.resize(width, height, true)
    })
    resizeObserver.observe(chartContainerRef.current)

    return () => {
      resizeObserver.disconnect()
      patternSeriesRef.current = []
      channelSeriesRef.current = []
      if (chartRef.current) {
        chartRef.current.remove()
        chartRef.current = null
      }
    }
  }, []) // eslint-disable-line react-hooks/exhaustive-deps

  // Chart colors cannot reference CSS variables, so re-apply them whenever the theme changes.
  useEffect(() => {
    chartThemeRef.current = chartTheme
    const chart = chartRef.current
    if (!chart) return
    chart.applyOptions({
      layout: { background: { color: chartTheme.background }, textColor: chartTheme.text },
      grid: { vertLines: { color: chartTheme.grid }, horzLines: { color: chartTheme.grid } },
      rightPriceScale: { borderColor: chartTheme.border },
      timeScale: { borderColor: chartTheme.border },
    })
    candleSeriesRef.current?.applyOptions({
      upColor: chartTheme.up,
      downColor: chartTheme.down,
      borderUpColor: chartTheme.up,
      borderDownColor: chartTheme.down,
      wickUpColor: chartTheme.up,
      wickDownColor: chartTheme.down,
    })
    volumeSeriesRef.current?.applyOptions({ color: chartTheme.bb })
    ma50SeriesRef.current?.applyOptions({ color: chartTheme.ma['MA 50'] })
    ma100SeriesRef.current?.applyOptions({ color: chartTheme.ma['MA 100'] })
    ma200SeriesRef.current?.applyOptions({ color: chartTheme.ma['MA 200'] })
    ema8SeriesRef.current?.applyOptions({ color: chartTheme.ma['EMA 8'] })
    ema21SeriesRef.current?.applyOptions({ color: chartTheme.ma['EMA 21'] })
    ema50SeriesRef.current?.applyOptions({ color: chartTheme.ma['EMA 50'] })
    bbMiddleSeriesRef.current?.applyOptions({ color: chartTheme.bb })
    bbUpperSeriesRef.current?.applyOptions({ color: chartTheme.bb })
    bbLowerSeriesRef.current?.applyOptions({ color: chartTheme.bb })
  }, [chartTheme])

  // Effect: refit the visible range when the chart box changes
  useEffect(() => {
    if (chartRef.current) fitSelectedPeriod()
  }, [effectiveChartHeight, isFullscreen, fitSelectedPeriod])

  useEffect(() => setSelectedLevel(null), [symbol, view, setupInterval, snapshotId])

  // Levels are prices, so the chart draws them natively rather than as an overlay series.
  useEffect(() => {
    const series = candleSeriesRef.current
    if (!series || !selectedLevel || selectedLevel.snapshotId !== snapshotId) return
    const priceLine = series.createPriceLine({
      price: selectedLevel.price,
      color: chartTheme.accent,
      lineWidth: 1,
      lineStyle: 2,
      axisLabelVisible: true,
      title: selectedLevel.label,
    })
    return () => {
      try {
        series.removePriceLine(priceLine)
      } catch {
        // The chart may already be disposed during route teardown.
      }
    }
  }, [selectedLevel, chartTheme, snapshotId])

  // Nov 26 (user): dealer gamma clusters as bands under the candles; zero gamma and the walls as price lines.
  const dealerData = dealerActive ? dealerRead.data : undefined
  useEffect(() => {
    const series = candleSeriesRef.current
    if (!series || !dealerData) return
    const overlay = dealerOverlay(dealerData)
    const primitive = new DealerBandsPrimitive(overlay.bands, {
      positive: chartTheme.up,
      negative: chartTheme.down,
      neutral: chartTheme.muted,
      text: chartTheme.ink,
      background: chartTheme.background,
    })
    series.attachPrimitive(primitive)
    // Zero gamma is a line; a wall outside every band is an axis label only (a wall inside a band is named on it).
    const lines = overlay.lines.map(line => series.createPriceLine({
      price: line.price,
      color: line.kind === 'flip' ? chartTheme.accent : chartTheme.muted,
      lineWidth: 2,
      lineStyle: 0,
      lineVisible: line.lineVisible,
      axisLabelVisible: true,
      title: line.title,
    }))
    return () => {
      try {
        for (const line of lines) series.removePriceLine(line)
        series.detachPrimitive(primitive)
      } catch {
        // The chart may already be disposed during route teardown.
      }
    }
  }, [dealerData, chartTheme])

  const handleZoomIn = useCallback(() => {
    if (chartRef.current) {
      const timeScale = chartRef.current.timeScale()
      const range = timeScale.getVisibleLogicalRange()
      if (range) {
        const mid = (range.from + range.to) / 2
        const span = (range.to - range.from) * 0.35
        timeScale.setVisibleLogicalRange({ from: mid - span, to: mid + span })
      }
    }
  }, [])

  const handleZoomOut = useCallback(() => {
    if (chartRef.current) {
      const timeScale = chartRef.current.timeScale()
      const range = timeScale.getVisibleLogicalRange()
      if (range) {
        const span = (range.to - range.from) * 1.5
        timeScale.setVisibleLogicalRange({ from: Math.max(-0.5, range.to - span), to: range.to })
      }
    }
  }, [])

  const handleResetZoom = useCallback(() => {
    fitSelectedPeriod()
  }, [fitSelectedPeriod])

  const handleResizeChart = useCallback((delta: number) => {
    setChartHeight(h => Math.max(250, Math.min(900, h + delta)))
  }, [])

  const toggleFullscreen = useCallback(() => {
    setIsFullscreen(f => !f)
  }, [])

  // Effect 2: Update chart data in-place (no destroy/recreate)
  useEffect(() => {
    if (!candleSeriesRef.current) return
    if (chartData.length === 0) {
      candleSeriesRef.current.setData([])
      volumeSeriesRef.current?.setData([])
      ma50SeriesRef.current?.setData([])
      ma100SeriesRef.current?.setData([])
      ma200SeriesRef.current?.setData([])
      ema8SeriesRef.current?.setData([])
      ema21SeriesRef.current?.setData([])
      ema50SeriesRef.current?.setData([])
      bbMiddleSeriesRef.current?.setData([])
      bbUpperSeriesRef.current?.setData([])
      bbLowerSeriesRef.current?.setData([])
      clearPatternSeries()
      clearChannelSeries()
      if (legendRef.current) legendRef.current.textContent = ''
      return
    }

    const candleData: CandlestickData<Time>[] = chartData.map(d => ({
      time: d.time as Time,
      open: d.open,
      high: d.high,
      low: d.low,
      close: d.close,
      ...(d.provisional ? {
        color: WARN,
        borderColor: WARN,
        wickColor: WARN,
      } : {}),
    }))
    const volumeData: HistogramData<Time>[] = chartData.map(d => ({
      time: d.time as Time,
      value: d.volume,
      color: d.provisional
        ? WARN
        : d.close >= d.open ? chartTheme.upFill : chartTheme.downFill,
    }))

    candleSeriesRef.current.setData(candleData)
    volumeSeriesRef.current?.setData(volumeData)
    ma50SeriesRef.current?.setData(buildSmaSeries(finalizedChartData, 50))
    ma100SeriesRef.current?.setData(buildSmaSeries(finalizedChartData, 100))
    ma200SeriesRef.current?.setData(buildSmaSeries(finalizedChartData, 200))
    ema8SeriesRef.current?.setData(buildEmaSeries(finalizedChartData, 8))
    ema21SeriesRef.current?.setData(buildEmaSeries(finalizedChartData, 21))
    ema50SeriesRef.current?.setData(buildEmaSeries(finalizedChartData, 50))

    const bollinger = buildBollingerBands(finalizedChartData, 20, 2)
    bbMiddleSeriesRef.current?.setData(bollinger.middle)
    bbUpperSeriesRef.current?.setData(bollinger.upper)
    bbLowerSeriesRef.current?.setData(bollinger.lower)

    fitSelectedPeriod()
    const element = chartContainerRef.current
    if (chartRef.current && element) {
      const { width, height } = element.getBoundingClientRect()
      if (width > 0 && height > 0) chartRef.current.resize(width, height, true)
    }
  }, [chartData, chartTheme, clearChannelSeries, clearPatternSeries, finalizedChartData, fitSelectedPeriod])

  useEffect(() => {
    clearPatternSeries()
    const chart = chartRef.current
    if (!chart || !showAutoPatterns || !patternSupported || finalizedChartData.length === 0) return
    displayedPatterns.forEach((pattern, patternIndex) => {
      pattern.lines.forEach(line => {
        const series = chart.addSeries(LineSeries, {
          color: chartTheme.pattern[line.role],
          lineWidth: patternIndex === 0 ? 3 : 2,
          lineStyle: 2,
          lineType: line.role === 'cup' ? LineType.Curved : LineType.Simple,
          priceLineVisible: false,
          lastValueVisible: false,
          crosshairMarkerVisible: false,
          title: '',
        })
        series.setData(line.points.map(point => ({
          time: point.time as Time,
          value: point.price,
        })))
        patternSeriesRef.current.push(series)
      })
    })

    return clearPatternSeries
  }, [clearPatternSeries, displayedPatterns, finalizedChartData, showAutoPatterns, patternSupported, chartTheme])

  useEffect(() => {
    clearChannelSeries()
    const chart = chartRef.current
    if (!chart || !showPriceChannel || !priceChannel || finalizedChartData.length === 0) return

    priceChannel.lines.forEach(line => {
      const series = chart.addSeries(LineSeries, {
        color: line.role === 'support' ? chartTheme.up : chartTheme.down,
        lineWidth: 2,
        priceLineVisible: false,
        lastValueVisible: false,
        crosshairMarkerVisible: false,
        title: '',
      })
      series.setData(line.points.map(point => ({
        time: point.time as Time,
        value: point.price,
      })))
      channelSeriesRef.current.push(series)
    })

    return clearChannelSeries
  }, [clearChannelSeries, priceChannel, finalizedChartData, showPriceChannel, chartTheme])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    if (!showRsi) {
      if (rsiSeriesRef.current) {
        chart.removeSeries(rsiSeriesRef.current)
        rsiSeriesRef.current = null
      }
      if (rsiPaneIndexRef.current !== null && chart.panes()[rsiPaneIndexRef.current]) {
        chart.removePane(rsiPaneIndexRef.current)
      }
      rsiPaneIndexRef.current = null
      return
    }
    if (!rsiSeriesRef.current) {
      const pane = chart.addPane()
      pane.setHeight(110)
      rsiPaneIndexRef.current = pane.paneIndex()
      const series = chart.addSeries(LineSeries, {
        color: INFO,
        lineWidth: 1,
        priceLineVisible: false,
        lastValueVisible: true,
        title: `RSI 14 · ${interval}`,
      }, pane.paneIndex())
      series.createPriceLine({ price: 70, color: NEG, lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: '70' })
      series.createPriceLine({ price: 30, color: POS, lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: '30' })
      rsiSeriesRef.current = series
    }
    rsiSeriesRef.current.setData(buildRsiSeries(finalizedChartData, 14, rsiMethod))
    rsiSeriesRef.current.applyOptions({ title: `RSI 14 · ${interval}` })
  }, [showRsi, finalizedChartData, interval, rsiMethod])

  const lastPrice = chartData.length > 0 ? chartData[chartData.length - 1] : null
  const prevPrice = chartData.length > 1 ? chartData[chartData.length - 2] : null
  const displayPrice = latestQuote?.price ?? lastPrice?.close ?? null
  const chartPriceChange = lastPrice && prevPrice ? lastPrice.close - prevPrice.close : 0
  const chartPriceChangePercent = prevPrice ? (chartPriceChange / prevPrice.close) * 100 : 0
  const priceChange = latestQuote?.change ?? chartPriceChange
  const priceChangePercent = latestQuote?.change_percent ?? chartPriceChangePercent

  const verdict = plan && tradeSetup
    ? evaluatePlan(plan, tradeSetup, displayPrice, stockContext)
    : null
  const selectedStructuralPatterns = (tradeSetup?.structural_patterns ?? []).slice(0, 2)
    .map(pattern => ({ ...pattern, timeframe: setupInterval, selected: true }))
  const contextualStructuralPatterns = setupTimeframes
    .filter(timeframe => timeframe !== setupInterval)
    .flatMap(timeframe => (setups[timeframe]?.structural_patterns ?? []).slice(0, 1)
      .map(pattern => ({ ...pattern, timeframe, selected: false })))
  const visibleStructuralPatterns = [...selectedStructuralPatterns, ...contextualStructuralPatterns]
  const bestStrategyGrade = (() => {
    const pullback = tradeSetup?.strategy_results.momentum_pullback
    const bounce = tradeSetup?.strategy_results.bearish_bounce
    if (pullback && bounce) {
      return pullback.score >= bounce.score
        ? `Pullback ${pullback.grade} (${pullback.score}/100)`
        : `Bearish bounce ${bounce.grade} (${bounce.score}/100)`
    }
    if (pullback) return `Pullback ${pullback.grade} (${pullback.score}/100)`
    if (bounce) return `Bearish bounce ${bounce.grade} (${bounce.score}/100)`
    return null
  })()
  const visibleConfluenceZones = (() => {
    const currentZones = confluenceZonesAtPrice(confluenceZones, displayPrice ?? tradeSetup?.last_close ?? null)
    const selected = new Map<string, (typeof confluenceZones)[number]>()
    const add = (zone: (typeof confluenceZones)[number] | undefined) => {
      if (zone) selected.set(`${zone.low}-${zone.high}`, zone)
    }
    const supports = currentZones.filter(zone => zone.role === 'SUPPORT')
      .sort((a, b) => Math.abs(a.distance_pct) - Math.abs(b.distance_pct))
    const resistances = currentZones.filter(zone => zone.role === 'RESISTANCE')
      .sort((a, b) => Math.abs(a.distance_pct) - Math.abs(b.distance_pct))
    const activeZones = currentZones.filter(zone => zone.role === 'ACTIVE')
      .sort((a, b) => Math.abs(a.distance_pct) - Math.abs(b.distance_pct))
    add(activeZones[0])
    add(supports[0])
    add(resistances[0])
    currentZones
      .filter(zone => zone.families.includes('volume_pivot') && zone.families.includes('fibonacci'))
      .sort((a, b) => {
        const aSelected = a.references.some(reference => reference.interval === setupInterval && reference.family === 'volume_pivot')
        const bSelected = b.references.some(reference => reference.interval === setupInterval && reference.family === 'volume_pivot')
        if (aSelected !== bSelected) return aSelected ? -1 : 1
        return Math.abs(a.distance_pct) - Math.abs(b.distance_pct)
      })
      .slice(0, 2)
      .forEach(add)

    const preferredRole = techSide === 'LONG' ? 'RESISTANCE'
      : techSide === 'SHORT' ? 'SUPPORT' : null
    currentZones
      .filter(zone => !selected.has(`${zone.low}-${zone.high}`))
      .sort((a, b) => {
        const score = (zone: (typeof confluenceZones)[number]) => {
          const trendWeight = zone.role === preferredRole ? 0.75 : 1
          const strengthWeight = zone.strength === 'STRONG_CONFLUENCE' ? 0.85 : 1
          return Math.abs(zone.distance_pct) * trendWeight * strengthWeight
        }
        return score(a) - score(b)
      })
      .forEach(zone => {
        if (selected.size < 7) add(zone)
      })
    return [...selected.values()].sort((a, b) => b.midpoint - a.midpoint)
  })()
  const fibonacciSetupInterval: SetupTimeframe = tradeSetup?.strategy_results.fibonacci
    ? setupInterval as SetupTimeframe
    : fibonacciTimeframes.find(timeframe => setups[timeframe]?.strategy_results.fibonacci)
      ?? setupInterval as SetupTimeframe
  const fibonacciTradeSetup = setups[fibonacciSetupInterval]?.strategy_results.fibonacci
    ? setups[fibonacciSetupInterval]!
    : null
  const fibonacciFallback = fibonacciTradeSetup !== null && fibonacciSetupInterval !== setupInterval

  return (
    <div className={chartLayout === 'split' && !chartCollapsed ? 'tk-views tk-views--split' : 'tk-views'}>
      <section className="tk-panel tk-panel--chart">
        <div className="tk-panel__bar">
          <div className="tk-segment" role="group" aria-label="Chart period">
            {CHART_PERIODS.map(p => (
              <button
                key={p}
                type="button"
                className={period === p ? 'is-active' : undefined}
                onClick={() => updateChartPreferences({ period: p })}
              >
                {p.toUpperCase()}
              </button>
            ))}
          </div>
          <select
            className="tk-select"
            aria-label="Chart interval"
            value={interval}
            onChange={(e) => handleChartIntervalChange(e.target.value)}
            title="Chart interval (bar length)"
          >
            <option value="1m">1 min</option>
            <option value="5m">5 min</option>
            <option value="15m">15 min</option>
            <option value="30m">30 min</option>
            <option value="1h">1 hour</option>
            <option value="1d">Daily</option>
            <option value="1wk">Weekly</option>
            <option value="1mo">Monthly</option>
          </select>
          {/* Dec 6 (user): no Refresh here; the header's refresh reloads every read of the page (the publication included).
              Hide chart is an icon at the right end of this row, so the close and period stats fit on one line. */}
          {/* Nov 13 (user): no "Developing candle" pill; the developing bar still draws on the chart, and the close and
              period stats stay on the interval row. */}
          {visibleChartData.length > 0 && (
            <div className="tk-stats">
              {/* Nov 12 (user): the close price, moved here from the page header, comes before Period high. */}
              {displayPrice !== null && (
                <div className="tk-stats__close" title={latestQuote ? `As of ${formatQuoteTime(latestQuote)}` : 'Last chart bar'}>
                  <span>{realtimeOnly ? 'Close' : 'Last'}</span>
                  {/* The price and its day change take the change's colour: green up, red down. */}
                  <strong style={Number.isFinite(priceChange) ? { color: priceChange >= 0 ? POS : NEG } : undefined}>
                    {money(displayPrice)}
                    {/* Dec 6 (user): the dollar change after the price, then the percent, as Stocks Research shows it. */}
                    {Number.isFinite(priceChangePercent) && (
                      <small>{Number.isFinite(priceChange) ? ` ${priceChange >= 0 ? '+' : '−'}${money(Math.abs(priceChange))}` : ''}{` (${priceChangePercent >= 0 ? '+' : ''}${priceChangePercent.toFixed(2)}%)`}</small>
                    )}
                  </strong>
                </div>
              )}
              {[
                { label: 'Period high', value: `$${Math.max(...visibleChartData.map(d => d.high)).toFixed(2)}`, color: POS },
                { label: 'Period low', value: `$${Math.min(...visibleChartData.map(d => d.low)).toFixed(2)}`, color: NEG },
                { label: 'Avg vol', value: `${(visibleChartData.reduce((s, d) => s + d.volume, 0) / visibleChartData.length / 1000000).toFixed(2)}M`, color: undefined },
              ].map(stat => (
                <div key={stat.label} title={`Over the ${visibleChartData.length} bars on the chart`}>
                  <span>{stat.label}</span>
                  <strong style={stat.color ? { color: stat.color } : undefined}>{stat.value}</strong>
                </div>
              ))}
            </div>
          )}
          <button
            type="button"
            className="tk-collapse"
            aria-expanded={!chartCollapsed}
            aria-label={chartCollapsed ? 'Show chart' : 'Hide chart'}
            title={chartCollapsed ? 'Show chart' : 'Hide chart'}
            onClick={() => setChartOverrides(current => ({ ...current, [view]: !chartCollapsed }))}
          >
            {chartCollapsed ? <ChevronDown size={15} aria-hidden="true" /> : <ChevronUp size={15} aria-hidden="true" />}
          </button>
        </div>

      {/* Chart */}
      <div className={chartCollapsed && !isFullscreen && !loading ? 'tk-chart-shell is-collapsed' : 'tk-chart-shell'}>
      <div
        className={isFullscreen ? undefined : 'tk-chart'}
        style={{
          position: isFullscreen ? 'fixed' : 'relative',
          ...(isFullscreen
            ? { inset: 0, zIndex: 1000, background: 'var(--tm-surface)', display: 'flex', flexDirection: 'column' }
            : {}),
        }}
      >
        {/* Fullscreen header bar */}
        {isFullscreen && (
          <div style={{
            display: 'flex',
            alignItems: 'center',
            gap: '0.75rem',
            padding: '6px 12px',
            borderBottom: '1px solid var(--tm-line)',
            background: 'var(--tm-surface-sunken)',
            flexShrink: 0,
          }}>
            <span style={{ fontWeight: 700, fontSize: '1.1rem' }}>{symbol}</span>
            <div style={{ display: 'flex', gap: '2px', background: 'var(--tm-line)', borderRadius: '4px', padding: '2px' }}>
              {CHART_PERIODS.map(p => (
                <button
                  key={p}
                  onClick={() => updateChartPreferences({ period: p })}
                  style={{
                    padding: '2px 8px',
                    fontSize: '0.75rem',
                    fontWeight: period === p ? 700 : 400,
                    border: 'none',
                    borderRadius: '3px',
                    background: period === p ? 'var(--tm-surface)' : 'transparent',
                    color: period === p ? INK : MUTED,
                    cursor: 'pointer',
                    boxShadow: period === p ? '0 1px 2px rgba(0,0,0,0.1)' : 'none',
                  }}
                >
                  {p.toUpperCase()}
                </button>
              ))}
            </div>
            <select
              aria-label="Chart interval"
              value={interval}
              onChange={(e) => handleChartIntervalChange(e.target.value)}
              style={{ fontSize: '0.8rem', padding: '3px 6px', borderRadius: '4px', border: '1px solid var(--tm-line-strong)', background: 'var(--tm-surface)', color: 'var(--tm-ink)' }}
            >
              <option value="1m">1m</option>
              <option value="5m">5m</option>
              <option value="15m">15m</option>
              <option value="30m">30m</option>
              <option value="1h">1h</option>
              <option value="1d">1d</option>
              <option value="1wk">1wk</option>
              <option value="1mo">1mo</option>
            </select>
            {displayPrice !== null && (
              <span style={{ fontSize: '0.9rem', fontWeight: 600 }}>
                ${displayPrice.toFixed(2)}
                <span style={{ color: priceChange >= 0 ? POS : NEG, marginLeft: '6px', fontSize: '0.8rem' }}>
                  {priceChange >= 0 ? '+' : ''}{priceChange.toFixed(2)} ({priceChangePercent >= 0 ? '+' : ''}{priceChangePercent.toFixed(2)}%)
                </span>
              </span>
            )}
          </div>
        )}
        {/* Zoom & resize toolbar */}
        <div style={{
          position: 'absolute',
          top: isFullscreen ? 8 : 8,
          right: 12,
          zIndex: 20,
          display: 'flex',
          gap: '4px',
          background: 'var(--tm-float)',
          borderRadius: '6px',
          padding: '3px',
          boxShadow: '0 1px 4px rgba(0,0,0,0.12)',
          border: '1px solid var(--tm-line)',
        }}>
          <button
            onClick={() => updateChartPreferences({ showAutoPatterns: !showAutoPatterns })}
            disabled={!patternSupported}
            title={patternSupported ? 'Toggle automatic forming-pattern trendlines' : 'Pattern overlays use 30m, 1h, daily, weekly and monthly charts'}
            aria-label="Toggle automatic forming-pattern trendlines"
            aria-pressed={showAutoPatterns && patternSupported}
            style={{
              width: 30,
              height: 28,
              border: 'none',
              borderRadius: '4px',
              background: showAutoPatterns ? INFO_SOFT : 'transparent',
              color: showAutoPatterns ? INFO : MUTED,
              cursor: patternSupported ? 'pointer' : 'default',
              opacity: patternSupported ? 1 : 0.35,
              display: 'grid',
              placeItems: 'center',
            }}
          >
            <ScanLine size={17} strokeWidth={2} aria-hidden="true" />
          </button>
          <button
            onClick={() => updateChartPreferences({ showPriceChannel: !showPriceChannel })}
            disabled={interval === '1m'}
            title={interval === '1m' ? 'Price channels are available from 5 minutes through weekly' : 'Toggle selected-interval price channel'}
            aria-label="Toggle selected-interval price channel"
            aria-pressed={showPriceChannel}
            style={{
              width: 30,
              height: 28,
              border: 'none',
              borderRadius: '4px',
              background: showPriceChannel ? INFO_SOFT : 'transparent',
              color: showPriceChannel ? INFO : MUTED,
              cursor: interval === '1m' ? 'default' : 'pointer',
              opacity: interval === '1m' ? 0.35 : 1,
              display: 'grid',
              placeItems: 'center',
            }}
          >
            <TrendingUp size={17} strokeWidth={2} aria-hidden="true" />
          </button>
          {/* Nov 26 (user): enabled only for names whose options gamma is computed; the tooltip says why when not. Hidden
              for every ticker while DEALER_LEVELS_ON_CHART is false (until longer expiries are captured). */}
          {DEALER_LEVELS_ON_CHART && <button
            onClick={() => updateChartPreferences({ showDealerLevels: !showDealerLevels })}
            disabled={!dealerTool.enabled}
            title={dealerTool.title}
            aria-label="Toggle dealer gamma clusters"
            aria-pressed={dealerActive}
            style={{
              width: 30,
              height: 28,
              border: 'none',
              borderRadius: '4px',
              background: dealerActive ? INFO_SOFT : 'transparent',
              color: dealerActive ? INFO : MUTED,
              cursor: dealerTool.enabled ? 'pointer' : 'default',
              opacity: dealerTool.enabled ? 1 : 0.35,
              display: 'grid',
              placeItems: 'center',
            }}
          >
            <Layers size={16} strokeWidth={2} aria-hidden="true" />
          </button>}
          <button
            onClick={clearResearchOverlays}
            disabled={!showAutoPatterns && !showPriceChannel}
            title="Erase pattern and channel overlays"
            aria-label="Erase pattern and channel overlays"
            style={{
              width: 30,
              height: 28,
              border: 'none',
              borderRadius: '4px',
              background: 'transparent',
              color: MUTED,
              cursor: showAutoPatterns || showPriceChannel ? 'pointer' : 'default',
              opacity: showAutoPatterns || showPriceChannel ? 1 : 0.35,
              display: 'grid',
              placeItems: 'center',
            }}
          >
            <Eraser size={16} strokeWidth={2} aria-hidden="true" />
          </button>
          <button
            onClick={() => updateChartPreferences({ showRsi: !showRsi })}
            title="Toggle RSI (14) pane"
            aria-pressed={showRsi}
            style={{
              height: 28,
              minWidth: 34,
              border: 'none',
              borderRadius: '4px',
              background: showRsi ? INFO_SOFT : 'transparent',
              cursor: 'pointer',
              fontSize: '0.68rem',
              fontWeight: 700,
              color: showRsi ? INFO : MUTED,
            }}
          >RSI</button>
          {[
            { label: '+', title: 'Zoom In (time axis)', onClick: handleZoomIn },
            { label: '−', title: 'Zoom Out (time axis)', onClick: handleZoomOut },
            { label: '⟲', title: 'Reset Zoom', onClick: handleResetZoom },
            { label: '↕+', title: 'Increase chart height', onClick: () => handleResizeChart(100) },
            { label: '↕−', title: 'Decrease chart height', onClick: () => handleResizeChart(-100) },
            { label: isFullscreen ? '✕' : '⛶', title: isFullscreen ? 'Exit Fullscreen' : 'Fullscreen', onClick: toggleFullscreen },
          ].map((btn) => (
            <button
              key={btn.title}
              onClick={btn.onClick}
              title={btn.title}
              style={{
                width: 30,
                height: 28,
                border: 'none',
                borderRadius: '4px',
                background: 'transparent',
                cursor: 'pointer',
                fontSize: '1rem',
                fontWeight: 600,
                color: 'var(--tm-muted)',
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'center',
                lineHeight: 1,
              }}
              onMouseEnter={e => { (e.target as HTMLElement).style.background = 'var(--tm-line)' }}
              onMouseLeave={e => { (e.target as HTMLElement).style.background = 'transparent' }}
            >
              {btn.label}
            </button>
          ))}
        </div>
        {showAutoPatterns && (
          <div style={{
            position: 'absolute',
            top: 44,
            right: 12,
            zIndex: 21,
            display: 'grid',
            gap: '0.4rem',
            padding: '0.3rem 0.4rem',
            border: `1px solid ${LINE}`,
            borderRadius: '5px',
            background: 'var(--tm-float)',
            boxShadow: '0 1px 4px rgba(0,0,0,0.1)',
          }}>
            <div style={{ display: 'flex', alignItems: 'center', gap: '0.4rem' }}>
              <span style={{ color: MUTED, fontSize: '0.68rem', whiteSpace: 'nowrap' }}>
                {!patternSupported
                  ? 'Pattern overlays are available from 30m through monthly'
                  : patternLoading
                  ? 'Measuring current frame…'
                  : patternError ? 'Pattern data unavailable'
                  : availablePatterns.length === 0
                    ? `No pattern · ${interval}`
                    : `${availablePatterns.length} possible · ${interval}`}
              </span>
              {(patternGroups.length > 0 || selectedPatternChoice || patternSelection === 'all') && (
              <select
                aria-label="Possible patterns across intervals"
                title="Possible patterns across intervals; the current interval's primary pattern is shown by default"
                value={patternSelection}
                onChange={event => handlePatternSelectionChange(event.target.value)}
                style={{ border: `1px solid ${LINE}`, borderRadius: 4, padding: '2px 4px', fontSize: '0.68rem', background: 'var(--tm-surface)', color: 'var(--tm-ink)', maxWidth: 250 }}
              >
                <option value="best">Possible patterns</option>
                {(availablePatterns.length > 1 || patternSelection === 'all') && <option value="all">Show all on {PATTERN_INTERVAL_LABEL[interval] ?? interval}</option>}
                {selectedPatternAbsent && selectedPatternChoice && (
                  <option value={patternSelection} disabled>
                    {selectedPatternChoice.type.replace(/_/g, ' ')} · {publicationLoading || patternLoading ? 'Loading…' : patternError ? 'Data unavailable' : 'Not available for this date'}
                  </option>
                )}
                {patternGroups.map(group => (
                  <optgroup
                    key={group.interval}
                    label={`${PATTERN_INTERVAL_LABEL[group.interval] ?? group.interval}${group.bias ? ` · ${group.bias === 'MIXED' ? 'Mixed' : group.bias.charAt(0) + group.bias.slice(1).toLowerCase()}` : ''}`}
                  >
                    {group.patterns.map(pattern => (
                      <option
                        key={`${group.interval}-${pattern.type}-${pattern.start_time}`}
                        value={patternChoiceValue(group.interval, pattern.type)}
                      >
                        {pattern.type === group.primaryType ? 'Primary' : 'Alternative'} · {pattern.name} · {pattern.bias === 'BULLISH' ? 'Bullish' : pattern.bias === 'BEARISH' ? 'Bearish' : 'Neutral'} · {pattern.readiness === 'AT_EDGE' ? 'At edge' : pattern.readiness === 'NEAR_EDGE' ? 'Near edge' : 'Forming'}
                      </option>
                    ))}
                  </optgroup>
                ))}
              </select>
              )}
            </div>
            {selectedPatternUnavailable && <div role="status" aria-live="polite" style={{ color: MUTED, fontSize: '0.68rem' }}>
              Not available for this date. Your {selectedPatternChoice?.type.replace(/_/g, ' ')} selection is retained.
            </div>}
            {patternError && patternError.message !== chartReadError?.message && <div role="alert" style={{ color: MUTED, fontSize: '0.68rem' }}>Pattern data unavailable: {patternErrorMessage}</div>}
            <div style={{ color: crossFrameView?.tone ?? MUTED, fontSize: '0.66rem', fontWeight: 700, whiteSpace: narrowChart ? 'normal' : 'nowrap' }}>
              {crossFrameLoading
                ? 'Cross-frame · measuring…'
                : crossFrameView
                  ? `Cross-frame · ${crossFrameView.label} · ${crossFrameView.detail}`
                  : 'Cross-frame · no supported-frame patterns'}
            </div>
          </div>
        )}
        {loading && chartData.length === 0 && (
          <div className="loading" role="status" aria-live="polite" aria-busy="true" style={{ position: 'absolute', inset: 0, zIndex: 10, display: 'flex', alignItems: 'center', justifyContent: 'center', background: 'var(--tm-scrim)' }}>
            <div className="spinner" aria-hidden="true"></div>
            <span>Loading chart data...</span>
          </div>
        )}
        {availabilityError && chartData.length > 0 && <p role="alert" style={{ color: MUTED, padding: '0.5rem' }}>{availabilityError}</p>}
        {(chartError || availabilityError) && !loading && chartData.length === 0 && (
          <div role="alert" style={{ position: 'absolute', inset: 0, zIndex: 10, display: 'grid', placeItems: 'center', background: 'var(--tm-scrim)', textAlign: 'center', padding: 24 }}>
            <div>
              <strong style={{ color: INK }}>Chart unavailable.</strong>
              <div style={{ color: MUTED, fontSize: '0.78rem', marginTop: 5 }}>{availabilityError ?? chartErrorMessage ?? 'No saved chart data is available for this interval.'}</div>
              <button type="button" onClick={() => void handleRefresh()} style={{ marginTop: 12, border: 0, borderRadius: 5, padding: '7px 12px', background: 'var(--tm-accent)', color: 'var(--tm-on-accent)', fontWeight: 700, cursor: 'pointer' }}>Retry</button>
            </div>
          </div>
        )}
        <div style={{ position: 'relative', flex: isFullscreen ? 1 : undefined }}>
          <div 
            ref={chartContainerRef} 
            style={{ 
              width: '100%', 
              height: isFullscreen ? '100%' : `${effectiveChartHeight}px`,
            }} 
          />
          {/* OHLCV + MA legend overlay — TradingView style */}
          <div
            ref={legendRef}
            style={{
              position: 'absolute',
              top: 8,
              left: 10,
              zIndex: 15,
              fontSize: '0.78rem',
              lineHeight: '1.7',
              color: INK,
              pointerEvents: 'none',
              opacity: 0.6,
              maxWidth: '60%',
            }}
          />
          {(channelReadVisible || (showAutoPatterns && displayedPatterns.length > 0)) && (
            <div style={narrowChart ? {
              // Nov 22 (user, phone): the reads covered the chart and the pattern toolbar. On a narrow screen they are
              // one line each at the bottom of the chart; a tap opens one.
              position: 'absolute',
              left: 6,
              right: 6,
              bottom: 30,
              zIndex: 15,
              display: 'grid',
              gap: '0.2rem',
            } : {
              position: 'absolute',
              left: 10,
              top: 84,
              zIndex: 15,
              maxWidth: 'min(430px, 72%)',
              pointerEvents: 'none',
              display: 'grid',
              gap: '0.25rem',
            }}>
              {channelReadVisible && (
                <div style={{
                  padding: '0.3rem 0.45rem',
                  borderLeft: `3px solid ${priceChannel?.bias === 'BULLISH' ? POS : priceChannel?.bias === 'BEARISH' ? NEG : MUTED}`,
                  background: 'var(--tm-float)',
                  fontSize: '0.68rem',
                }}>
                  {channelLoading ? (
                    <strong>Measuring directional channel…</strong>
                  ) : channelError ? (
                    <span role="alert" style={{ color: MUTED }}>Channel data unavailable: {channelErrorMessage}</span>
                  ) : priceChannel ? (() => {
                    const read = priceChannelReading(priceChannel)
                    const head = (
                      <>
                        <strong>{priceChannel.name}</strong>
                        <span style={{ color: priceChannel.bias === 'BULLISH' ? POS : NEG, fontWeight: 700 }}>
                          {` · ${priceChannel.bias === 'BULLISH' ? 'Bullish' : 'Bearish'} structure`}
                        </span>
                      </>
                    )
                    const body = (
                      <>
                        <div style={{ color: MUTED, marginTop: '0.12rem' }}>
                          <strong style={{ color: INK }}>{read.position}</strong>
                          {read.distance !== null ? ` · ${read.distance.toFixed(2)}% away` : ''}
                        </div>
                        <div style={{ color: MUTED, marginTop: '0.12rem' }}>{read.watch}</div>
                      </>
                    )
                    return narrowChart
                      ? <details><summary style={{ cursor: 'pointer' }}>{head}</summary>{body}</details>
                      : <><div>{head}</div>{body}</>
                  })() : (
                    <span style={{ color: MUTED }}>No reliable directional channel on {PATTERN_INTERVAL_LABEL[interval] ?? interval}</span>
                  )}
                </div>
              )}
              {displayedPatterns.map((pattern: FormingChartPattern) => {
                const read = formingPatternRead(pattern)
                const readiness = pattern.readiness === 'AT_EDGE'
                  ? 'At edge' : pattern.readiness === 'NEAR_EDGE' ? 'Near edge' : 'Forming'
                return (
                  <div
                    key={`${pattern.type}-${pattern.start_time}`}
                    style={{
                      padding: '0.3rem 0.45rem',
                      borderLeft: `3px solid ${pattern.bias === 'BULLISH' ? POS : pattern.bias === 'BEARISH' ? NEG : INFO}`,
                      background: 'var(--tm-float)',
                      fontSize: '0.68rem',
                    }}
                  >
                    {(() => {
                      const head = (
                        <>
                          <strong>{pattern.name}</strong>
                          <span style={{ color: pattern.bias === 'BULLISH' ? POS : pattern.bias === 'BEARISH' ? NEG : INFO, fontWeight: 700 }}>
                            {` · Bias: ${pattern.bias === 'BULLISH' ? 'Bullish' : pattern.bias === 'BEARISH' ? 'Bearish' : 'Neutral'}`}
                          </span>
                          {narrowChart && <span style={{ color: MUTED }}>{` · ${readiness}`}</span>}
                        </>
                      )
                      const body = (
                        <>
                          <div style={{ color: MUTED, marginTop: '0.12rem' }}>
                            <strong style={{ color: INK }}>{`${readiness} of ${pattern.boundary_role} $${pattern.boundary_price.toFixed(2)}`}</strong>
                            {pattern.edge_distance_pct !== null ? ` · ${pattern.edge_distance_pct.toFixed(2)}% away` : ''}
                          </div>
                          <div style={{ color: MUTED, marginTop: '0.12rem' }}>
                            <strong style={{ color: INK }}>Break watch:</strong> {read.watch}
                          </div>
                          <div style={{ color: MUTED, marginTop: '0.12rem' }}>{read.outcome}</div>
                          <div style={{ color: MUTED, marginTop: '0.12rem' }}>{read.invalidation}</div>
                        </>
                      )
                      return narrowChart
                        ? <details><summary style={{ cursor: 'pointer' }}>{head}</summary>{body}</details>
                        : <><div>{head}</div>{body}</>
                    })()}
                  </div>
                )
              })}
            </div>
          )}
        </div>
        {/* Nov 26 (user): the dealer gamma read as a strip under the chart, so it never covers a band or the candles. */}
        {dealerActive && (
          <div
            role="status"
            aria-live="polite"
            title={DEALER_DEFINITION}
            style={{
              display: 'flex',
              flexWrap: 'wrap',
              alignItems: 'center',
              gap: '0.25rem 0.75rem',
              padding: '0.4rem 0.6rem',
              borderTop: `1px solid ${LINE}`,
              color: MUTED,
              fontSize: '0.72rem',
              flexShrink: 0,
            }}
          >
            <strong style={{ color: INK }}>Dealer gamma</strong>
            <select
              aria-label="Dealer gamma expiries"
              value={dealerScope}
              onChange={event => updateChartPreferences({ dealerScope: parseDealerScope(event.target.value) })}
              style={{ border: `1px solid ${LINE}`, borderRadius: 4, padding: '1px 4px', fontSize: '0.72rem', background: 'var(--tm-surface)', color: 'var(--tm-ink)' }}
            >
              {DEALER_SCOPES.map(item => <option key={item.value} value={item.value}>{item.label}</option>)}
            </select>
            <span style={{ color: dealerView.tone === 'unavailable' ? MUTED : INK, fontWeight: 600 }}>{dealerView.headline}</span>
            {dealerView.detail && <span>{dealerView.detail}</span>}
            <span style={{ display: 'inline-flex', alignItems: 'center', gap: '0.3rem' }}>
              <i aria-hidden="true" style={{ width: 10, height: 10, borderRadius: 2, background: chartTheme.up, opacity: 0.7 }} />+γ hedging leans against moves
              <i aria-hidden="true" style={{ width: 10, height: 10, borderRadius: 2, background: chartTheme.down, opacity: 0.7, marginLeft: '0.4rem' }} />−γ hedging follows moves
            </span>
            {dealerView.notes.map(note => (
              <span key={note} style={{ color: dealerView.tone === 'caution' ? WARN : MUTED }}>{note}</span>
            ))}
            <span>Assumes dealers long calls, short puts · research observation, not a signal</span>
          </div>
        )}
      </div>
      </div>
      </section>

      {/* Trade Setup Analysis */}
      {view !== 'financials' && (
      <section className="tk-panel tk-panel--analysis">
        <div className="tk-panel__body">
        {tradeSetup && setupReadMetrics?.status === 'STALE' && (
          <p role="status" className="tk-analysis-note">
            <Pill text="Stale analysis" tone={WARN} />
            <span>
              Last published {analysisLabel} analysis at {setupReadMetrics.market_time ?? tradeSetup.date}. Awaiting the next
              completed publication; signals and swing anchors have not been recalculated at the current quote.
            </span>
          </p>
        )}
        {availabilityError && tradeSetup && <p role="alert" style={{ color: MUTED, padding: '0.5rem' }}>{availabilityError}</p>}
        {(publicationLoading || setupLoading) && !tradeSetup && (
          <div role="status" style={{ color: MUTED, padding: '2rem' }}>
            <span>Analyzing strategies...</span>
          </div>
        )}

        {setupLoading && tradeSetup && (
          <div style={{ fontSize: '0.68rem', color: MUTED, textAlign: 'right', marginBottom: '0.35rem' }}>
            Refreshing synchronized timeframes…
          </div>
        )}

        {!publicationLoading && !setupLoading && !tradeSetup && (
          <p role={availabilityError ? 'alert' : undefined} style={{ color: 'var(--text-secondary)', padding: '1rem' }}>
            <strong style={{ color: INK }}>Setup unavailable.</strong>{' '}
            {availabilityError ?? tradeSetupError ?? `No ${INTERVAL_NOUN[setupInterval] ?? setupInterval} setup data is available.`}
          </p>
        )}

        {tradeSetup && (
          <>
            {view === 'overview' && (<>
            {/* Decision bar — every tile recomputes on the selected interval */}
            <div className="tk-metrics">
              <Tile
                label="Bias"
                value={techSide ?? 'NEUTRAL'}
                tone={techSide === 'LONG' ? POS : techSide === 'SHORT' ? NEG : MUTED}
                accent={techSide === 'LONG' ? POS : techSide === 'SHORT' ? NEG : MUTED}
                sub={`${tradeSetup.direction.conviction} · ${tradeSetup.direction.bull_signals}↑ / ${tradeSetup.direction.bear_signals}↓`}
                note={tradeSetup.ema_alignment.multi_tf_agree === null
                  ? `No ${tradeSetup.ema_alignment.confirm_interval} data to confirm`
                  : tradeSetup.ema_alignment.multi_tf_agree
                    ? `✓ ${tradeSetup.ema_alignment.confirm_interval} agrees`
                    : `⚠ ${tradeSetup.ema_alignment.confirm_interval} diverges`}
                noteTone={tradeSetup.ema_alignment.multi_tf_agree === null ? MUTED
                  : tradeSetup.ema_alignment.multi_tf_agree ? POS : WARN}
              />

              <Tile
                label="Setup quality"
                value={tradeSetup.confluence.grade}
                tone={gradeTone(tradeSetup.confluence.grade)}
                sub={gradeDetail(tradeSetup.confluence, tradeSetup.direction.bias)}
                note={bestStrategyGrade ?? undefined}
              />

              <Tile
                label="Trend"
                value={trendLabel(tradeSetup.ema_alignment.primary, tradeSetup.technicals.adx) ?? '—'}
                tone={trendTone(trendLabel(tradeSetup.ema_alignment.primary, tradeSetup.technicals.adx))}
                accent={trendTone(trendLabel(tradeSetup.ema_alignment.primary, tradeSetup.technicals.adx))}
                sub={tradeSetup.golden_cross
                  ? tradeSetup.golden_cross.type === 'Golden Cross' || tradeSetup.golden_cross.type === 'Death Cross'
                    ? `${tradeSetup.golden_cross.type}${tradeSetup.golden_cross.bars_ago !== null ? ` · ${tradeSetup.golden_cross.bars_ago} bars ago` : ''}`
                    : tradeSetup.golden_cross.type.includes('Bullish') ? '50 SMA above 200 SMA' : '50 SMA below 200 SMA'
                  : '50/200 SMA needs more history'}
                note={tradeSetup.technicals.adx != null && tradeSetup.technicals.adx < NO_TREND_ADX
                  ? `ADX ${tradeSetup.technicals.adx.toFixed(1)} — below ${NO_TREND_ADX}, no measurable trend`
                  : `Directional consistency ${plainPct(tradeSetup.technicals.trend_consistency, 0)}`}
              />

              <Tile
                label="Momentum"
                value={tradeSetup.momentum.state}
                tone={trendTone(tradeSetup.momentum.state)}
                accent={trendTone(tradeSetup.momentum.state)}
                sub={`RSI ${tradeSetup.technicals.rsi.toFixed(1)} · ${tradeSetup.technicals.rsi_state}`}
                note={`MACD ${tradeSetup.technicals.macd_state.replace(/_/g, ' ').toLowerCase()}`}
                noteTone={tradeSetup.technicals.rsi > 70 || tradeSetup.technicals.rsi < 30 ? WARN : undefined}
              />

              <Tile
                label="Timing"
                value={tradeSetup.timing.urgency}
                tone={INK}
                accent={tradeSetup.timing.urgency === 'Immediate' ? POS : tradeSetup.timing.urgency === 'Watchlist' ? MUTED : WARN}
                sub={tradeSetup.duration.estimate}
                note={tradeSetup.timing.detail.length > 58 ? `${tradeSetup.timing.detail.slice(0, 58)}…` : tradeSetup.timing.detail}
              />
            </div>

            {/* Executable plan — levels, risk math and sizing */}
            {plan && verdict ? (() => {
              const isLong = plan.side === 'LONG'
              // Lay the ladder out on a real price axis: low price left, high price right.
              const lo = isLong ? plan.stop : plan.target
              const hi = isLong ? plan.target : plan.stop
              const span = hi - lo
              const pctOf = (p: number) => Math.max(0, Math.min(100, ((p - lo) / span) * 100))
              const entryPct = pctOf(plan.entry)
              const showNow = displayPrice !== null && Math.abs(displayPrice - plan.entry) > 0.005
              const nowPct = showNow ? pctOf(displayPrice!) : null
              const nowBeyond = showNow && (displayPrice! < lo || displayPrice! > hi)

              const endCap = (
                p: number, role: string, tone: string, source: string, align: 'left' | 'right',
              ) => (
                <div style={{ textAlign: align, minWidth: 0 }}>
                  <div style={{ ...LABEL, color: tone }}>{role}</div>
                  <div style={{ fontSize: '1.25rem', fontWeight: 700, color: tone, lineHeight: 1.2 }}>{money(p)}</div>
                  <div style={{ fontSize: '0.7rem', color: MUTED }}>
                    {signedPct(((p - plan.entry) / plan.entry) * 100)} · {source}
                  </div>
                </div>
              )

              return (
                <div style={{ border: '1px solid var(--tm-line)', borderRadius: '0.5rem', marginBottom: '1rem', overflow: 'hidden' }}>
                  <div style={{
                    display: 'flex',
                    justifyContent: 'space-between',
                    alignItems: 'center',
                    gap: '0.75rem',
                    flexWrap: 'wrap',
                    padding: '0.5rem 0.85rem',
                    background: isLong ? POS_SOFT : NEG_SOFT,
                    borderBottom: '1px solid var(--tm-line)',
                  }}>
                    <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem' }}>
                      <strong style={{ fontSize: '0.85rem', color: isLong ? POS : NEG }}>{plan.side} plan</strong>
                      <Pill text={verdict.label} tone={verdict.tone} solid />
                    </div>
                    <span style={{ fontSize: '0.72rem', color: MUTED }}>
                      Stop beyond 1 ATR · target at the first {isLong ? 'strong resistance' : 'strong support'} (else 2R), on {INTERVAL_NOUN[setupInterval] ?? setupInterval} levels
                      {plan.anchor === 'LIVE' ? ' · from the live price' : ''}
                      {analysis.snapped ? ` · nearest published to the ${interval} chart` : ''}
                    </span>
                  </div>

                  <div style={{ padding: '0.9rem 0.85rem 0.5rem' }}>
                    <TickerEquityContext context={equityContextError ? null : equityContext} />
                    {/* Dec 5: a plan wider than MAX_STOP_PCT is not drawn; its stop and target would be far from anything to act on. */}
                    {plan.riskPct > MAX_STOP_PCT ? (
                      <p style={{ margin: '0.25rem 0 0.5rem', fontSize: '0.78rem', color: INK }}>
                        No usable {INTERVAL_NOUN[setupInterval] ?? setupInterval} plan: one ATR on these bars is {plainPct(((tradeSetup?.technicals.atr ?? 0) / plan.entry) * 100)} of the price,
                        so the nearest stop beyond normal noise is {plainPct(plan.riskPct)} away. A daily or shorter interval gives a plan to act on.
                      </p>
                    ) : <>
                    <div style={{ display: 'flex', justifyContent: 'space-between', gap: '1rem', marginBottom: '0.5rem' }}>
                      {isLong
                        ? endCap(plan.stop, 'Stop', NEG, plan.stopLabel, 'left')
                        : endCap(plan.target, 'Target', POS, plan.targetLabel, 'left')}
                      {isLong
                        ? endCap(plan.target, 'Target', POS, plan.targetLabel, 'right')
                        : endCap(plan.stop, 'Stop', NEG, plan.stopLabel, 'right')}
                    </div>

                    {/* Segment widths are the reward:risk ratio, drawn to scale. */}
                    <div style={{ position: 'relative' }}>
                      <div style={{ display: 'flex', height: 10, borderRadius: 5, overflow: 'hidden', background: LINE }}>
                        <div style={{ flexGrow: isLong ? plan.risk : plan.reward, background: isLong ? NEG : POS }} />
                        <div style={{ flexGrow: isLong ? plan.reward : plan.risk, background: isLong ? POS : NEG }} />
                      </div>
                      <div style={{
                        position: 'absolute', left: `${entryPct}%`, top: -5, bottom: -5,
                        width: 2, background: INK, transform: 'translateX(-1px)',
                      }} />
                      {nowPct !== null && (
                        <div style={{
                          position: 'absolute', left: `${nowPct}%`, top: -9, bottom: -9,
                          width: 2, background: INFO, transform: 'translateX(-1px)',
                        }} />
                      )}
                    </div>

                    <div style={{ position: 'relative', height: nowPct !== null ? 62 : 42, marginTop: '0.4rem' }}>
                      <div style={{
                        position: 'absolute',
                        top: 0,
                        left: `${Math.max(10, Math.min(90, entryPct))}%`,
                        transform: 'translateX(-50%)',
                        textAlign: 'center',
                        whiteSpace: 'nowrap',
                      }}>
                        <div style={LABEL}>{plan.anchor === 'LIVE' ? 'Entry · live price' : 'Entry · last close'}</div>
                        <div style={{ fontSize: '1rem', fontWeight: 700, color: INK }}>{money(plan.entry)}</div>
                      </div>
                      {nowPct !== null && (
                        <div style={{
                          position: 'absolute',
                          left: `${Math.max(10, Math.min(90, nowPct))}%`,
                          top: 42,
                          transform: 'translateX(-50%)',
                          whiteSpace: 'nowrap',
                          fontSize: '0.7rem',
                          fontWeight: 600,
                          color: INFO,
                        }}>
                          ▲ now {money(displayPrice)}{nowBeyond ? ' (outside plan)' : ''}
                        </div>
                      )}
                    </div>

                    {plan.published && (
                      // Dec 5 (user): the plan as published at the analysis close, and what the price has done to it since.
                      <div style={{ fontSize: '0.72rem', color: plan.published.status === 'STOP_CROSSED' ? NEG : plan.published.status === 'TARGET_REACHED' ? WARN : MUTED, marginBottom: '0.4rem' }}>
                        Published at the {INTERVAL_NOUN[setupInterval] ?? setupInterval} close {money(plan.published.entry)}: stop {money(plan.published.stop)}, target {money(plan.published.target)}
                        {' · '}{plan.published.status === 'STOP_CROSSED' ? 'the price has crossed that stop'
                          : plan.published.status === 'TARGET_REACHED' ? 'the price has reached that target' : 'the price is still inside it'}
                      </div>
                    )}
                    <div style={{
                      display: 'flex', gap: '1.25rem', flexWrap: 'wrap',
                      fontSize: '0.72rem', color: MUTED,
                      borderTop: '1px solid var(--tm-line)', paddingTop: '0.45rem',
                    }}>
                      <span>Risk <strong style={{ color: NEG }}>{money(plan.risk)}</strong> ({plainPct(plan.riskPct)})</span>
                      <span>Reward <strong style={{ color: POS }}>{money(plan.reward)}</strong> ({plainPct(plan.rewardPct)})</span>
                      <span>Ratio <strong style={{ color: INK }}>{plan.rr.toFixed(2)}R</strong></span>
                    </div>
                    </>}
                  </div>

                  <div
                    title={verdict.tooltip}
                    style={{
                      padding: '0.5rem 0.85rem',
                      borderTop: '1px solid var(--tm-line)',
                      background: SURFACE,
                      fontSize: '0.74rem',
                      color: verdict.tone === MUTED ? INK : verdict.tone,
                      cursor: 'help',
                    }}
                  >
                    {verdict.summary}
                  </div>

                  {verdict.cautions.length > 0 && (
                    <div style={{ borderTop: '1px solid var(--tm-line)', background: WARN_SOFT }}>
                      {verdict.cautions.map((caution, i) => (
                        <div key={i} style={{ padding: '0.45rem 0.85rem', fontSize: '0.72rem', color: INK }}>
                          <span style={{ color: WARN, fontWeight: 700 }}>⚠ </span>
                          {caution.detail}
                          <span style={{ color: MUTED }}> — {caution.source}, not scored above</span>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              )
            })() : (
              <div style={{ padding: '0.85rem', marginBottom: '1rem', border: '1px dashed var(--tm-line-strong)', borderRadius: '0.5rem', fontSize: '0.82rem' }}>
                <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', marginBottom: '0.35rem' }}>
                  <Pill text="No plan" tone={MUTED} solid />
                  <strong style={{ fontSize: '0.85rem', color: INK }}>No executable plan on this timeframe</strong>
                </div>
                <div style={{ color: MUTED }}>
                  {techSide
                    ? `A ${techSide} needs a stop and a first target bracketing ${money(tradeSetup.last_close)} — one of them is missing on ${INTERVAL_NOUN[setupInterval] ?? setupInterval} bars.`
                    : `Technicals are neutral on ${INTERVAL_NOUN[setupInterval] ?? setupInterval} bars, so there is no side to plan.`}
                </div>
              </div>
            )}

            </>)}

            {view === 'timeframes' && (() => {
              const votes = setupTimeframes.map(timeframe => ({
                timeframe,
                side: setups[timeframe] ? sideOfBias(setups[timeframe]!.direction.bias) : undefined,
              }))
              const available = votes.filter(vote => vote.side !== undefined)
              const longs = available.filter(vote => vote.side === 'LONG').length
              const shorts = available.filter(vote => vote.side === 'SHORT').length
              const neutrals = available.length - longs - shorts
              const share = (count: number) => available.length > 0 ? (count / available.length) * 100 : 0
              const headline = available.length === 0 ? 'No timeframe reads available'
                : longs === available.length ? 'Every timeframe reads long'
                  : shorts === available.length ? 'Every timeframe reads short'
                    : longs > 0 && shorts > 0 ? 'Timeframes disagree'
                      : longs > 0 ? `${longs} of ${available.length} timeframes read long`
                        : `${shorts} of ${available.length} timeframes read short`

              return (
                <>
                  <div className="tk-agreement">
                    <div className="tk-agreement__bar" aria-hidden="true">
                      <span style={{ width: `${share(longs)}%`, background: POS }} />
                      <span style={{ width: `${share(shorts)}%`, background: NEG }} />
                      <span style={{ width: `${share(neutrals)}%`, background: MUTED }} />
                    </div>
                    <strong>{headline}</strong>
                    <small>
                      {longs} long · {shorts} short · {neutrals} neutral · counted from the directional
                      technical vote on each interval, not a combined signal
                    </small>
                  </div>

                  <div className="tk-matrix-wrap">
                    <table className="tk-matrix">
                      <thead>
                        <tr>
                          {[
                            ['TF', 'Candle interval'],
                            ['Bias', 'Directional technical vote'],
                            ['Trend', 'EMA stack and 14-bar directional consistency'],
                            ['Structure', 'Newest active confirmed chart pattern plus elevated-volume pivot count and Fibonacci overlap'],
                            ['Direction', 'Completed-bar ADX(14) trend strength with +DI and −DI directional control'],
                            ['Momentum', 'RSI and MACD state'],
                            ['Volume flow', 'Participation: the last 8 completed bars against their 20-bar average (dashed line = 1×), RVOL of the newest bar and the 5-vs-20-bar trend. Pressure: Chaikin Money Flow (20), sell to buy.'],
                            ['Volatility', 'Annualized 20-bar historical volatility, trailing percentile and ATR percentage'],
                          ].map(([label, description], index) => (
                            <th
                              key={label}
                              title={description}
                              className={index === 0 ? 'tk-matrix__tf' : undefined}
                            >
                              {label}
                            </th>
                          ))}
                        </tr>
                      </thead>
                      <tbody>
                        {setupTimeframes.map(timeframe => {
                          const setup = setups[timeframe]
                          const note = setupReasonNote(multiSetup?.errors[timeframe])
                          if (!setup) return (
                            <tr key={timeframe}>
                              <td className="tk-matrix__tf">{timeframe}</td>
                              <td colSpan={7} style={{ color: MUTED }}>{note ? `Unavailable · ${note}` : 'Unavailable'}</td>
                            </tr>
                          )
                          const side = sideOfBias(setup.direction.bias)
                          const macdLabel = setup.technicals.macd_state.replace(/_/g, ' ').toLowerCase()
                          return (
                            <tr key={timeframe} className={timeframe === setupInterval ? 'is-primary' : undefined}>
                              <td className="tk-matrix__tf">
                                {timeframe}
                                <span>{timeframe === setupInterval ? 'primary' : timeframe === '1mo' ? 'context' : ''}</span>
                              </td>
                              <td style={{ color: side === 'LONG' ? POS : side === 'SHORT' ? NEG : MUTED, fontWeight: 700 }}>{side ?? 'NEUTRAL'}</td>
                              <td>
                                <strong style={{ color: trendTone(trendLabel(setup.ema_alignment.primary, setup.technicals.adx)) }}>
                                  {trendLabel(setup.ema_alignment.primary, setup.technicals.adx) ?? '—'}
                                </strong>
                                <div style={{ color: MUTED, fontSize: '10px' }}>{plainPct(setup.technicals.trend_consistency, 0)} consistency</div>
                              </td>
                              <td>
                                <StructureRead setup={setup} currentPrice={displayPrice} />
                              </td>
                              <td>
                                <DirectionStrengthTrack
                                  adx={setup.technicals.adx}
                                  plusDi={setup.technicals.plus_di}
                                  minusDi={setup.technicals.minus_di}
                                />
                              </td>
                              <td>
                                <strong><Abbr term="RSI" rsiMethod={setup.technicals.rsi_method} /> {setup.technicals.rsi.toFixed(1)}</strong>
                                <div style={{ color: MUTED, fontSize: '10px' }}><Abbr term="MACD" /> {macdLabel}</div>
                              </td>
                              <td>
                                <VolumeFlowRead technicals={setup.technicals} intraday={timeframe === '30m' || timeframe === '1h'} />
                              </td>
                              <td>
                                <VolatilityTrack
                                  value={setup.technicals.historical_volatility_pct}
                                  percentile={setup.technicals.historical_volatility_percentile}
                                  state={setup.technicals.historical_volatility_state}
                                  atrPct={setup.technicals.atr_pct}
                                />
                              </td>
                            </tr>
                          )
                        })}
                      </tbody>
                    </table>
                  </div>
                  <AbbreviationLegend terms={TIMEFRAME_TERMS} rsiMethod={rsiMethod} />
                </>
              )
            })()}

            {view === 'levels' && (() => {
              const price = displayPrice ?? tradeSetup.last_close
              const rows = visibleConfluenceZones

              return (
                <>
                  <div className="tk-subpanel">
                    <div className="tk-subpanel__head">
                      <strong>Confirmed price structures</strong>
                      <span>{setupInterval} selected · other timeframes are context</span>
                    </div>
                    {selectedStructuralPatterns.length === 0 && (
                      <div style={{ padding: '0.55rem 0.7rem', color: MUTED, fontSize: '0.72rem', borderBottom: visibleStructuralPatterns.length > 0 ? `1px solid ${LINE}` : undefined }}>
                        No active confirmed structure on {INTERVAL_NOUN[setupInterval] ?? setupInterval} bars.
                      </div>
                    )}
                    {visibleStructuralPatterns.length === 0 ? (
                      <div style={{ padding: '0.65rem 0.7rem', color: MUTED, fontSize: '0.74rem' }}>
                        No active head-and-shoulders, double-top, or double-bottom context on other timeframes.
                      </div>
                    ) : (
                      <div className="tk-structure-list">
                        {visibleStructuralPatterns.map(pattern => {
                          const tone = pattern.direction === 'BULLISH' ? POS : NEG
                          const breakDirection = pattern.direction === 'BULLISH' ? 'above' : 'below'
                          const failureDirection = pattern.direction === 'BULLISH' ? 'below' : 'above'
                          const targetDistance = displayPrice && displayPrice > 0
                            ? (pattern.target - displayPrice) / displayPrice * 100 : null
                          const targetLocation = targetDistance === null ? null
                            : `${plainPct(Math.abs(targetDistance))} ${targetDistance >= 0 ? 'above' : 'below'} live price`
                          const necklineHolds = displayPrice === null
                            ? null
                            : pattern.direction === 'BULLISH'
                              ? displayPrice >= pattern.neckline
                              : displayPrice <= pattern.neckline
                          const necklineStatus = necklineHolds === null ? null
                            : necklineHolds ? 'NECKLINE HOLDS'
                              : pattern.direction === 'BULLISH' ? 'BACK BELOW NECKLINE' : 'BACK ABOVE NECKLINE'
                          const pivots = pattern.pivots
                            .map(pivot => `${pivot.type} ${money(pivot.price)}`)
                            .join(' · ')
                          return (
                            <div
                              className="tk-structure-card"
                              key={`${pattern.timeframe}-${pattern.type}-${pattern.confirmation_time}`}
                              title={pivots}
                              style={{
                                borderTop: `${pattern.selected ? 3 : 1}px solid ${tone}`,
                                background: pattern.selected ? INFO_SOFT : 'var(--tm-surface)',
                              }}
                            >
                              <div className="tk-structure-card__head">
                                <Pill text={`${pattern.timeframe}${pattern.selected ? ' · SELECTED' : ' · CONTEXT'}`} tone={pattern.selected ? INFO : MUTED} />
                                <strong style={{ color: tone }}>{pattern.name}</strong>
                                {necklineStatus && (
                                  <Pill
                                    text={necklineStatus}
                                    tone={necklineHolds ? tone : WARN}
                                    title={necklineHolds
                                      ? 'Live price remains on the confirmed side of the neckline.'
                                      : 'Live price crossed back through the neckline; the pattern is weakened but has not reached its invalidation level.'}
                                  />
                                )}
                              </div>
                              <div style={{ fontSize: '0.7rem', color: INK }}>
                                Confirmed: close {breakDirection} {money(pattern.neckline)}
                              </div>
                              <div style={{ fontSize: '0.68rem', color: MUTED, marginTop: '0.15rem' }}>
                                Measured target {money(pattern.target)}{targetLocation ? ` · ${targetLocation}` : ''}
                              </div>
                              <div style={{ fontSize: '0.68rem', color: MUTED, marginTop: '0.15rem' }}>
                                Pattern fails on close {failureDirection} {money(pattern.invalidation)}
                              </div>
                              <div style={{ fontSize: '0.66rem', color: MUTED, marginTop: '0.15rem' }}>
                                Break occurred {pattern.bars_ago} {INTERVAL_NOUN[pattern.timeframe] ?? pattern.timeframe} bars ago
                              </div>
                            </div>
                          )
                        })}
                      </div>
                    )}
                  </div>
                  <div className="tk-subpanel">
                    <div className="tk-subpanel__head">
                      <div>
                        <strong>Cross-timeframe zones</strong>
                        <span>
                          {rows.length} nearest of {confluenceZones.length} · {setupInterval} evidence first · volume pivots are liquidity proxies
                        </span>
                      </div>
                      {selectedLevel && (
                        <div className="tk-level-selection" role="status">
                          <span>
                            On chart: {selectedLevel.label} {money(selectedLevel.price)}
                          </span>
                          <button
                            type="button"
                            onClick={() => setSelectedLevel(null)}
                            aria-label="Remove selected level from chart"
                            title="Remove selected level from chart"
                          >
                            <X size={14} strokeWidth={2} aria-hidden="true" />
                          </button>
                        </div>
                      )}
                    </div>
                    <PriceLadder
                      price={price}
                      priceCaption={`${displayPrice === null ? 'Analysis close' : 'Current'} ${money(price)} · ${setupInterval} analysis ${tradeSetup.date}`}
                      emptyMessage="No cross-timeframe zones resolved."
                      selectedKey={selectedLevel?.key ?? null}
                      onSelect={handleLevelSelect}
                      rows={rows.map(zone => {
                        const strengthTone = zone.strength === 'STRONG_CONFLUENCE' ? POS
                          : zone.strength === 'CONFLUENCE' ? INFO : MUTED
                        const roleTone = zone.role === 'SUPPORT' ? POS : zone.role === 'RESISTANCE' ? NEG : WARN
                        const orderedReferences = [...zone.references].sort((a, b) => {
                          const aSelected = a.interval === setupInterval
                          const bSelected = b.interval === setupInterval
                          return aSelected === bSelected ? 0 : aSelected ? -1 : 1
                        })
                        const evidence = orderedReferences.slice(0, 4)
                          .map(reference => `${reference.interval} ${reference.label}`)
                        const volumeReference = orderedReferences.find(reference => reference.family === 'volume_pivot')
                        const badges: LadderBadge[] = [{
                          text: zone.strength.replace(/_/g, ' '),
                          tone: strengthTone,
                          title: zone.strength === 'STRONG_CONFLUENCE'
                            ? 'At least two timeframes and two independent evidence families overlap here.'
                            : zone.strength === 'CONFLUENCE'
                              ? 'Multiple timeframes or independent evidence families overlap here.'
                              : 'One evidence source defines this level.',
                        }]
                        if (zone.families.includes('volume_pivot') && zone.families.includes('fibonacci')) {
                          badges.push({
                            text: 'Fib + volume pivot',
                            tone: INFO,
                            title: 'An elevated-volume swing pivot overlaps a Fibonacci retracement in this price zone.',
                          })
                        }
                        zone.confirmations.forEach(pattern => badges.push({
                          text: `${pattern.interval} ${pattern.name}`,
                          tone: pattern.direction === 'BULLISH' ? POS : pattern.direction === 'BEARISH' ? NEG : MUTED,
                          title: 'Completed-candle confirmation at this zone.',
                        }))
                        return {
                          key: `${zone.low}-${zone.high}`,
                          price: zone.midpoint,
                          priceLabel: Math.abs(zone.high - zone.low) > 0.005
                            ? `${money(zone.low)}–${money(zone.high)}`
                            : money(zone.midpoint),
                          title: zone.role.replace(/_/g, ' '),
                          titleTone: roleTone,
                          detail: evidence.join(' · '),
                          emphasis: zone.role === 'ACTIVE',
                          badges,
                          note: `${zone.intervals.length} timeframe${zone.intervals.length === 1 ? '' : 's'} · ${zone.families.length} evidence type${zone.families.length === 1 ? '' : 's'}`
                            + (volumeReference?.qualifier ? ` · ${volumeReference.qualifier}` : '')
                            + (zone.references.length > evidence.length ? ` · +${zone.references.length - evidence.length} more references` : '')
                            + (zone.confirmations.length === 0 ? ' · no completed-candle confirmation' : ''),
                        }
                      })}
                    />
                  </div>
                </>
              )
            })()}

            {view === 'fibonacci' && !fibonacciTradeSetup?.strategy_results.fibonacci && (
              <p style={{ fontSize: '0.8rem', color: MUTED }}>
                No confirmed Fibonacci swing on {INTERVAL_NOUN[setupInterval] ?? setupInterval} bars — the zigzag needs a completed
                leg larger than the detection threshold before levels can be drawn.
              </p>
            )}

            {view === 'fibonacci' && fibonacciTradeSetup?.strategy_results.fibonacci && (() => {
              const fib = fibonacciTradeSetup.strategy_results.fibonacci
              const active = fib.active_leg
              const price = displayPrice ?? fibonacciTradeSetup.last_close
              const priceContext = fibonacciPriceContext(fib, price)
              const confirmedMove = fib.trend_direction === 'uptrend_retracement'
                ? `Low ${money(fib.swing_low)} (${fib.swing_low_date}) → High ${money(fib.swing_high)} (${fib.swing_high_date})`
                : `High ${money(fib.swing_high)} (${fib.swing_high_date}) → Low ${money(fib.swing_low)} (${fib.swing_low_date})`
              const activeStatus = priceContext.activeState === 'EXTENDED'
                ? active?.end.type === 'high' ? 'Above published high' : 'Below published low'
                : priceContext.activeState === 'RETRACED' ? 'Published move fully retraced'
                  : priceContext.activeState === 'WITHIN' ? 'Within published move' : 'Unavailable'
              const currentRetracement = priceContext.activeState === 'WITHIN'
                ? `${plainPct(priceContext.activeRetracementPct!, 2)} provisional retracement`
                : activeStatus

              interface FibMapRow {
                price: number
                label: string
                source: string
                meaning: string
                tone: string
              }
              const confirmedContinuationRows: FibMapRow[] = active ? [
                ...fib.retracement_levels
                  .filter(level => level.kind !== 'full_retracement')
                  .filter(level => active.end.type === 'high'
                    ? level.price > active.end.price
                    : level.price < active.end.price)
                  .map(level => ({
                    price: level.price,
                    label: `Confirmed ${level.name}`,
                    source: 'Confirmed-basis retracement',
                    meaning: active.end.type === 'high'
                      ? 'Structural recovery target beyond the provisional high'
                      : 'Structural decline target beyond the provisional low',
                    tone: INFO,
                  })),
                ...fib.extension_levels
                  .filter(level => active.end.type === 'high'
                    ? level.price > active.end.price
                    : level.price < active.end.price)
                  .map(level => ({
                    price: level.price,
                    label: `Extension ${level.name}`,
                    source: 'Confirmed-basis extension',
                    meaning: active.end.type === 'high'
                      ? 'Extended upside target after full recovery'
                      : 'Extended downside target after full retracement',
                    tone: WARN,
                  })),
              ] : []
              const rawFibMapRows: FibMapRow[] = active ? [
                {
                  price: active.start.type === 'low' ? fib.swing_high : fib.swing_low,
                  label: `Confirmed ${active.start.type === 'low' ? 'high' : 'low'}`,
                  source: 'Structural basis',
                  meaning: '100% recovery of the confirmed leg',
                  tone: INFO,
                },
                {
                  price: active.end.price,
                  label: `Provisional ${active.end.type}`,
                  source: 'Developing extreme',
                  meaning: priceContext.activeState === 'EXTENDED'
                    ? active.end.type === 'high' ? 'Published high already exceeded' : 'Published low already broken'
                    : active.end.type === 'high' ? 'Published recovery high to exceed' : 'Published decline low to break',
                  tone: WARN,
                },
                ...confirmedContinuationRows,
                ...active.levels.map(level => ({
                  price: level.price,
                  label: level.name,
                  source: 'Provisional retracement',
                  meaning: level.name === priceContext.nearestLevel
                    ? `Nearest provisional level · ${level.price <= price ? 'support' : 'resistance'}`
                    : level.name === '50.0%' || level.name === '61.8%'
                      ? `Golden zone · ${level.price <= price ? 'support' : 'resistance'}`
                      : level.price <= price ? 'Potential support' : 'Potential resistance',
                  tone: level.name === priceContext.nearestLevel ? INFO : MUTED,
                })),
                {
                  price: active.start.price,
                  label: `Provisional origin · confirmed ${active.start.type}`,
                  source: 'Invalidation boundary',
                  meaning: active.end.type === 'high' ? 'Recovery fully retraced below here' : 'Decline fully retraced above here',
                  tone: NEG,
                },
              ] : []
              const fibRowsByPrice = new Map<string, FibMapRow>()
              rawFibMapRows.forEach(row => {
                const key = row.price.toFixed(2)
                if (!fibRowsByPrice.has(key)) fibRowsByPrice.set(key, row)
              })
              const allFibMapRows = [...fibRowsByPrice.values()]
              const aboveRows = allFibMapRows
                .filter(row => row.price >= price)
                .sort((a, b) => a.price - b.price)
              const belowRows = allFibMapRows
                .filter(row => row.price < price)
                .sort((a, b) => b.price - a.price)
              const trendRows = active?.end.type === 'high' ? aboveRows : belowRows
              const selectedFibRows = new Map<string, FibMapRow>()
              const selectFibRow = (row: FibMapRow | null | undefined) => {
                if (row) selectedFibRows.set(row.price.toFixed(2), row)
              }
              selectFibRow(aboveRows[0])
              selectFibRow(belowRows[0])
              selectFibRow(allFibMapRows.find(row => row.source === 'Developing extreme'))
              selectFibRow(trendRows.find(row => row.source.startsWith('Confirmed-basis')))

              allFibMapRows
                .filter(row => !selectedFibRows.has(row.price.toFixed(2)))
                .sort((a, b) => {
                  const aTrend = trendRows.includes(a)
                  const bTrend = trendRows.includes(b)
                  const aScore = Math.abs(a.price - price) / price * (aTrend ? 0.8 : 1)
                  const bScore = Math.abs(b.price - price) / price * (bTrend ? 0.8 : 1)
                  return aScore - bScore
                })
                .forEach(row => {
                  if (selectedFibRows.size < 7) selectFibRow(row)
                })

              const fibMapRows = [...selectedFibRows.values()].sort((a, b) => b.price - a.price)
              const fibMatchTolerance = Math.max(price * 0.003, fibonacciTradeSetup.technicals.atr * 0.25)
              const matchingFibTimeframes = (levelPrice: number) =>
                fibonacciTimeframes.filter(timeframe => {
                  if (timeframe === fibonacciSetupInterval) return false
                  const otherFib = setups[timeframe]?.strategy_results.fibonacci
                  if (!otherFib) return false
                  const levels = [
                    ...(otherFib.active_leg?.levels ?? []),
                    ...otherFib.target_levels,
                  ]
                  return levels.some(level => Math.abs(level.price - levelPrice) <= fibMatchTolerance)
                })

              return (
                <>
                  {fibonacciFallback && (
                    <p role="status" style={{ fontSize: '0.76rem', color: MUTED, margin: '0 0 0.75rem' }}>
                      No confirmed Fibonacci swing on {INTERVAL_NOUN[setupInterval] ?? setupInterval} bars; showing the nearest published {INTERVAL_NOUN[fibonacciSetupInterval] ?? fibonacciSetupInterval} setup.
                    </p>
                  )}
                  <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 240px), 1fr))', gap: '0.85rem', marginBottom: '0.85rem' }}>
                    <div style={PANEL}>
                      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '0.5rem', marginBottom: '0.35rem' }}>
                        <span style={LABEL}>Confirmed structural leg</span>
                        <Pill text={`Basis ${fibonacciTradeSetup.date} · ${fibonacciSetupInterval}`} tone={INFO} />
                      </div>
                      <div style={{ fontSize: '0.82rem', fontWeight: 600, color: INK }}>{confirmedMove}</div>
                      <div style={{ fontSize: '0.74rem', color: MUTED, marginTop: '0.25rem' }}>
                        Swing {plainPct(fib.swing_size_pct, 2)} · {fib.scope_bars} bars searched · {plainPct(fib.swing_detection_pct, 2)} pivot threshold
                      </div>
                    </div>

                    <div style={PANEL}>
                      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '0.5rem', marginBottom: '0.35rem' }}>
                        <span style={LABEL}>Published provisional move</span>
                        <Pill text={activeStatus} tone={WARN} />
                      </div>
                      {active ? (
                        <>
                        <div style={{ fontSize: '0.82rem', fontWeight: 600, color: INK }}>
                          {active.start.type === 'high' ? 'High' : 'Low'} {money(active.start.price)} ({active.start.date})
                          {' → '}{active.end.type === 'high' ? 'High' : 'Low'} {money(active.end.price)} ({active.end.date})
                        </div>
                        <div style={{ display: 'flex', gap: '1.25rem', flexWrap: 'wrap', marginTop: '0.45rem', fontSize: '0.76rem' }}>
                          <span><span style={{ color: MUTED }}>Reached at analysis </span><strong>{plainPct(fib.progress_reached_pct, 2)}</strong></span>
                          <span><span style={{ color: MUTED }}>{displayPrice === null ? 'At analysis close ' : 'Current '}</span><strong>{priceContext.progressCurrentPct === null ? 'Unavailable' : plainPct(priceContext.progressCurrentPct, 2)}</strong></span>
                        </div>
                        </>
                      ) : <span style={{ fontSize: '0.76rem', color: MUTED }}>No developing move.</span>}
                    </div>
                  </div>

                  {fibMapRows.length > 0 && (
                    <div className="tk-subpanel">
                      <div className="tk-subpanel__head">
                        <strong>Fibonacci price map</strong>
                        <span>Up to seven nearby levels, weighted toward the provisional trend</span>
                      </div>
                      <PriceLadder
                        price={price}
                        priceCaption={`${displayPrice === null ? 'Analysis close' : 'Current'} ${money(price)} · ${currentRetracement}`}
                        emptyMessage="No Fibonacci levels resolved."
                        selectedKey={selectedLevel?.key ?? null}
                        onSelect={handleLevelSelect}
                        rows={fibMapRows.map(row => ({
                          key: `${row.label}-${row.price}`,
                          price: row.price,
                          title: row.label,
                          titleTone: row.tone,
                          detail: row.meaning,
                          note: row.source,
                          badges: matchingFibTimeframes(row.price).map(timeframe => ({
                            text: timeframe,
                            tone: INFO,
                            title: 'A Fibonacci level within tolerance also exists on this timeframe.',
                          })),
                        }))}
                      />
                    </div>
                  )}
                </>
              )
            })()}

          </>
        )}
        </div>
      </section>
      )}
    </div>
  )
}

export default TickerDetail
