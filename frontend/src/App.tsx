import { lazy, Suspense } from 'react'
import { Routes, Route, Navigate, useLocation, useParams } from 'react-router-dom'
import AppShell from './layout/AppShell'
import { PortalViewBoundary } from './layout/PortalViewBoundary'
import { SessionDateProvider } from './layout/sessionDate'
import { PortalIdentityGate } from './layout/PortalIdentityGate'

const DashboardNext = lazy(() => import('./pages/DashboardNext'))
// Nov 26 (user): the five strategy pages share one module and read /api/strategies/board. The Strategies Overview
// and the per-ticker release dump are retired: All Tickers' Strategies view and Stocks Research show the same.
const GapScreener = lazy(() => import('./pages/StrategyPages').then(module => ({ default: module.GapImbalancePage })))
const MAScreener = lazy(() => import('./pages/StrategyPages').then(module => ({ default: module.MaCrossoverPage })))
const MomentumPullback = lazy(() => import('./pages/StrategyPages').then(module => ({ default: module.MomentumPullbackPage })))
const BearishBounce = lazy(() => import('./pages/StrategyPages').then(module => ({ default: module.BearishBouncePage })))
const FibonacciScreener = lazy(() => import('./pages/StrategyPages').then(module => ({ default: module.FibonacciPage })))
const SectorIntelligence = lazy(() => import('./pages/SectorIntelligence'))
const MarketConditionsPage = lazy(() => import('./pages/MarketConditionsPage'))
const SectorPerformancePage = lazy(() => import('./pages/SectorPerformancePage'))
const StockResearchPage = lazy(() => import('./pages/StockResearchPage'))
const AllTickers = lazy(() => import('./pages/AllTickersBoard'))
const PatternWatch = lazy(() => import('./pages/PatternWatch'))
const TickerWorkspace = lazy(() => import('./pages/ticker/TickerWorkspace'))
const OptionsActivityPage = lazy(() => import('./pages/OptionsActivityPage'))
const OptionsFlowPage = lazy(() => import('./pages/OptionsFlowPage'))
const OptionsOverviewPage = lazy(() => import('./pages/OptionsOverviewPage'))
const OptionsScreenerPage = lazy(() => import('./pages/OptionsScreeningWorkspace'))
const StockScreenerPage = lazy(() => import('./pages/StockScreeningPage'))
const StockAlertsPage = lazy(() => import('./pages/StockAlertsPage'))
const OptionsAlertsPage = lazy(() => import('./pages/OptionsAlertsPage'))
const Account = lazy(() => import('./pages/auth/Account'))
const SignIn = lazy(() => import('./pages/auth/SignIn'))
const SignUp = lazy(() => import('./pages/auth/SignUp'))

function RouteFallback() {
  const tickerRoute = useLocation().pathname.startsWith('/ticker/')
  return (
    <div className="loading" role="status" aria-busy="true">
      <div className="spinner" aria-hidden="true" />
      {tickerRoute ? 'Loading chart data...' : 'Loading workspace…'}
    </div>
  )
}

function PersistenceRedirect() {
  const location = useLocation()
  return <Navigate to={`/stocks/research${location.search}`} replace />
}

function StrategyTickerRedirect() {
  const { symbol = '' } = useParams<{ symbol: string }>()
  return <Navigate to={`/stocks/research?ticker=${encodeURIComponent(symbol.toUpperCase())}`} replace />
}

function PortalRoutes({ realtimeOnly }: { realtimeOnly: boolean }) {
  if (realtimeOnly) return (
    <Suspense fallback={<RouteFallback />}>
      <Routes>
        <Route path="/" element={<DashboardNext />} />
        <Route path="/dashboard-next" element={<Navigate to="/" replace />} />
        <Route path="/overview" element={<AllTickers />} />
        <Route path="/overview-next" element={<Navigate to="/overview" replace />} />
        <Route path="/sector-intelligence" element={<SectorIntelligence />} />
        <Route path="/market-conditions" element={<MarketConditionsPage />} />
        <Route path="/sector-performance" element={<SectorPerformancePage />} />
        <Route path="/pattern-watch" element={<PatternWatch />} />
        <Route path="/gaps" element={<GapScreener />} />
        <Route path="/ma-crossover" element={<MAScreener />} />
        <Route path="/momentum-pullback" element={<MomentumPullback />} />
        <Route path="/bearish-bounce" element={<BearishBounce />} />
        <Route path="/fibonacci" element={<FibonacciScreener />} />
        <Route path="/strategies/overview" element={<Navigate to="/overview?view=strategies" replace />} />
        <Route path="/strategy-research/:symbol" element={<StrategyTickerRedirect />} />
        <Route path="/ticker/:symbol" element={<TickerWorkspace />} />
        <Route path="/ticker/:symbol/:view" element={<TickerWorkspace />} />
        <Route path="/stocks/screener" element={<StockScreenerPage />} />
        <Route path="/stocks/alerts" element={<StockAlertsPage />} />
        <Route path="/stocks/persistence" element={<PersistenceRedirect />} />
        <Route path="/stocks/research" element={<StockResearchPage />} />
        <Route path="/stock-research/*" element={<PersistenceRedirect />} />
        <Route path="/options/activity" element={<OptionsActivityPage />} />
        <Route path="/options/overview" element={<OptionsOverviewPage />} />
        <Route path="/options/flow" element={<OptionsFlowPage />} />
        <Route path="/options/screener" element={<OptionsScreenerPage />} />
        <Route path="/options/alerts" element={<OptionsAlertsPage />} />
        <Route path="/options/*" element={<Navigate to="/options/screener" replace />} />
        <Route path="/account" element={<Account />} />
        <Route path="/scanner-results" element={<PersistenceRedirect />} />
        <Route path="/scanner-evaluation" element={<PersistenceRedirect />} />
        <Route path="/backtest" element={<PersistenceRedirect />} />
        <Route path="*" element={<Navigate to="/" replace />} />
      </Routes>
    </Suspense>
  )

  return (
    <Suspense fallback={<RouteFallback />}>
      <Routes>
        <Route path="/" element={<DashboardNext />} />
        <Route path="/dashboard-next" element={<Navigate to="/" replace />} />
        <Route path="/gaps" element={<GapScreener />} />
        <Route path="/ma-crossover" element={<MAScreener />} />
        <Route path="/momentum-pullback" element={<MomentumPullback />} />
        <Route path="/bearish-bounce" element={<BearishBounce />} />
        <Route path="/fibonacci" element={<FibonacciScreener />} />
        <Route path="/strategies/overview" element={<Navigate to="/overview?view=strategies" replace />} />
        <Route path="/strategy-research/:symbol" element={<StrategyTickerRedirect />} />
        <Route path="/overview" element={<AllTickers />} />
        <Route path="/overview-next" element={<Navigate to="/overview" replace />} />
        <Route path="/sector-intelligence" element={<SectorIntelligence />} />
        <Route path="/market-conditions" element={<MarketConditionsPage />} />
        <Route path="/sector-performance" element={<SectorPerformancePage />} />
        <Route path="/pattern-watch" element={<PatternWatch />} />
        <Route path="/stocks/persistence" element={<PersistenceRedirect />} />
        <Route path="/stocks/research" element={<StockResearchPage />} />
        <Route path="/stock-research/*" element={<PersistenceRedirect />} />
        <Route path="/options/activity" element={<OptionsActivityPage />} />
        <Route path="/options/overview" element={<OptionsOverviewPage />} />
        <Route path="/options/flow" element={<OptionsFlowPage />} />
        <Route path="/options/screener" element={<OptionsScreenerPage />} />
        <Route path="/options/alerts" element={<OptionsAlertsPage />} />
        <Route path="/stocks/screener" element={<StockScreenerPage />} />
        <Route path="/stocks/alerts" element={<StockAlertsPage />} />
        <Route path="/options/*" element={<Navigate to="/options/screener" replace />} />
        <Route path="/account" element={<Account />} />
        <Route path="/scanner-results" element={<PersistenceRedirect />} />
        <Route path="/scanner-evaluation" element={<PersistenceRedirect />} />
        <Route path="/backtest" element={<PersistenceRedirect />} />
        <Route path="/ticker/:symbol" element={<TickerWorkspace />} />
        <Route path="/ticker/:symbol/:view" element={<TickerWorkspace />} />
        <Route path="*" element={<Navigate to="/" replace />} />
      </Routes>
    </Suspense>
  )
}

function App() {
  const realtimeDeployment = import.meta.env.VITE_REALTIME_ONLY === 'true'
  if (realtimeDeployment) return (
    <PortalIdentityGate>
      <SessionDateProvider>
        <AppShell realtimeOnly>
          <PortalViewBoundary>
            <PortalRoutes realtimeOnly />
          </PortalViewBoundary>
        </AppShell>
      </SessionDateProvider>
    </PortalIdentityGate>
  )

  return (
    <Suspense fallback={<RouteFallback />}>
      <Routes>
        <Route path="/signin" element={<SignIn />} />
        <Route path="/signup" element={<SignUp />} />
        <Route
          path="*"
          element={
            <SessionDateProvider>
              <AppShell>
                <PortalViewBoundary>
                  <PortalRoutes realtimeOnly={false} />
                </PortalViewBoundary>
              </AppShell>
            </SessionDateProvider>
          }
        />
      </Routes>
    </Suspense>
  )
}

export default App
