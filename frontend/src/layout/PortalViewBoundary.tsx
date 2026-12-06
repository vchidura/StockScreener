import { Component, type ErrorInfo, type ReactNode } from 'react'
import { AlertTriangle, RotateCcw } from 'lucide-react'
import { useLocation } from 'react-router-dom'

type BoundaryProps = { children: ReactNode; resetKey: string }

class PortalRenderBoundary extends Component<BoundaryProps, { failed: boolean }> {
  state = { failed: false }

  static getDerivedStateFromError() {
    return { failed: true }
  }

  componentDidCatch(error: Error, info: ErrorInfo) {
    console.error('Portal view render failed', error, info)
  }

  componentDidUpdate(previous: BoundaryProps, previousState: { failed: boolean }) {
    if (this.state.failed && previousState.failed && previous.resetKey !== this.props.resetKey) {
      this.setState({ failed: false })
    }
  }

  render() {
    if (!this.state.failed) return this.props.children
    return (
      <section className="tm-view-error" role="alert">
        <AlertTriangle size={20} aria-hidden="true" />
        <div>
          <strong>This page could not be displayed.</strong>
          <p>The rest of the portal is still available. Retry this view or choose another page from navigation.</p>
        </div>
        <button type="button" onClick={() => this.setState({ failed: false })}>
          <RotateCcw size={14} aria-hidden="true" />
          Retry
        </button>
      </section>
    )
  }
}

const SCREENER_PATHS = new Set(['/options/screener', '/stocks/screener'])

export function PortalViewBoundary({ children }: { children: ReactNode }) {
  const location = useLocation()
  const resetKey = `${location.pathname}${location.search}`
  // Dec 6 (user, screeners): the screeners keep their filters in the query string; remounting on every query change
  // closed the filter panel and dropped drafts at each Apply. They keep their state across query changes.
  const keepState = location.pathname.startsWith('/ticker/') || SCREENER_PATHS.has(location.pathname)
  return (
    <PortalRenderBoundary key={keepState ? location.pathname : resetKey} resetKey={resetKey}>
      {children}
    </PortalRenderBoundary>
  )
}