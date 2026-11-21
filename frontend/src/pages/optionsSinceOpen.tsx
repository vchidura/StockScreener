import type { CSSProperties } from 'react'
import type { OptionsSinceOpen } from '../services/api'

/**
 * Nov 21 (user): between the open and the session's first Options window, Activity, Flow, the Screener and the Overview
 * read the session's stored chain capture and streamed prints (API switch REALTIME_V2_OPTIONS_PAGES_BEFORE_FIRST_WINDOW).
 * The API marks those reads with `phase`; the page says so in one small line. Options alerts wait for the first window.
 */
export const SINCE_OPEN_PHASE = 'SINCE_OPEN_BEFORE_FIRST_WINDOW'

export interface OptionsSinceOpenRead {
  phase?: string | null
  since_open?: Partial<OptionsSinceOpen> | null
}

const timeEt = (value: string) => {
  const time = new Date(value)
  return Number.isNaN(time.getTime())
    ? null
    : new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hour: 'numeric', minute: '2-digit' }).format(time)
}

/** The page's line for a since-open read, or null for any other read. */
export function sinceOpenLabel(read?: OptionsSinceOpenRead | null): string | null {
  if (read?.phase !== SINCE_OPEN_PHASE) return null
  const captured = read.since_open?.chain_captured_at ? timeEt(read.since_open.chain_captured_at) : null
  return `Since the open — before the first Options window${captured ? ` · chain captured ${captured} ET` : ''}`
}

const LABEL_STYLE: CSSProperties = {
  margin: 0,
  padding: '5px 8px',
  color: 'var(--tm-warn)',
  background: 'var(--tm-warn-soft)',
  border: '1px solid var(--tm-warn)',
  fontSize: 11,
  fontWeight: 700,
}

export function SinceOpenLabel({ read }: { read?: OptionsSinceOpenRead | null }) {
  const label = sinceOpenLabel(read)
  if (!label) return null
  return <p className="options-since-open" role="note" style={LABEL_STYLE} title={read?.since_open?.definition}>{label}</p>
}
