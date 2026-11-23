// Nov 12 (TP7): hover titles and collapsible legends for the ticker page abbreviations (data in tickerShared).
import type { ReactNode } from 'react'
import { glossaryEntry, glossaryTitle } from './tickerShared'

export { GLOSSARY, TIMEFRAME_TERMS, glossaryTitle } from './tickerShared'

/** An abbreviation with its definition on hover. `rsiMethod` (TP8) is the setup's `technicals.rsi_method`. */
export function Abbr({ term, children, rsiMethod }: { term: string; children?: ReactNode; rsiMethod?: string }) {
  return <abbr className="tk-abbr" title={glossaryTitle(term, rsiMethod)}>{children ?? term}</abbr>
}

/** Small collapsible list of the abbreviations a view uses. */
export function AbbreviationLegend({ terms, label = 'Abbreviations', rsiMethod }: { terms: string[]; label?: string; rsiMethod?: string }) {
  return (
    <details className="tk-legend">
      <summary>{label}: {terms.join(' · ')}</summary>
      <dl>
        {terms.filter(term => glossaryEntry(term, rsiMethod)).map(term => (
          <div key={term}>
            <dt>{term}</dt>
            <dd><strong>{glossaryEntry(term, rsiMethod)!.name}.</strong> {glossaryEntry(term, rsiMethod)!.meaning}</dd>
          </div>
        ))}
      </dl>
    </details>
  )
}
