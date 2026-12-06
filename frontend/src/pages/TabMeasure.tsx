import { X } from 'lucide-react'

/** Dec 6: a hidden copy of the open tabs (same markup and styles) so useTabFit reads their natural widths. */
export function TabMeasure({ names }: { names: string[] }) {
  return <div className="sw-tab-measure" aria-hidden="true" inert>{names.map((name, index) => <span key={`${index}-${name}`}><button type="button" className="sw-pin-name" tabIndex={-1}>{name}</button><button type="button" className="sw-unpin" tabIndex={-1}><X size={12} /></button></span>)}</div>
}
