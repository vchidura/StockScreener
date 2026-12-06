// Dec 6 2026 (user, screener rebuild): the one filter panel both screeners use - category tabs, a search, filter rows
// with one-click presets and Custom min/max, and one Apply / Save / Reset / Clear footer. The pages own their drafts;
// this component only lays them out.
import { type ReactNode } from 'react'
import { Check, RotateCcw, Save, X } from 'lucide-react'
import { hasCustomRange, type ApplyState, type FilterPreset } from './screenerFilterModel'
import './ScreenerFilterPanel.css'

export type PanelTab = { key: string; label: string; count: number }

export function ScreenerFilterPanel({ tabs, activeTab, onTab, search, onSearch, intro, children, onClose, footer, error, activeCount }: {
  tabs: PanelTab[]
  activeTab: string
  onTab: (key: string) => void
  search: string
  onSearch: (value: string) => void
  intro?: ReactNode
  children: ReactNode
  onClose: () => void
  footer: { onApply: () => void; applyDisabled?: boolean; applyState: ApplyState; onSave?: () => void; saveDisabled?: boolean; saveLabel?: string | null; saveTitle?: string; onReset?: () => void; resetLabel?: string; onClear?: () => void }
  error?: string
  activeCount: number
}) {
  return <>
    <header className="sw-rail-head"><strong>Filters{activeCount > 0 && <span className="sf-count" title={`${activeCount} filters set`}>{activeCount}</span>}</strong>
      <button type="button" className="sw-icon" title="Close filters" aria-label="Close filters" onClick={onClose}><X size={16} /></button></header>
    <div className="sf-tabs" role="tablist" aria-label="Filter categories">{tabs.map(tab => <button type="button" role="tab" key={tab.key}
      aria-selected={!search && activeTab === tab.key} className="sf-tab" onClick={() => { onSearch(''); onTab(tab.key) }}>
      {tab.label}{tab.count > 0 && <span className="sf-count">{tab.count}</span>}</button>)}</div>
    <div className="sw-filter-body">
      <label className="sw-search">Find a filter<input aria-label="Find a filter" type="search" value={search} onChange={event => onSearch(event.target.value)} /></label>
      {intro}
      <div className="sf-rows" role="tabpanel" aria-label={search ? 'Matching filters' : tabs.find(tab => tab.key === activeTab)?.label}>{children}</div>
      {error && <p className="sw-error sf-error" role="alert">{error}</p>}
    </div>
    <footer className="sw-filter-actions"><div>
      {/* Dec 6 (user): Apply changes -> Applied (applied, differs from the screen) -> Apply (idle: matches the screen). */}
      {footer.applyState === 'APPLY_CHANGES' ? <button type="button" className="sw-primary" disabled={footer.applyDisabled} onClick={footer.onApply}><Check size={15} />Apply changes</button>
        : footer.applyState === 'APPLIED' ? <button type="button" className="sw-primary sf-applied" disabled title="These filters are applied to the results" aria-live="polite"><Check size={15} />Applied</button>
        : <button type="button" className="sw-primary sf-idle" disabled title="The results match this screen's filters">Apply</button>}
      {footer.onSave && footer.saveLabel && <button type="button" title={footer.saveTitle || 'Save these filters as a screen'} disabled={footer.saveDisabled} onClick={footer.onSave}><Save size={14} />{footer.saveLabel}</button>}
    </div>{(footer.onReset || footer.onClear) && <div>
      {footer.onReset && <button type="button" title={footer.resetLabel || 'Back to the opened screen'} onClick={footer.onReset}><RotateCcw size={14} />Reset</button>}
      {footer.onClear && <button type="button" title="Clear every filter in the draft" onClick={footer.onClear}><X size={14} />Clear</button>}
    </div>}</footer>
  </>
}

export type RangeInput = { min: string; max: string; onMin: (value: string) => void; onMax: (value: string) => void; id: string; integer?: boolean; placeholderMin?: string }
export type OptionInput = { value: string; label: string; checked: boolean; onToggle: (checked: boolean) => void }

/** One filter: label and unit, presets (one click sets both bounds or a set of choices), Custom min/max, choices. */
export function FilterRow({ field, label, unit, active, badge, disabled, presets = [], presetOn, onPreset, range, options, help, extra, error, note }: {
  field: string
  label: string
  unit?: string
  active: boolean
  badge?: ReactNode
  disabled?: string
  presets?: FilterPreset[]
  presetOn?: (preset: FilterPreset) => boolean
  onPreset?: (preset: FilterPreset) => void
  range?: RangeInput
  options?: OptionInput[]
  help?: ReactNode
  extra?: ReactNode
  error?: string
  note?: ReactNode
}) {
  const custom = !!range && hasCustomRange(range.min, range.max, presets.filter(preset => !preset.values))
  return <div className="sw-field sf-row" data-field={field} data-active={active || undefined} aria-disabled={!!disabled || undefined}>
    <div className="sw-field-heading"><label htmlFor={range ? range.id : undefined}>{label}{unit && <small> ({unit})</small>}{badge}</label>
      {help}</div>
    {disabled ? <p className="sf-disabled" role="note">{disabled}</p> : <>
      {note && <p className="sf-note">{note}</p>}
      {presets.length > 0 && <div className="sf-presets" role="group" aria-label={`${label} choices`}>{presets.map(preset =>
        <button type="button" key={preset.label} aria-pressed={!!presetOn?.(preset)} onClick={() => onPreset?.(preset)}>{preset.label}</button>)}</div>}
      {options && <div className="sw-categories sf-options">{options.map(option => <label key={option.value}><input type="checkbox"
        aria-label={`${label}: ${option.label}`} checked={option.checked} onChange={event => option.onToggle(event.target.checked)} />{option.label}</label>)}</div>}
      {range && <details className="sf-custom" open={custom || !presets.length || undefined}><summary>Custom{custom ? ' (set)' : ''}</summary>
        <div className="sw-range"><input id={range.id} aria-label={`Minimum ${label}`} aria-invalid={!!error} inputMode={range.integer ? 'numeric' : 'decimal'} maxLength={32}
          placeholder={range.placeholderMin || 'Min'} value={range.min} onChange={event => range.onMin(event.target.value)} />
          <span>to</span><input aria-label={`Maximum ${label}`} aria-invalid={!!error} inputMode={range.integer ? 'numeric' : 'decimal'} maxLength={32}
            placeholder="Max" value={range.max} onChange={event => range.onMax(event.target.value)} /></div></details>}
      {extra}
    </>}
    {error && <small role="alert" className="sw-error">{error}</small>}
  </div>
}

/** The "How to read this page" note at the top of the panel. */
export function FilterIntro({ children }: { children: ReactNode }) {
  return <details className="sf-intro"><summary>How to read this page</summary><ul>{children}</ul></details>
}
