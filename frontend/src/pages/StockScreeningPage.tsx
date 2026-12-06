import { Fragment, useEffect, useEffectEvent, useMemo, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'
import { AlertTriangle, ArrowDown, ArrowLeft, ArrowRight, ArrowUp, Check, CircleHelp, Download, Eye as ChevronDown, Eye as ChevronRight, Save, SlidersHorizontal, X } from 'lucide-react'
import { usePublishPageContext } from '../layout/pageContext'
import { ColumnPicker, type ColumnSpec } from '../layout/PageChrome'
import { getGapDetails, getHourlyDetails, getScreeningCatalog, queryScreening } from '../services/screening'
import { appliedScreeningColumns, comparisonDate, liveNotice, compileDraft, DEFAULT_COLUMNS, downloadText, emptyDraft, emptyPredicate, filterLabel, formatMarketCap, formatValue, getBuiltInScreens, screeningLabel, STOCK_RETIRED_FIELDS, toDraft, hasDraftFilter, hourlyContextTiming, hourlyObservedBehavior, hourlyTimestamp, newComparisonReason, newOnlyRequest, removeDraftFilter, resultCsv, ruleIdentity, screeningColumns, screeningColumnGroup, screeningColumnPresets, screeningDetailFacts, screeningDisplayColumns, screeningFieldHelp, screeningTimeframeLabel, screeningValueClass, selectedScreeningColumnPreset, type Draft, type FieldHelpScope, type FieldSpec, type GapDetails, type HourlyDetails, type ScreeningCatalog, type ScreeningRequest, type ScreeningResult, type ScreeningRow } from './screeningModel'
import { useScreenLibrary } from './useScreenLibrary'
import { dailyCoverageNotice } from './screeningModel'
import ScreenLibrary, { Modal } from './ScreenLibrary'
import PatternWatchLink from './PatternWatchLink'
import { formatLiveTime, useLivePrices, useRunningSession, withLiveScreeningRow } from '../services/livePrices'
import { FilterIntro, FilterRow, ScreenerFilterPanel } from './ScreenerFilterPanel'
import { footerState, formatCompactNumber, nameTaken, nameTakenMessage, missingLabel, missingTitle, presetMatches, STOCK_FILTER_PRESETS, STOCK_FILTER_TABS, STOCK_PANEL_SPECIALS, toggleRangePreset, toggleValuesPreset, valuesPresetMatches, visibleTabFields } from './screenerFilterModel'
import './StockScreeningPage.css'

export default function StockScreeningPage() {
  const [draft, setDraft] = useState<Draft>(emptyDraft)
  const [request, setRequest] = useState<ScreeningRequest>(() => ({ predicate: emptyPredicate(), generation: null, view: 'CURRENT', new_only: false, sort: 'ticker', descending: false, offset: 0, limit: 100 }))
  const [showNewMarkers, setShowNewMarkers] = useState(true)
  const [columnSelection, setColumns] = useState(DEFAULT_COLUMNS)
  const selectedColumns = screeningColumns(columnSelection)
  const columns = screeningDisplayColumns(selectedColumns, request.predicate)
  const [filtersOpen, setFiltersOpen] = useState(false)
  const [mobile, setMobile] = useState(() => matchMedia('(max-width: 760px)').matches)
  const [expanded, setExpanded] = useState<string | null>(null)
  const [fieldSearch, setFieldSearch] = useState('')
  const [filterTab, setFilterTab] = useState('descriptive')
  const [applyOpen, setApplyOpen] = useState(false)
  // Dec 6 (user): Save is separate from Apply. UPDATE / SAVE_NEW from a saved screen; SAVE_NEW from a built-in (never
  // saved over); NEW names a new screen at its first Apply.
  const [applyMode, setApplyMode] = useState<'SAVE_NEW' | 'UPDATE' | 'NEW'>('SAVE_NEW')
  const [namePrompted, setNamePrompted] = useState(false)
  const [applyName, setApplyName] = useState('')
  const drawer = useRef<HTMLDialogElement>(null)
  const catalogQuery = useQuery({ queryKey: ['screening-catalog'], queryFn: ({ signal }) => getScreeningCatalog(signal), staleTime: 60_000, refetchOnWindowFocus: false })
  const catalog = catalogQuery.data
  const library = useScreenLibrary({ catalog, draft, request, columns: selectedColumns, setDraft, setRequest, setColumns })
  const dailyRequest = { ...request, generation: null }
  const query = useQuery({ queryKey: ['screening-query', dailyRequest], queryFn: ({ signal }) => queryScreening(dailyRequest, signal), enabled: !!catalog?.publications.length && library.ready, staleTime: 60_000, gcTime: 60_000, refetchOnWindowFocus: false })
  const storedResult = query.data
  const runningSession = useRunningSession()
  const liveTickers = useMemo(() => storedResult?.rows.map(row => row.ticker) ?? [], [storedResult])
  const live = useLivePrices(liveTickers, runningSession)
  // Dec 6 (user): when the answer is already live (price / change / volume filtered on the running session's 1-minute
  // bars) the table shows exactly the values the filter used; the quote overlay is only for an answer that is not.
  const result = useMemo(() => (storedResult && live.asOf && storedResult.generation.live?.status !== 'LIVE'
    ? { ...storedResult, rows: storedResult.rows.map(row => withLiveScreeningRow(row, live.prices.get(row.ticker))) }
    : storedResult), [storedResult, live.asOf, live.prices])
  const coverageNotice = dailyCoverageNotice(result?.generation)
  const expandedRow = result?.rows.find(row => row.security_id === expanded)
  const gapQuery = useQuery({ queryKey: ['screening-gap-details', result?.generation.generation, expandedRow?.security_id, request.predicate.gap || null],
    queryFn: ({ signal }) => getGapDetails(result!.generation.generation, expandedRow!.security_id, request.predicate.gap || null, signal),
    enabled: !!catalog?.gaps && !!expandedRow?.gap_summary, staleTime: 60_000, gcTime: 60_000, refetchOnWindowFocus: false })
  const hourlyQuery = useQuery({ queryKey: ['screening-hourly-details', result?.generation.generation, expandedRow?.security_id],
    queryFn: ({ signal }) => getHourlyDetails(result!.generation.generation, expandedRow!.security_id, signal),
    enabled: !!catalog?.hourly && !!expandedRow?.hourly, staleTime: 60_000, gcTime: 60_000, refetchOnWindowFocus: false })
  const hourlySource = result?.generation.hourly_source
  const comparison = result?.comparison
  const resultCount = result?.result_count ?? result?.matched_count ?? 0
  const compiled = catalog ? compileDraft(draft, catalog) : null
  const hasErrors = !!compiled && Object.keys(compiled.errors).length > 0
  const draftChanged = !!compiled && (hasErrors || ruleIdentity(compiled.predicate) !== ruleIdentity(request.predicate))
  const hasHourly = columns.includes('hourly')
  const isLive = result?.generation.live?.status === 'LIVE'
  const liveMessage = liveNotice(result?.generation.live, iso => new Date(iso).toLocaleTimeString('en-US', { timeZone: 'America/New_York', hour: 'numeric', minute: '2-digit' }))
  const baseLabels: Record<string, string> = { ticker: 'Stock', price: isLive ? 'Price (live)' : 'Close', change: isLive ? '% change (live)' : 'Session change', volume: isLive ? 'Volume today' : 'Volume', patterns: 'Candle occurrences', gaps: 'Daily gap', hourly: '1h values', hourly_behavior: '1h filter context' }
  const specs: ColumnSpec[] = screeningColumns([...Object.keys(catalog?.fields || {}), 'patterns', ...(catalog?.gaps ? ['gaps'] : []), ...(catalog?.hourly ? ['hourly'] : []), ...(request.predicate.hourly ? ['hourly_behavior'] : [])]).map(key => {
    const spec = catalog?.fields[key]
    const name = spec ? screeningLabel(key, catalog) : key
    const label = baseLabels[key] || (key !== 'market_cap' && (spec?.unit === 'USD' || spec?.unit === 'USD/day' || spec?.unit === 'shares') ? `${name} (${spec.unit})` : name)
    return { key, group: screeningColumnGroup(key, spec), locked: DEFAULT_COLUMNS.includes(key) || !!request.predicate.hourly && ['hourly', 'hourly_behavior'].includes(key), label: screeningTimeframeLabel(key, label, hasHourly) }
  })
  const optionalColumns = selectedColumns.slice(DEFAULT_COLUMNS.length)
  const allEquitiesColumns = useMemo(() => getBuiltInScreens(catalog).find(screen => screen.id === 'all')?.columns || DEFAULT_COLUMNS, [catalog])
  const columnPresets = screeningColumnPresets(catalog, library.builtIn?.columns || (library.active ? DEFAULT_COLUMNS : allEquitiesColumns), library.builtIn ? request.predicate : undefined)
  const columnPreset = selectedScreeningColumnPreset(selectedColumns, columnPresets)
  const units = (unit: string) => unit === 'fraction' ? '%' : unit === 'category' || unit === 'index' ? '' : unit
  // Dec 6 (user): one tabbed panel - presets set a filter in one click, Custom holds typed bounds, Apply applies.
  const isSet = (field: string) => field === 'patterns' ? draft.patterns.length > 0 : field === 'gap' ? !!draft.gap?.enabled : field === 'hourly' ? !!draft.hourly?.enabled : hasDraftFilter(draft.fields[field])
  const panelTabs = STOCK_FILTER_TABS.map(tab => ({ key: tab.key, label: tab.label, count: tab.fields.filter(isSet).length }))
  const shownFields = visibleTabFields(STOCK_FILTER_TABS, filterTab, fieldSearch, field => screeningLabel(field, catalog))
    .filter(field => (STOCK_PANEL_SPECIALS as readonly string[]).includes(field) || !!catalog?.fields[field])
  const retiredInDraft = STOCK_RETIRED_FIELDS.filter(field => hasDraftFilter(draft.fields[field]))
  const activeFilterCount = Object.values(draft.fields).filter(hasDraftFilter).length + (draft.patterns.length ? 1 : 0) + (draft.gap?.enabled ? 1 : 0) + (draft.hourly?.enabled ? 1 : 0)
  const context = result?.generation.context
  const screenPredicate = library.active?.predicate || library.builtIn?.predicate || null
  const applyNameTaken = applyMode !== 'UPDATE' && nameTaken(applyName, library.workspace.screens)
  // Dec 6 (user): one footer rule for both screeners (screenerFilterModel.footerState).
  const footer = footerState({ kind: library.fresh ? 'NEW' : library.active ? 'SAVED' : 'BUILTIN', draftChanged,
    appliedChanged: ruleIdentity(request.predicate) !== ruleIdentity(library.baseline), hasFilters: activeFilterCount > 0 })
  usePublishPageContext({ eyebrow: 'Daily screening', title: 'Stock Screener', status: [{ label: 'Session', value: result?.generation.session || 'Awaiting publication' }, ...(live.asOf ? [{ label: 'Prices', value: formatLiveTime(live.asOf) }] : [])] })

  useEffect(() => {
    const media = matchMedia('(max-width: 760px)')
    const change = () => setMobile(media.matches)
    media.addEventListener('change', change)
    return () => media.removeEventListener('change', change)
  }, [])
  useEffect(() => {
    if (!mobile || !drawer.current) return
    if (filtersOpen && !drawer.current.open) drawer.current.showModal()
    if (!filtersOpen && drawer.current.open) drawer.current.close()
  }, [mobile, filtersOpen])
  useEffect(() => { setFieldSearch('') }, [library.workspace.active_tab])
  useEffect(() => { setNamePrompted(false) }, [library.freshId])

  function toggleFilters() {
    if (!filtersOpen) setFieldSearch('')
    setFiltersOpen(!filtersOpen)
  }

  function apply() {
    if (!compiled || hasErrors) return
    if (library.fresh && !namePrompted && library.writable) { setApplyMode('NEW'); setApplyName(library.freshName); setApplyOpen(true); return }
    applyDraft()
  }
  function applyDraft() {
    if (!compiled || hasErrors) return
    setColumns(previous => appliedScreeningColumns(previous, compiled.predicate))
    setRequest(previous => ({ ...previous, predicate: compiled.predicate, generation: null, offset: 0, new_only: compiled.predicate.hourly ? false : previous.new_only }))
    setExpanded(null)
    if (mobile) setFiltersOpen(false)
  }
  function openSave() {
    if (!compiled || hasErrors) return
    // Dec 6 (user): a new screen already named at its first Apply saves under that name without asking again.
    if (library.fresh && library.freshName && !nameTaken(library.freshName, library.workspace.screens)) { void library.save(library.freshName, true); return }
    setApplyMode(library.active ? 'UPDATE' : 'SAVE_NEW')
    setApplyName(library.active ? `${library.active.name.slice(0, 73)} (copy)` : library.fresh ? library.freshName : `My ${(library.builtIn?.name || 'All equities').slice(0, 76)}`)
    setApplyOpen(true)
  }
  function sortBy(key: string) {
    setRequest(previous => ({ ...previous, sort: key, descending: previous.sort === key ? !previous.descending : key !== 'ticker', offset: 0 }))
  }
  async function confirmApply() {
    if (!compiled || hasErrors || library.busy) return
    if (!library.writable || applyMode === 'UPDATE' && !library.active) return
    const saved = await library.save(applyMode === 'UPDATE' ? library.active!.name : applyName, applyMode !== 'UPDATE')
    if (!saved) return
    setExpanded(null)
    setApplyOpen(false)
    if (mobile) setFiltersOpen(false)
  }
  function applyWithoutSaving() {
    library.setFreshName(applyName.trim())
    setNamePrompted(true)
    setApplyOpen(false)
    applyDraft()
  }
  function removeFilter(field: string) {
    const predicate = { ...request.predicate, filters: request.predicate.filters.filter(filter => filter.field !== field), patterns: field === 'patterns' ? [] : request.predicate.patterns, gap: field === 'gap' ? undefined : request.predicate.gap, hourly: field === 'hourly' ? undefined : request.predicate.hourly }
    setRequest(previous => ({ ...previous, predicate, offset: 0 }))
    setDraft(previous => removeDraftFilter(previous, field))
  }
  function editField(field: string, values: Partial<Draft['fields'][string]>) {
    setDraft(previous => ({ ...previous, fields: { ...previous.fields, [field]: { ...(previous.fields[field] || { min: '', max: '', values: [] }), ...values } } }))
  }
  function editGapField(field: string, values: Partial<Draft['fields'][string]>) {
    setDraft(previous => ({ ...previous, gap: { enabled: true, fields: { ...previous.gap?.fields,
      [field]: { ...(previous.gap?.fields[field] || { min: '', max: '', values: [] }), ...values } } } }))
  }
  function moveOptionalColumn(index: number, direction: -1 | 1) {
    setColumns(previous => {
      const extra = screeningColumns(previous).slice(DEFAULT_COLUMNS.length)
      if (index + direction < 0 || index + direction >= extra.length) return screeningColumns(previous)
      ;[extra[index], extra[index + direction]] = [extra[index + direction], extra[index]]
      return screeningColumns(extra)
    })
  }
  function editHourlyField(field: string, bound: 'min' | 'max', value: string) {
    setDraft(previous => ({ ...previous, hourly: { enabled: true, fields: { ...previous.hourly?.fields,
      [field]: { ...(previous.hourly?.fields[field] || { min: '', max: '', values: [] }), [bound]: value } } } }))
  }
  const columnOrder = optionalColumns.length > 0 && <details className="sw-column-order"><summary>Optional column order</summary><ol>{optionalColumns.map((key, index) => <li key={key}><span>{specs.find(spec => spec.key === key)?.label || key}</span><button type="button" className="sw-icon" title="Move column earlier" aria-label={`Move ${key} column earlier`} disabled={index === 0} onClick={() => moveOptionalColumn(index, -1)}><ArrowUp size={13} /></button><button type="button" className="sw-icon" title="Move column later" aria-label={`Move ${key} column later`} disabled={index === optionalColumns.length - 1} onClick={() => moveOptionalColumn(index, 1)}><ArrowDown size={13} /></button></li>)}</ol></details>
  function stockRow(field: string) {
    if (field === 'patterns') return <FilterRow key={field} field={field} label="Candles" active={draft.patterns.length > 0} note="Completed daily candles on the screen's session"
      extra={<><label className="sf-note">Match<select aria-label="Candle match" value={draft.pattern_mode} onChange={event => setDraft(previous => ({ ...previous, pattern_mode: event.target.value as Draft['pattern_mode'] }))}><option value="ANY">Any selected</option><option value="NONE">None selected</option>{draft.pattern_mode === 'ALL' && <option value="ALL">All selected</option>}</select></label>
        {Object.entries(catalog?.patterns || {}).map(([id, spec]) => <div className="sw-candle-field" key={id}><label className="sw-pattern"><input type="checkbox" checked={draft.patterns.includes(id)} onChange={event => setDraft(previous => ({ ...previous, patterns: event.target.checked ? [...previous.patterns, id] : previous.patterns.filter(value => value !== id) }))} />{spec.label}<span>{spec.direction > 0 ? <ArrowUp size={13} /> : spec.direction < 0 ? <ArrowDown size={13} /> : null}</span></label><FieldHelpButton field={id} scope="pattern" /></div>)}</>} />
    if (field === 'gap') return <FilterRow key={field} field={field} label="Daily gap context" active={!!draft.gap?.enabled} disabled={catalog?.gaps ? undefined : 'Gap publication unavailable'} error={compiled?.errors.gap}
      extra={<><label className="sw-pattern" title="All conditions must match one gap formed within 0-20 trading sessions; formation requires an open at least 1% beyond the previous high or low"><input type="checkbox" checked={!!draft.gap?.enabled} onChange={event => setDraft(previous => ({ ...previous, gap: { enabled: event.target.checked, fields: previous.gap?.fields || {} } }))} />Has matching daily gap</label>
        {draft.gap?.enabled && Object.entries(catalog?.gaps?.fields || {}).map(([gapField, spec]) => <div className="sw-field" key={gapField} data-active={hasDraftFilter(draft.gap?.fields[gapField]) || undefined}>
          <div className="sw-field-heading"><label htmlFor={spec.type === 'number' ? `gap-${gapField}-min` : undefined}>{spec.label} {units(spec.unit) && <small>({units(spec.unit)})</small>}</label><FieldHelpButton field={gapField} scope="gap" spec={spec} /></div>
          {spec.type === 'category' ? <div className="sw-categories">{spec.options.map(value => <label key={value}><input type="checkbox" aria-label={`${spec.label}: ${formatValue(value)}`} checked={draft.gap?.fields[gapField]?.values.includes(value) || false} onChange={event => editGapField(gapField, { values: event.target.checked ? [...(draft.gap?.fields[gapField]?.values || []), value] : (draft.gap?.fields[gapField]?.values || []).filter(item => item !== value) })} />{formatValue(value)}</label>)}</div> : <div className="sw-range">
            <input id={`gap-${gapField}-min`} aria-label={`${spec.label} minimum ${units(spec.unit)}`} aria-invalid={!!compiled?.errors[`gap.${gapField}`]} inputMode={gapField === 'formation_age' ? 'numeric' : 'decimal'} maxLength={64} placeholder="Min" value={draft.gap?.fields[gapField]?.min || ''} onChange={event => editGapField(gapField, { min: event.target.value })} />
            <span>to</span><input aria-label={`${spec.label} maximum ${units(spec.unit)}`} aria-invalid={!!compiled?.errors[`gap.${gapField}`]} inputMode={gapField === 'formation_age' ? 'numeric' : 'decimal'} maxLength={64} placeholder={gapField === 'formation_age' ? '20' : 'Max'} value={draft.gap?.fields[gapField]?.max || ''} onChange={event => editGapField(gapField, { max: event.target.value })} />
          </div>}{compiled?.errors[`gap.${gapField}`] && <small role="alert" className="sw-error">{compiled.errors[`gap.${gapField}`]}</small>}
        </div>)}</>} />
    if (field === 'hourly') return <FilterRow key={field} field={field} label="Hourly context (1h)" active={!!draft.hourly?.enabled} disabled={catalog?.hourly ? undefined : 'Hourly publication unavailable'} error={compiled?.errors.hourly}
      note={`Snapshot: ${hourlyTimestamp(hourlySource?.market_time)}`}
      extra={<><label className="sw-pattern"><input type="checkbox" checked={!!draft.hourly?.enabled} onChange={event => setDraft(previous => ({ ...previous, hourly: { enabled: event.target.checked, fields: previous.hourly?.fields || {} } }))} />Filter hourly context</label>
        {draft.hourly?.enabled && Object.entries(catalog?.hourly?.fields || {}).map(([hourField, spec]) => <div className="sw-field" key={hourField} data-active={hasDraftFilter(draft.hourly?.fields[hourField]) || undefined}>
          <div className="sw-field-heading"><label htmlFor={`hourly-${hourField}-min`}>{spec.label} <small>({units(spec.unit)})</small></label><FieldHelpButton field={hourField} scope="hourly" spec={spec} /></div>
          <div className="sw-range"><input id={`hourly-${hourField}-min`} aria-label={`${spec.label} minimum ${units(spec.unit)}`} aria-invalid={!!compiled?.errors[`hourly.${hourField}`]} inputMode="decimal" maxLength={64} placeholder="Min" value={draft.hourly?.fields[hourField]?.min || ''} onChange={event => editHourlyField(hourField, 'min', event.target.value)} />
            <span>to</span><input aria-label={`${spec.label} maximum ${units(spec.unit)}`} aria-invalid={!!compiled?.errors[`hourly.${hourField}`]} inputMode="decimal" maxLength={64} placeholder="Max" value={draft.hourly?.fields[hourField]?.max || ''} onChange={event => editHourlyField(hourField, 'max', event.target.value)} /></div>
          {compiled?.errors[`hourly.${hourField}`] && <small className="sw-error" role="alert">{compiled.errors[`hourly.${hourField}`]}</small>}
        </div>)}</>} />
    const spec = catalog!.fields[field]
    const input = draft.fields[field] || { min: '', max: '', values: [] }
    const presets = STOCK_FILTER_PRESETS[field] || []
    const label = screeningLabel(field, catalog)
    const unit = field === 'market_cap' ? 'USD' : units(spec.unit)
    const served = !result || !context || !(field in (context.coverage || {})) || context.coverage[field] > 0
    const reason = field in (context?.coverage || {}) ? result?.rows.find(row => row.missing[field])?.missing[field] : undefined
    const common = { field, label, unit, active: hasDraftFilter(input), error: compiled?.errors[field], help: <FieldHelpButton field={field} spec={spec} />,
      disabled: served ? undefined : `No values for this session (${missingTitle(reason)}).` }
    if (spec.type === 'category') return <FilterRow key={field} {...common} presets={presets} presetOn={preset => valuesPresetMatches(input.values, preset)}
      onPreset={preset => editField(field, { values: toggleValuesPreset(input.values, preset) })}
      options={spec.options.map(value => ({ value, label: formatValue(value), checked: input.values.includes(value),
        onToggle: checked => editField(field, { values: checked ? [...input.values, value] : input.values.filter(item => item !== value) }) }))} />
    return <FilterRow key={field} {...common} presets={presets} presetOn={preset => presetMatches(input.min, input.max, preset)}
      onPreset={preset => editField(field, toggleRangePreset(input.min, input.max, preset))}
      range={{ id: `${field}-min`, min: input.min, max: input.max, onMin: value => editField(field, { min: value }), onMax: value => editField(field, { max: value }), integer: spec.unit === 'days' }} />
  }
  const filters = <ScreenerFilterPanel tabs={panelTabs} activeTab={filterTab} onTab={setFilterTab} search={fieldSearch} onSearch={setFieldSearch} activeCount={activeFilterCount}
    onClose={() => setFiltersOpen(false)} error={hasErrors ? 'Correct the highlighted filters before applying.' : undefined}
    intro={<>
      <FilterIntro>
        <li><strong>Live price, % change and volume.</strong> While a session runs they come from the newest final 1-minute bars (refresh for newer); before the open and after the close, from the last completed session.</li>
        <li><strong>Everything else is daily</strong> (moving averages, momentum, RSI / ADX / ATR, setups, sector, earnings): the last completed session.</li>
        <li><strong>Presets</strong> set a filter in one click; <strong>Custom</strong> takes your own bounds. Percent fields take percent (5 = 5%). Bounds are inclusive.</li>
        <li><strong>Indicators, sector and earnings</strong> come from Stocks Research, the security reference and the earnings calendars for the same session. Funds have no sector or earnings.</li>
        <li><strong>Unavailable is not zero.</strong> A stock without a value never matches a bound on that field; it is counted as unknown.</li>
        <li><strong>New only</strong> compares with the previous session under the same rules; it is off for rules on hourly context, indicators, sector or earnings.</li>
      </FilterIntro>
      {retiredInDraft.length > 0 && <div className="sf-retired" role="note"><span>This screen uses filters no longer in the panel. They still apply:</span>
        {retiredInDraft.map(field => <button type="button" key={field} onClick={() => setDraft(previous => removeDraftFilter(previous, field))}><X size={12} />Remove {screeningLabel(field, catalog)}</button>)}</div>}
    </>}
    footer={{ onApply: apply, applyDisabled: !compiled || hasErrors, applyState: footer.apply, onSave: openSave, saveDisabled: !compiled || hasErrors || !library.writable,
      saveLabel: footer.save, saveTitle: library.active ? `Update ${library.active.name} or save a copy` : library.fresh ? 'Name and save this new screen' : 'Built-in screens are not changed; save these filters as your own screen',
      onReset: footer.reset && catalog ? () => setDraft(toDraft(screenPredicate || emptyPredicate(), catalog)) : undefined, resetLabel: 'Back to the opened screen\'s filters', onClear: footer.clear ? () => setDraft(emptyDraft()) : undefined }}>
    {catalog && shownFields.map(stockRow)}
    {catalog && !shownFields.length && <p className="sf-note sw-search">No matching filters</p>}
  </ScreenerFilterPanel>

  return <div className="screening-workspace">
    <ScreenLibrary library={library} catalog={catalog} onNewScreenStarted={() => { setExpanded(null); setFieldSearch(''); setApplyOpen(false); setFiltersOpen(true) }} filterControl={<button type="button" className="sw-icon" title={filtersOpen ? 'Hide filters' : 'Show filters'} aria-label="Toggle filters" aria-expanded={filtersOpen} onClick={toggleFilters}><SlidersHorizontal size={16} /></button>} tools={<>
      <label className="sw-column-preset" title="Display layout only; filters and matches stay unchanged"><select aria-label="Column preset" value={columnPreset} onChange={event => { const preset = columnPresets[event.target.value]; if (preset) setColumns([...preset.columns]) }}><option value="" disabled>Custom columns</option>{Object.entries(columnPresets).map(([key, preset]) => <option key={key} value={key}>{preset.label}</option>)}</select></label>
      <ColumnPicker columns={specs} hidden={new Set(specs.filter(spec => !columns.includes(spec.key)).map(spec => spec.key))} onToggle={key => { if (!specs.find(spec => spec.key === key)?.locked) setColumns(previous => screeningColumns(previous.includes(key) ? previous.filter(value => value !== key) : [...previous, key])) }} onShowAll={() => setColumns(screeningColumns(specs.filter(spec => spec.key !== 'hourly_behavior').map(spec => spec.key)))} onReset={() => setColumns([...columnPresets.screen.columns])}><label className="sw-marker-option"><input type="checkbox" checked={showNewMarkers} onChange={event => setShowNewMarkers(event.target.checked)} />New markers</label>{columnOrder}</ColumnPicker>
      <button type="button" className="sw-icon" title="Export displayed rows with session and generation" aria-label="Export displayed rows" disabled={!result?.rows.length} onClick={() => result && downloadText(resultCsv(result, columns, request.predicate), `screening-${result.generation.session}-page-${request.offset / 100 + 1}.csv`, 'text/csv;charset=utf-8')}><Download size={16} /></button>
    </>} />
    {library.error && <div className="sw-warning" role="alert"><AlertTriangle size={16} />{library.error}</div>}
    {library.recovered && <div className="sw-warning" role="status">Recovered unsaved filters. <button type="button" onClick={library.discardDraft}>Discard recovered draft</button></div>}
    {applyOpen && <Modal title={applyMode === 'NEW' ? 'Name this screen' : 'Save screen'} close={() => { if (!library.busy) setApplyOpen(false) }}><form onSubmit={event => { event.preventDefault(); void confirmApply() }}>
      {library.active ? <fieldset className="sw-apply-options"><legend>{library.active.name}</legend>
        <label><input type="radio" name="apply-action" value="UPDATE" checked={applyMode === 'UPDATE'} disabled={!library.writable || library.busy} onChange={() => setApplyMode('UPDATE')} />Update this saved screen</label>
        <label><input type="radio" name="apply-action" value="SAVE_NEW" checked={applyMode === 'SAVE_NEW'} disabled={!library.writable || library.busy} onChange={() => setApplyMode('SAVE_NEW')} />Save as a new screen</label>
      </fieldset> : <p className="sf-save-kind">{library.fresh ? 'Name this screen to keep it in My saved screens and open it as its own tab.' : `${library.builtIn?.name || 'All equities'} is built in and stays as it is. Your filters are saved as a new screen in My saved screens.`}</p>}
      {applyMode !== 'UPDATE' && <label>Screen name<input required autoFocus maxLength={80} value={applyName} placeholder="Name this screen" disabled={library.busy} onChange={event => setApplyName(event.target.value)} /></label>}
      {applyNameTaken ? <p className="sw-error" role="alert">{nameTakenMessage(applyName)}</p> : library.error && <p className="sw-error" role="alert">{library.error}</p>}
      <footer><button type="button" disabled={library.busy} onClick={() => setApplyOpen(false)}>Cancel</button>{applyMode === 'NEW' && <button type="button" disabled={library.busy || applyNameTaken} onClick={applyWithoutSaving}><Check size={15} />Apply without saving</button>}<button type="submit" disabled={hasErrors || library.busy || !library.writable || applyNameTaken || applyMode !== 'UPDATE' && !applyName.trim()}><Save size={15} />{applyMode === 'UPDATE' ? 'Update and apply' : 'Save and apply'}</button></footer>
    </form></Modal>}
    <div className={`sw-layout ${filtersOpen && !mobile ? 'sw-with-rail' : ''}`}>
      {mobile ? <dialog ref={drawer} className="sw-drawer" aria-label="Screening filters" onCancel={() => setFiltersOpen(false)} onClose={() => setFiltersOpen(false)}>{filters}</dialog> : filtersOpen && <aside className="sw-rail" aria-label="Screening filters">{filters}</aside>}
      <main id="sw-result-panel" className="sw-results" aria-label="Screening results">
        <div className="sw-results-bar"><div><strong>{result?.matched_count ?? '...'} matches</strong><span>{result?.unknown_count ?? '...'} unknown</span><label className="sw-new-only" title="New matches under the same rules since the previous completed session"><input type="checkbox" checked={!!request.new_only} disabled={query.isFetching || !request.new_only && comparison?.status !== 'READY'} onChange={event => { setRequest(previous => newOnlyRequest(previous, event.target.checked)); setExpanded(null) }} />New only{comparison?.status === 'READY' && <span>({comparison.new_count})</span>}</label>{comparison?.status === 'READY' ? <span className="sw-comparison-date" title={`${comparison.current_session} vs ${comparison.previous_session}`}>{comparisonDate(comparison.current_session)} vs {comparisonDate(comparison.previous_session)}</span> : result && <span title={newComparisonReason(comparison?.status)}>New comparison unavailable</span>}{comparison?.status === 'READY' && comparison.unavailable_count > 0 && <span title="Current matches without a verified comparison; excluded from New only">{comparison.unavailable_count} comparisons unavailable</span>}</div><div className="sw-sort"><label>Sort<select aria-label="Sort results" value={request.sort} onChange={event => setRequest(previous => ({ ...previous, sort: event.target.value, offset: 0 }))}><option value="ticker">Stock</option>{Object.keys(catalog?.fields || {}).map(key => <option key={key} value={key}>{screeningLabel(key, catalog)}</option>)}</select></label><button type="button" className="sw-icon" title={request.descending ? 'Descending order' : 'Ascending order'} aria-label="Reverse sort order" onClick={() => setRequest(previous => ({ ...previous, descending: !previous.descending, offset: 0 }))}>{request.descending ? <ArrowDown size={15} /> : <ArrowUp size={15} />}</button></div></div>
        <div className="sw-chips" aria-label="Applied filters">{result && catalog && <>
          {request.predicate.filters.map(filter => { const retired = (STOCK_RETIRED_FIELDS as readonly string[]).includes(filter.field)
            return <span key={filter.field} className={retired ? 'sf-chip-retired' : undefined} title={retired ? 'Retired filter: no longer in the panel, still applied' : undefined}>{filterLabel(filter, catalog)}{retired ? ' (retired)' : ''}<button type="button" aria-label={`Remove ${screeningLabel(filter.field, catalog)} filter`} onClick={() => removeFilter(filter.field)}><X size={12} /></button></span> })}
          {request.predicate.patterns.length > 0 && <span>{request.predicate.pattern_mode}: {request.predicate.patterns.map(pattern => catalog.patterns[pattern.id].label).join(', ')}<button type="button" aria-label="Remove pattern filters" onClick={() => removeFilter('patterns')}><X size={12} /></button></span>}
          {request.predicate.gap && catalog.gaps && <span aria-label="Applied daily gap conditions" title="All conditions apply to the same gap episode">Daily gap: {request.predicate.gap.filters.length ? request.predicate.gap.filters.map(filter => filterLabel(filter, { ...catalog, fields: catalog.gaps!.fields }, 'nested')).join('; ') : 'Any within 0-20 sessions'}<button type="button" aria-label="Remove daily gap conditions" onClick={() => removeFilter('gap')}><X size={12} /></button></span>}
          {request.predicate.hourly && catalog.hourly && <span aria-label="Applied hourly conditions">{request.predicate.hourly.filters.map(filter => filterLabel(filter, { ...catalog, fields: catalog.hourly!.fields }, 'nested')).join('; ')}<button type="button" aria-label="Remove hourly conditions" onClick={() => removeFilter('hourly')}><X size={12} /></button></span>}
          {!request.predicate.filters.length && !request.predicate.patterns.length && !request.predicate.gap && !request.predicate.hourly && <small>All eligible instruments</small>}
        </>}{draftChanged && <small className="sw-draft-status">Unapplied changes</small>}</div>
        {hourlySource && (columns.includes('hourly') || request.predicate.hourly) && <div className="sw-hourly-status" role="status">{hourlyContextTiming(result?.generation.market_time, hourlySource)}{result?.hourly_stale || hourlySource.status !== 'READY' ? ' / Stale or unavailable' : ''}{request.predicate.hourly && ' / New comparison unavailable for hourly rules'}</div>}
        {live.asOf && <div className="sw-hourly-status" role="status">Close, session change and volume are from today's latest window, as of {formatLiveTime(live.asOf)}. Screen criteria and other columns use the last close.</div>}
        {result?.stale && !live.asOf && <div className="sw-warning" role="status"><AlertTriangle size={16} />Stale screening publication: {result.generation.session}</div>}
        {liveMessage && <div className={`sf-banner ${liveMessage.tone === 'warn' ? 'is-stale' : 'is-live'}`} role="status" aria-label="Live prices">{liveMessage.text}</div>}
        {coverageNotice && <div className="sw-warning" role="status" aria-label="Daily source coverage"><AlertTriangle size={16} /><span>{coverageNotice}</span></div>}
        {(catalogQuery.isError || query.isError) && <div role="alert" className="sw-warning"><AlertTriangle size={16} />Screening publication unavailable. <button type="button" onClick={() => { void catalogQuery.refetch(); void query.refetch() }}>Retry</button></div>}
        {catalog?.status === 'AWAITING_FIRST_PUBLICATION' ? <div className="sw-empty">Awaiting first daily screening publication</div> : query.isFetching && !result ? <div className="sw-empty" role="status">Loading published screening facts...</div> : result && <>
          <div className="sw-table-scroll"><table><thead><tr><th aria-label="Match explanation" />{columns.map(key => { const sortable = key === 'ticker' || !!catalog?.fields[key]; const sorted = request.sort === key ? request.descending ? 'descending' : 'ascending' : 'none'
            return <th key={key} data-column={key} aria-sort={sortable ? sorted : undefined}><span className="sw-column-heading">{sortable ? <button type="button" className="sf-sort-header" aria-sort={sorted} title={`Sort by ${specs.find(spec => spec.key === key)?.label || key}`} onClick={() => sortBy(key)}>{specs.find(spec => spec.key === key)?.label || key}{sorted === 'ascending' ? <ArrowUp size={11} /> : sorted === 'descending' ? <ArrowDown size={11} /> : null}</button> : <span>{specs.find(spec => spec.key === key)?.label || key}</span>}<FieldHelpButton field={key} spec={catalog?.fields[key]} /></span></th> })}</tr></thead><tbody>
            {result.rows.map(row => <Fragment key={row.security_id}><tr><td><button type="button" className="sw-icon" aria-label={`Explain ${row.ticker}`} aria-expanded={expanded === row.security_id} onClick={() => setExpanded(expanded === row.security_id ? null : row.security_id)}>{expanded === row.security_id ? <ChevronDown size={15} /> : <ChevronRight size={15} />}</button></td>{columns.map(key => <td key={key} data-column={key}>{key === 'ticker' ? <><span className="sw-ticker-label"><Link to={`/ticker/${encodeURIComponent(row.ticker)}`} title="Open stock chart">{row.ticker}</Link>{showNewMarkers && row.new_status === 'NEW' && <span className="sw-new-marker" title={`New match since ${comparison?.previous_session}; same applied rules`}>New</span>}</span><small title={row.company_name || ''}>{row.company_name}</small></> : key === 'hourly' ? <HourlySummary hourly={row.hourly} predicate={request.predicate} /> : key === 'hourly_behavior' ? <p className="sw-hourly-behavior">{hourlyObservedBehavior(row, request.predicate, !!result.hourly_stale)}</p> : key === 'gaps' ? <div className="sw-gap-summary">{row.gap_summary?.representative ? <><span>{formatValue(row.gap_summary.representative.values.direction)} / {formatValue(row.gap_summary.representative.values.state)}</span><small>{row.gap_summary.representative.values.formation_age} sessions / {formatValue(row.gap_summary.representative.values.fill_fraction, { unit: 'fraction' })} filled</small><small>{formatValue(row.gap_summary.representative.values.distance_fraction, { unit: 'fraction' })} from edge / {row.gap_summary.matching_count} matching</small></> : <span title={row.gap_summary?.reason}>{row.gap_summary?.status === 'READY' ? 'No matching gap' : 'Unavailable'}</span>}</div> : key === 'patterns' ? Object.entries(row.patterns).filter(([, observation]) => observation.present).map(([id]) => catalog?.patterns[id]?.label).join(', ') || (Object.keys(row.patterns).length ? 'None' : 'Unavailable') : row.values[key] == null ? <span className="sf-missing" title={missingTitle(row.missing[key])}>{missingLabel(row.missing[key])}</span> : <span className={screeningValueClass(key, row.values[key])} title={key === 'price' ? 'Completed daily close in USD' : (key === 'volume' || key === 'dollar_volume_20') && typeof row.values[key] === 'number' ? `${key === 'volume' ? '' : '$'}${row.values[key].toLocaleString('en-US', { maximumFractionDigits: 0 })}${key === 'volume' ? ' shares' : ''}` : undefined}>{key === 'price' && typeof row.values[key] === 'number' ? row.values[key].toLocaleString('en-US', { style: 'currency', currency: 'USD' }) : key === 'market_cap' ? formatMarketCap(row.values[key]) : key === 'volume' ? formatCompactNumber(row.values[key]) : key === 'dollar_volume_20' ? formatCompactNumber(row.values[key], '$') : formatValue(row.values[key], catalog?.fields[key])}</span>}</td>)}</tr>
              {expanded === row.security_id && <tr className="sw-explanation"><td colSpan={columns.length + 1}><div><strong>{row.ticker} match explanation</strong><dl><div><dt>Source session</dt><dd>{row.session}</dd></div><div><dt>Generation</dt><dd>{result.generation.generation}</dd></div><div><dt>Security / bar revision</dt><dd>{row.security_id} / {row.source_bar_id}</dd></div><div><dt>Quality</dt><dd>{row.quality.join(', ')}</dd></div><div><dt>New comparison</dt><dd>{newComparisonReason(row.new_reason)}{comparison?.previous_session && ` (${comparison.previous_session})`}</dd></div><div><dt>Prior generation</dt><dd>{comparison?.previous_generation || 'Unavailable'}</dd></div></dl>{!row.explanations.length && <p>Eligible instrument with a valid completed daily bar. No additional predicates.</p>}{row.explanations.map(explanation => <p key={explanation.field}><b>{explanation.field === 'gap' ? 'Daily gap' : explanation.field === 'hourly' ? 'Hourly context' : catalog?.fields[explanation.field]?.label || 'Patterns'}</b>: {explanation.state} {explanation.conditions ? explanation.conditions.map(condition => `${catalog?.hourly?.fields[condition.field]?.label}: ${formatValue(condition.value, catalog?.hourly?.fields[condition.field])} (${condition.state})`).join('; ') : explanation.field === 'gap' ? explanation.reason : explanation.observations ? explanation.observations.map(observation => `${catalog?.patterns[observation.field]?.label}: ${observation.state}`).join('; ') : `${formatValue(explanation.value, catalog?.fields[explanation.field])} (${explanation.reason})`}</p>)}{row.hourly && <HourlyContextDetails data={hourlyQuery.data} fields={catalog?.hourly?.fields || {}} loading={hourlyQuery.isFetching && !hourlyQuery.data} error={hourlyQuery.isError} retry={() => void hourlyQuery.refetch()} />}{row.gap_summary && <GapEpisodeDetails data={gapQuery.data} loading={gapQuery.isFetching && !gapQuery.data} error={gapQuery.isError} retry={() => void gapQuery.refetch()} />}</div></td></tr>}
            </Fragment>)}
          </tbody></table></div>{!result.rows.length && <div className="sw-empty">{request.new_only ? comparison?.status === 'READY' ? 'No verified new matches' : 'New comparison unavailable' : 'No matching stocks'}{result.unknown_count > 0 && <span>{result.unknown_count} instruments have unknown required data</span>}</div>}
          <footer className="sw-pager"><span>{result.rows.length ? `${request.offset + 1}-${request.offset + result.rows.length} of ${resultCount}${request.new_only ? ' new matches' : ''}` : request.new_only ? '0 new matches' : '0 results'}</span><div><button type="button" className="sw-icon" aria-label="Previous page" title="Previous page" disabled={request.offset === 0} onClick={() => setRequest(previous => ({ ...previous, offset: Math.max(0, previous.offset - 100) }))}><ArrowLeft size={16} /></button><button type="button" className="sw-icon" aria-label="Next page" title="Next page" disabled={request.offset + result.rows.length >= resultCount} onClick={() => setRequest(previous => ({ ...previous, offset: previous.offset + 100 }))}><ArrowRight size={16} /></button></div></footer>
          <details className="sw-diagnostics"><summary>Publication details</summary><dl><div><dt>Source cutoff</dt><dd>{result.generation.source_cutoff}</dd></div><div><dt>Published</dt><dd>{result.generation.observed_at}</dd></div><div><dt>Capture</dt><dd>{result.generation.capture_mode}</dd></div><div><dt>Momentum rank population</dt><dd>{result.generation.rank_population} eligible instruments before filtering</dd></div><div><dt>Persistence</dt><dd>{result.generation.persistence_status}</dd></div></dl><ul>{Object.entries(result.generation.field_coverage).map(([field, count]) => <li key={field}>{screeningLabel(field, catalog)}: {count} / {result.universe_count}</li>)}
            {Object.entries(context?.coverage || {}).map(([field, count]) => <li key={field}>{screeningLabel(field, catalog)}: {count} / {result.universe_count} (context)</li>)}</ul>
            {context && <p className="sf-note">Context: research {context.research_status === 'READY' ? `session ${context.research_session}` : missingTitle(context.research_status)}; earnings {context.earnings_status === 'READY' ? `as of ${context.earnings_as_of}` : missingTitle(context.earnings_status)}</p>}</details>
        </>}
      </main>
    </div>
    {expandedRow && catalog && result && <ScreeningDetailDrawer row={expandedRow} catalog={catalog} generation={result.generation} comparison={comparison} hourlyStale={!!result.hourly_stale} gap={gapQuery.data} gapLoading={gapQuery.isFetching && !gapQuery.data} gapError={gapQuery.isError} retryGap={() => void gapQuery.refetch()} onClose={() => setExpanded(null)} />}
  </div>
}

function ScreeningDetailDrawer({ row, catalog, generation, comparison, hourlyStale, gap, gapLoading, gapError, retryGap, onClose }: {
  row: ScreeningRow
  catalog: ScreeningCatalog
  generation: ScreeningResult['generation']
  comparison?: ScreeningResult['comparison']
  hourlyStale: boolean
  gap?: GapDetails
  gapLoading: boolean
  gapError: boolean
  retryGap: () => void
  onClose: () => void
}) {
  const closeOnEscape = useEffectEvent(onClose)
  const groups = screeningDetailFacts(row, catalog)
  const patterns = Object.entries(row.patterns).filter(([, observation]) => observation.present)
  const gapEpisode = gap?.matching_episodes.find(episode => episode.episode_id === row.gap_summary?.representative?.episode_id)
    || gap?.matching_episodes[0]
  useEffect(() => {
    const overflow = document.body.style.overflow
    document.body.style.overflow = 'hidden'
    const keydown = (event: KeyboardEvent) => { if (event.key === 'Escape') closeOnEscape() }
    document.addEventListener('keydown', keydown)
    return () => {
      document.body.style.overflow = overflow
      document.querySelector<HTMLButtonElement>(`button[aria-label="Explain ${row.ticker}"]`)?.focus()
      document.removeEventListener('keydown', keydown)
    }
  }, [row.ticker])
  const explanationText = (explanation: ScreeningRow['explanations'][number]) => explanation.conditions
    ? explanation.conditions.map(condition => `${catalog.hourly?.fields[condition.field]?.label || condition.field}: ${formatValue(condition.value, catalog.hourly?.fields[condition.field])} (${readableState(condition.state)})`).join('; ')
    : explanation.field === 'gap' ? readableState(explanation.reason || explanation.state)
      : explanation.observations ? explanation.observations.map(observation => `${catalog.patterns[observation.field]?.label || observation.field}: ${readableState(observation.state)}`).join('; ')
        : `${formatValue(explanation.value, catalog.fields[explanation.field])} (${readableState(explanation.reason || explanation.state)})`
  return <div className="sw-detail-backdrop" onMouseDown={event => { if (event.target === event.currentTarget) onClose() }}><aside className="sw-detail-drawer" role="dialog" aria-modal="true" aria-labelledby="sw-detail-title">
    <header><div><span>Daily screening snapshot</span><h2 id="sw-detail-title"><Link to={`/ticker/${encodeURIComponent(row.ticker)}`}>{row.ticker}</Link> <PatternWatchLink ticker={row.ticker} className="sw-detail-pattern-link" /></h2><p>{row.company_name || 'Company name unavailable'} / {row.session}</p></div><button type="button" className="sw-detail-close" aria-label="Close stock details" title="Close stock details" autoFocus onClick={onClose}><X size={18} /></button></header>
    <div className="sw-detail-body">
      {groups.map(group => <section key={group.title}><h3>{group.title}</h3><div className="sw-detail-grid">{group.facts.map(fact => <div key={fact.field}><span>{fact.label}</span><strong className={fact.tone}>{fact.value}</strong>{fact.missing && <small>{readableState(fact.missing)}</small>}</div>)}</div></section>)}
      {row.hourly && <section><h3>Hourly behavior</h3><p className="sw-detail-note">{generation.hourly_source ? hourlyContextTiming(generation.market_time, generation.hourly_source) : 'Hourly timing unavailable'}{hourlyStale ? ' / Stale' : ''}</p><div className="sw-detail-grid">{Object.entries(catalog.hourly?.fields || {}).map(([field, spec]) => <div key={field}><span>{spec.label}</span><strong className={field === 'close' ? '' : screeningValueClass('change', row.hourly!.values[field])}>{field === 'close' && row.hourly!.values[field] != null ? `$${formatValue(row.hourly!.values[field])}` : formatValue(row.hourly!.values[field], spec)}</strong>{row.hourly!.missing[field] && <small>{readableState(row.hourly!.missing[field])}</small>}</div>)}</div></section>}
      <section><h3>Setups and observations</h3><div className="sw-detail-grid"><div><span>Candle observations</span><strong>{patterns.length ? patterns.map(([id]) => catalog.patterns[id]?.label || id).join(', ') : 'None'}</strong></div><div><span>Daily gap</span><strong>{row.gap_summary?.representative ? `${formatValue(row.gap_summary.representative.values.direction)} / ${formatValue(row.gap_summary.representative.values.state)}` : row.gap_summary?.status === 'READY' ? 'No matching gap' : 'Unavailable'}</strong>{row.gap_summary?.representative && <small>{row.gap_summary.representative.values.formation_age} sessions old / {formatValue(row.gap_summary.representative.values.fill_fraction, { unit: 'fraction' })} filled</small>}</div>{gapEpisode && <><div><span>Gap zone</span><strong>${formatValue(gapEpisode.zone_lower)} to ${formatValue(gapEpisode.zone_upper)}</strong></div><div><span>Price vs gap</span><strong>{formatValue(gapEpisode.values.price_location)} / {formatValue(gapEpisode.values.distance_fraction, { unit: 'fraction' })} from edge</strong></div></>}</div>{gapLoading && <p className="sw-detail-note" role="status">Loading retained gap details...</p>}{gapError && <p className="sw-detail-note" role="alert">Gap details unavailable. <button type="button" onClick={retryGap}>Retry</button></p>}</section>
      <section><h3>Why this stock matched</h3>{row.explanations.length ? <ul className="sw-detail-reasons">{row.explanations.map(explanation => <li key={explanation.field}><strong>{explanation.field === 'gap' ? 'Daily gap' : explanation.field === 'hourly' ? 'Hourly context' : catalog.fields[explanation.field]?.label || 'Candle observations'}</strong><span>{explanationText(explanation)}</span></li>)}</ul> : <p className="sw-detail-note">Eligible instrument with a valid completed daily bar; no additional predicates were applied.</p>}<div className="sw-detail-grid"><div><span>Screen membership</span><strong>{row.new_status === 'NEW' ? 'New match' : row.new_status === 'NOT_NEW' ? 'Continuing match' : 'Comparison unavailable'}</strong><small>{newComparisonReason(row.new_reason)}</small></div><div><span>Comparison</span><strong>{comparison?.status === 'READY' ? `${comparison.current_session} vs ${comparison.previous_session}` : 'Unavailable'}</strong></div></div></section>
    </div>
  </aside></div>
}

const readableState = (value: string) => value.toLowerCase().replace(/_/g, ' ')

function FieldHelpButton({ field, scope = 'daily', spec }: { field: string; scope?: FieldHelpScope; spec?: FieldSpec }) {
  const [open, setOpen] = useState(false)
  const trigger = useRef<HTMLButtonElement>(null)
  const restoreFocus = useRef(false)
  const help = screeningFieldHelp(field, scope)
  useEffect(() => {
    if (!open && restoreFocus.current) {
      trigger.current?.focus()
      restoreFocus.current = false
    }
  }, [open])
  if (!help) return null
  function close() {
    restoreFocus.current = true
    setOpen(false)
  }
  return <>
    <button ref={trigger} type="button" className="sw-field-help" aria-label={`Explain ${help.title}`} title={help.purpose} aria-haspopup="dialog" onClick={() => setOpen(true)}><CircleHelp size={14} aria-hidden="true" /></button>
    {open && <Modal title={`About ${help.title}`} close={close}><div className="sw-help-content">
      <dl className="sw-help-purpose"><dt>Why track it?</dt><dd>{help.purpose}</dd></dl>
      <dl><dt>How to read it</dt><dd>{help.example || help.meaning}</dd></dl>
      <details className="sw-help-calculation"><summary>Calculation details</summary>
        <p>{help.meaning}</p>
        {help.formula && <dl><dt>Formula</dt><dd><code>{help.formula}</code></dd></dl>}
        <dl><dt>Interpretation and limits</dt><dd>{help.note}</dd></dl>
        {spec && <dl className="sw-help-facts"><div><dt>Timeframe</dt><dd>{scope === 'hourly' ? 'Completed regular-session hourly slots' : 'Completed daily sessions'}</dd></div><div><dt>Required history</dt><dd>{spec.warmup_sessions === 0 ? 'Dated instrument reference' : `${spec.warmup_sessions} valid ${scope === 'hourly' ? 'slots' : 'sessions'}`}</dd></div></dl>}
        {spec?.unit === 'fraction' && <p className="sw-help-note">Percentage inputs use percent units: enter 5 for 5%, not 0.05. Bounds are inclusive; an empty bound is unrestricted.</p>}
        <p className="sw-help-note">Unavailable is not zero. Missing history, identity issues or known corporate actions can prevent a value from being calculated. Price-based fields use retained unadjusted prices; they are not dividend-reinvested total returns.</p>
      </details>
    </div><footer><button type="button" onClick={close}>Close</button></footer></Modal>}
  </>
}

function HourlySummary({ hourly, predicate }: { hourly?: ScreeningRow['hourly']; predicate: ScreeningRequest['predicate'] }) {
  if (!hourly) return <span>Unavailable</span>
  const labels: Record<string, string> = { close: '1h close', change: '1h change', vs_ema20: '1h vs EMA20', ema20_change_3: '1h EMA20 / 3 bars' }
  const fields = predicate.hourly ? predicate.hourly.filters.map(filter => filter.field) : Object.keys(labels)
  return <dl className="sw-hourly-summary">{fields.map(field => <div key={field}><dt>{labels[field]}</dt><dd title={hourly.missing[field]} className={field === 'close' ? '' : screeningValueClass('change', hourly.values[field])}>{field === 'close' && hourly.values[field] != null ? `$${formatValue(hourly.values[field])}` : formatValue(hourly.values[field], { unit: 'fraction' })}</dd></div>)}</dl>
}

function HourlyContextDetails({ data, fields, loading, error, retry }: { data?: HourlyDetails; fields: Record<string, FieldSpec>; loading: boolean; error: boolean; retry: () => void }) {
  return <section className="sw-hourly-details" aria-label="Hourly context details"><h3>Hourly context (1h)</h3>
    {loading && <p role="status">Loading retained hourly context...</p>}
    {error && <p role="alert">Hourly details unavailable. <button type="button" onClick={retry}>Retry</button></p>}
    {data && <><p>Hourly: {hourlyTimestamp(data.source.market_time)} / {data.source.slot_minutes}-minute slot</p>
      <dl>{Object.entries(fields).map(([field, spec]) => <div key={field}><dt className="sw-field-heading"><span>{spec.label}</span><FieldHelpButton field={field} scope="hourly" spec={spec} /></dt><dd>{formatValue(data.values[field], spec)}{data.missing[field] && ` (${data.missing[field].replace(/_/g, ' ').toLowerCase()})`}</dd></div>)}</dl>
      <details><summary>Hourly sources</summary><dl><div><dt>Source publication</dt><dd>{data.source.source_publication_id || 'Unavailable'}</dd></div><div><dt>Source availability cutoff</dt><dd>{data.source.source_cutoff || 'Unavailable'}</dd></div><div><dt>Daily snapshot cutoff</dt><dd>{data.source.snapshot_cutoff}</dd></div><div><dt>Published latest bar</dt><dd>{data.lineage.selected_bar_id || 'Unavailable'}</dd></div><div><dt>Retained hourly slots</dt><dd>{data.lineage.bars.length}</dd></div><div><dt>Reconstructed from retained 30m</dt><dd>{Object.keys(data.lineage.reconstructed_from_30m).length} slots</dd></div></dl><ul>{Object.entries(data.lineage.reconstructed_from_30m).map(([identity, sources]) => <li key={identity}>{identity}: {sources.join(', ')}</li>)}</ul></details>
    </>}
  </section>
}

function GapEpisodeDetails({ data, loading, error, retry }: { data?: GapDetails; loading: boolean; error: boolean; retry: () => void }) {
  return <section className="sw-gap-details" aria-label="Daily gap episodes"><h3>Daily gap episodes</h3>
    {loading && <p role="status">Loading retained gap episodes...</p>}
    {error && <p role="alert">Gap details unavailable. <button type="button" onClick={retry}>Retry</button></p>}
    {data && <>{data.status === 'READY' && <p>{data.matching_episodes.length} matching / {data.episode_count} observed / {data.session}</p>}
      {data.status !== 'READY' ? <p>Gap coverage unavailable: {data.reason.replace(/_/g, ' ').toLowerCase()}</p> : !data.matching_episodes.length && <p>No matching gaps within 0-20 sessions</p>}
      <ul>{data.matching_episodes.map(episode => <li key={episode.episode_id}><h4>{episode.formation_session} / {formatValue(episode.values.direction)} / <span title="Current fill state; FAILED is not permanent invalidation">{formatValue(episode.values.state)}</span></h4><dl>
        <div><dt>Formation age</dt><dd>{episode.values.formation_age} trading sessions</dd></div>
        <div><dt>Opening gap filled</dt><dd>{formatValue(episode.values.fill_fraction, { unit: 'fraction' })}</dd></div>
        <div><dt>Fixed zone</dt><dd>${formatValue(episode.zone_lower)} to ${formatValue(episode.zone_upper)}</dd></div>
        <div><dt>Zone basis</dt><dd>{episode.zone_basis === 'FORMATION_RANGE_GAP' ? 'Formation range gap' : 'Open to previous close'}</dd></div>
        <div><dt>Price vs zone</dt><dd>{formatValue(episode.values.price_location)}</dd></div>
        <div><dt>Nearest zone edge</dt><dd>{episode.nearest_boundary.toLowerCase()} / ${formatValue(episode.boundary_price)} / {formatValue(episode.values.distance_fraction, { unit: 'fraction' })} away</dd></div>
        <div><dt>Opening price</dt><dd>${formatValue(episode.opening_price)}</dd></div>
        <div><dt>Fill target (previous close)</dt><dd>${formatValue(episode.fill_target)}</dd></div>
        <div><dt>First fill session</dt><dd>{episode.first_fill_session || 'Not filled'}</dd></div>
      </dl><details><summary>Episode sources</summary><dl><div><dt>Episode ID</dt><dd>{episode.episode_id}</dd></div><div><dt>Formation bar</dt><dd>{episode.formation_bar_id}</dd></div><div><dt>Previous bar</dt><dd>{episode.previous_bar_id}</dd></div><div><dt>Source cutoff</dt><dd>{data.source_cutoff}</dd></div></dl></details></li>)}</ul>
    </>}
  </section>
}