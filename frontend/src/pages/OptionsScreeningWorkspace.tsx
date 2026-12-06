import { useCallback, useEffect, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { useSearchParams } from 'react-router-dom'
import { AlertTriangle, ArrowDown, ArrowUp, CircleHelp, Download, RotateCcw, SlidersHorizontal, X } from 'lucide-react'
import { getOptionDiscoveryCatalog, queryEligibleChain } from '../services/api'
import { usePublishPageContext } from '../layout/pageContext'
import { Modal } from './ScreenLibrary'
import { OptionsScreenLibrary, OptionsChainResults } from './OptionsScreenLibrary.tsx'
import { independentScreenQuery, isScreenFieldKey, OPTION_FILTER_TABS, OPTION_RETIRED_FIELDS, SCREEN_EDIT_KEY, optionFilterPresets, optionRuleLabels, optionTemplates, presetActive, togglePreset, screenChangeLabels, screenTierLabel, serverScreenDefaults, serverScreenFields, serverScreenFor } from './optionsScreenLibrary'
import { FilterIntro, FilterRow, ScreenerFilterPanel } from './ScreenerFilterPanel'
import { footerState, visibleTabFields } from './screenerFilterModel'
import './StockScreeningPage.css'
import './OptionsScreenerPage.css'

const filterFields = (params: URLSearchParams) => Object.fromEntries([...params].filter(([key]) => key === 'type' || key === 'underlyer' || key.startsWith('range_') || isScreenFieldKey(key)))

export default function OptionsScreeningWorkspace() {
  const [params, setParams] = useSearchParams()
  const catalogQuery = useQuery({ queryKey: ['options', 'discovery-catalog'], queryFn: getOptionDiscoveryCatalog, staleTime: 60_000, retry: false })
  const catalog = catalogQuery.data
  const builtinScreen = serverScreenFor(params.get('builtin'), catalog)
  const screenFields = builtinScreen?.criteria ? serverScreenFields(builtinScreen) : null
  const screenDefaults: Record<string, string> = builtinScreen ? Object.fromEntries(Object.entries({ ...(builtinScreen.contract_type ? { type: builtinScreen.contract_type } : {}), ...serverScreenDefaults(builtinScreen, catalog) }).filter(([key]) => key !== SCREEN_EDIT_KEY)) : {}
  // Nov 10: the opened tab's purpose replaces the list of its rules above the results (the rules are in the fields).
  const template = optionTemplates(catalog).find(item => item.id === params.get('builtin'))
  const [filtersOpen, setFiltersOpen] = useState(false)
  const [mobile, setMobile] = useState(() => matchMedia('(max-width: 760px)').matches)
  const drawer = useRef<HTMLDialogElement>(null)
  const [search, setSearch] = useState('')
  const [filterTab, setFilterTab] = useState('expiry')
  const [draft, setDraft] = useState<Record<string, string>>(() => filterFields(params))
  const [applyOpen, setApplyOpen] = useState(false)
  const [applyIntent, setApplyIntent] = useState<'SAVE' | 'NEW' | 'QUICK'>('SAVE')
  const [namePrompted, setNamePrompted] = useState(false)
  // Dec 6 (user): the name typed for a new screen applied without saving (its tab shows it; Save uses it without asking).
  const [newName, setNewName] = useState('')
  const [total, setTotal] = useState<number | null>(null)
  const [exportRows, setExportRows] = useState<(() => void) | null>(null)
  const onExport = useCallback((run: (() => void) | null) => setExportRows(() => run), [])
  const isNew = !params.get('screen') && !!params.get('new')
  const [savedQuery, setSavedQuery] = useState<Record<string, string> | null>(null)
  const [help, setHelp] = useState<string | null>(null)
  const appliedFilters = JSON.stringify(filterFields(params))
  const sessionDate = params.get('session_date') || ''
  let applied: Record<string, string> = { view: 'chain' }
  let invalid = ''
  try { if (catalog) applied = independentScreenQuery(params, catalog) } catch (failure) { invalid = failure instanceof Error ? failure.message : 'Invalid screen' }
  const draftQuery = { ...Object.fromEntries(Object.entries(applied).filter(([key]) => key !== 'type' && key !== 'underlyer' && !key.startsWith('range_') && !isScreenFieldKey(key))), ...draft }
  let draftError = ''
  try { if (catalog) independentScreenQuery(new URLSearchParams(draftQuery), catalog) } catch (failure) { draftError = failure instanceof Error ? failure.message : 'Invalid filters' }
  // Nov 22: the names the chain covers, for the Underlying dropdown (one small read per session, cached 5 minutes).
  const underlyingsQuery = useQuery({ queryKey: ['options', 'eligible-chain', 'underlyings', sessionDate], queryFn: () => queryEligibleChain({ session_date: sessionDate || undefined, filters: [], sort: 'day_volume', descending: true, limit: 1, offset: 0 }), enabled: !!catalog?.contract_filters, staleTime: 300_000, retry: false })
  const underlyings = [...new Set([...(underlyingsQuery.data?.data?.requested_underlyers || []), ...(underlyingsQuery.data?.data?.coverage || []).map(row => row.underlying), ...(draft.underlyer ? [draft.underlyer] : [])])].sort()
  const draftDirty = JSON.stringify(Object.entries(draft).sort()) !== JSON.stringify(Object.entries(JSON.parse(appliedFilters)).sort())

  useEffect(() => { setDraft(JSON.parse(appliedFilters)) }, [appliedFilters])
  // Each New screen carries its own token (?new=<id>), so starting another one asks its name again.
  useEffect(() => { setNamePrompted(false); setNewName('') }, [params.get('new')])
  useEffect(() => {
    // Nov 10: a built-in tab opened before its fields were published carries none of them; fill them once.
    if (!builtinScreen?.criteria || params.get(SCREEN_EDIT_KEY) === '1') return
    const next = new URLSearchParams(window.location.search)
    for (const [key, value] of Object.entries(serverScreenDefaults(builtinScreen, catalog))) if (!next.has(key)) next.set(key, value)
    setParams(next, { replace: true })
  }, [builtinScreen, catalog, params, setParams])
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
  // Nov 13 (user): the Options Screener has no session picker; the header shows the latest stored session as a fixed date.
  usePublishPageContext({ eyebrow: 'Options', title: 'Options Screener', status: [{ label: 'Session', value: sessionDate || 'Latest stored' }] })
  function edit(key: string, value: string) { setDraft(previous => { const next = { ...previous }; if (value === '') delete next[key]; else next[key] = value; return next }) }
  function update(key: string, value: string) { const next = new URLSearchParams(window.location.search); if (value) next.set(key, value); else next.delete(key); next.delete('offset'); setParams(next) }
  function remove(field: string) {
    const next = new URLSearchParams(window.location.search)
    const keys = field === 'type' || field === 'underlyer' ? [field] : [`range_${field}_min`, `range_${field}_max`]
    keys.forEach(key => next.delete(key)); next.delete('offset'); setParams(next)
    setDraft(previous => { const result = { ...previous }; keys.forEach(key => delete result[key]); return result })
  }
  function clearField(key: string) { setDraft(previous => { const next = { ...previous }; delete next[`range_${key}_min`]; delete next[`range_${key}_max`]; return next }) }
  const fieldSet = (key: string) => draft[`range_${key}_min`] != null || draft[`range_${key}_max`] != null || Object.keys(draft).some(name => name.startsWith(`tier_${key}_`))
  // Dec 6 (user): the shared tabbed panel. Presets set a field in one click; Custom holds typed bounds; Apply applies.
  const optionLabel = (key: string) => key === 'type' ? 'Type' : key === 'underlyer' ? 'Underlying' : catalog?.contract_filters?.[key]?.label || key
  const isSet = (key: string) => key === 'type' ? !!draft.type : key === 'underlyer' ? !!draft.underlyer : fieldSet(key) || key === 'calendar_dte' && !!draft.exclude_calendar_dte
  const panelTabs = OPTION_FILTER_TABS.map(tab => ({ key: tab.key, label: tab.label, count: tab.fields.filter(isSet).length }))
  const shownFields = visibleTabFields(OPTION_FILTER_TABS, filterTab, search, optionLabel).filter(key => key === 'type' || key === 'underlyer' || !!catalog?.contract_filters?.[key])
  const activeCount = (draft.type ? 1 : 0) + (draft.underlyer ? 1 : 0) + Object.keys(catalog?.contract_filters || {}).filter(fieldSet).length
  const retiredInDraft = OPTION_RETIRED_FIELDS.filter(fieldSet)
  const ranked = catalog?.contract_filters?.iv_rank?.availability?.underlyings || []
  // Dec 6 (user): one footer rule for both screeners. What is applied is compared with the opened screen's own filters:
  // the saved screen, the built-in screen (its query plus the published defaults), or nothing (All options, a new screen).
  const definition = params.get('screen') ? savedQuery : isNew ? {} : template ? { ...template.query, ...screenDefaults } : {}
  const footer = footerState({ kind: params.get('screen') ? 'SAVED' : isNew ? 'NEW' : 'BUILTIN', draftChanged: draftDirty,
    appliedChanged: !invalid && !!definition && screenChangeLabels(applied, definition, catalog).length > 0, hasFilters: activeCount > 0 })
  function applyNow() {
    if (!catalog || draftError || invalid) return
    // Dec 6 (user): a new screen's first Apply asks for its name (it can still be applied without saving).
    if (isNew && !namePrompted) { setApplyIntent('NEW'); setApplyOpen(true); return }
    applyDraftNow()
  }
  function applyDraftNow() {
    if (!catalog || draftError || invalid) return
    try {
      const next = new URLSearchParams(independentScreenQuery(new URLSearchParams(draftQuery), catalog))
      for (const key of ['screen', 'builtin', 'new', 'session_date', 'cohort_id', 'snapshot_id']) if (params.has(key)) next.set(key, params.get(key)!)
      setParams(next)
      if (mobile) setFiltersOpen(false)
    } catch { /* draftError already names the problem */ }
  }
  function optionRow(key: string) {
    if (key === 'type') return <FilterRow key={key} field={key} label="Type" active={!!draft.type}
      badge={builtinScreen?.contract_type && draft.type === builtinScreen.contract_type ? <span className="os-builtin-tag">Built-in</span> : undefined}
      extra={<div className="os-segment" role="group" aria-label="Contract type">{([['', 'Calls + puts'], ['CALL', 'Calls'], ['PUT', 'Puts']] as const).map(([value, label]) => <button type="button" key={label} aria-pressed={(draft.type || '') === value} onClick={() => edit('type', value)}>{label}</button>)}</div>} />
    if (key === 'underlyer') return <FilterRow key={key} field={key} label="Underlying" active={!!draft.underlyer}
      extra={underlyings.length > 1
        ? <select aria-label="Underlying" value={draft.underlyer || ''} onChange={event => edit('underlyer', event.target.value)}><option value="">All tracked ({underlyings.length - (draft.underlyer && !underlyingsQuery.data?.data?.requested_underlyers?.includes(draft.underlyer) ? 1 : 0)})</option>{underlyings.map(name => <option key={name} value={name}>{name}</option>)}</select>
        : <input aria-label="Underlying" maxLength={15} placeholder="All tracked" value={draft.underlyer || ''} onChange={event => edit('underlyer', event.target.value.toUpperCase())} />} />
    const field = catalog!.contract_filters![key]
    const tiers = screenFields?.tiers[key]
    const builtin = !!screenFields && (screenFields.minimums.has(key) || screenFields.maximums.has(key) || !!tiers || key === 'calendar_dte' && screenFields.excludeDte)
    const unit = field.unit === 'fraction' ? '%' : field.unit
    const ivScoped = key === 'iv_rank' || key === 'iv_percentile'
    const disabled = !ivScoped ? undefined : !ranked.length ? 'Needs 252 sessions of IV history; no tracked underlying has it yet. It turns on by itself when the history is stored.'
      : draft.underlyer && !ranked.includes(draft.underlyer) ? `No IV history for ${draft.underlyer} yet (only ${ranked.join(', ')}).` : undefined
    return <FilterRow key={key} field={key} label={field.label} unit={unit} active={fieldSet(key) || builtin} disabled={disabled}
      badge={builtin ? <span className="os-builtin-tag" title={`Set by the built-in screen ${builtinScreen?.name}`}>Built-in</span> : undefined}
      help={<button type="button" className="sw-field-help" title={`${field.label} details`} aria-label={`${field.label} details`} onClick={() => setHelp(key)}><CircleHelp size={14} /></button>}
      note={ivScoped && ranked.length ? `Only ${ranked.join(', ')} carry a value; contracts of other underlyings are left out while this filter is set.` : undefined}
      presets={optionFilterPresets[key] || []} presetOn={preset => presetActive(draft, key, preset)} onPreset={preset => setDraft(previous => togglePreset(previous, key, preset))}
      range={{ id: `option-${key}-min`, min: draft[`range_${key}_min`] || '', max: draft[`range_${key}_max`] || '', integer: field.integer, placeholderMin: tiers ? 'Min (all tiers)' : 'Min',
        onMin: value => edit(`range_${key}_min`, value), onMax: value => edit(`range_${key}_max`, value) }}
      extra={<>{tiers && <><p className="os-builtin-note">Minimum by underlying tier</p><TierMinimums field={key} tiers={tiers} draft={draft} edit={edit} /></>}
        {key === 'calendar_dte' && (screenFields?.excludeDte || draft.exclude_calendar_dte) && <label className="os-builtin-extra">Exclude DTE<input aria-label="Exclude DTE" inputMode="numeric" maxLength={120} placeholder="e.g. 3, 4" value={draft.exclude_calendar_dte || ''} onChange={event => edit('exclude_calendar_dte', event.target.value)} /></label>}</>} />
  }
  const filters = <ScreenerFilterPanel tabs={panelTabs} activeTab={filterTab} onTab={setFilterTab} search={search} onSearch={setSearch} activeCount={activeCount}
    onClose={() => setFiltersOpen(false)} error={draftError || undefined}
    intro={<>
      <FilterIntro>
        <li><strong>Stored contracts, not live quotes.</strong> Each row is the newest retained snapshot of the contract for the session; prices are model marks.</li>
        <li><strong>Presets</strong> set a filter in one click; <strong>Custom</strong> takes your own bounds. Percent fields take percent (25 = 25%). Bounds are inclusive.</li>
        <li><strong>A missing value never matches.</strong> Contracts without IV (the solver rejected the price) or without a previous OI are left out by a bound on that field.</li>
        <li><strong>IV rank / percentile</strong> belong to the underlying (30-day at-the-money IV over 252 sessions){ranked.length ? `: ${ranked.join(', ')} for now` : ''}.</li>
        <li><strong>OI change</strong> compares with the previous close capture; a contract not in that capture has no change and never matches an OI change filter.</li>
        <li><strong>Spread %</strong> is ask minus bid over the midpoint of the retained quote.</li>
      </FilterIntro>
      {builtinScreen && screenFields && <div className="os-builtin-rules" aria-label="Built-in screen"><strong>{builtinScreen.name}</strong><p className="sw-hint">Every field marked Built-in is filled from this screen; change any of them to change what it returns.</p></div>}
      {retiredInDraft.length > 0 && <div className="sf-retired" role="note"><span>This screen uses filters no longer in the panel. They still apply:</span>
        {retiredInDraft.map(key => <button type="button" key={key} onClick={() => clearField(key)}><X size={12} />Remove {optionLabel(key)}</button>)}</div>}
      {screenFields?.caps && (!search || /limit|result/i.test(search)) && <div className="sw-field" data-active><strong>Result limits</strong><div className="os-tier-grid"><label>Per underlying<input aria-label="Limit per underlying" inputMode="numeric" maxLength={3} placeholder="No limit" value={draft.cap_per_underlying || ''} onChange={event => edit('cap_per_underlying', event.target.value)} /></label><label>In all<input aria-label="Limit in all" inputMode="numeric" maxLength={3} placeholder="No limit" value={draft.cap_total || ''} onChange={event => edit('cap_total', event.target.value)} /></label></div></div>}
    </>}
    footer={{ onApply: applyNow, applyDisabled: !catalog || !!draftError || !!invalid, applyState: footer.apply,
      onSave: () => { if (mobile) setFiltersOpen(false); setApplyIntent(isNew && newName ? 'QUICK' : 'SAVE'); setApplyOpen(true) }, saveDisabled: !catalog || !!draftError || !!invalid,
      saveLabel: footer.save, saveTitle: params.get('screen') ? 'Update the saved screen or save a copy' : isNew ? 'Name and save this new screen' : 'Built-in screens are not changed; save these filters as your own screen',
      onReset: footer.reset ? () => setDraft(filterFields(new URLSearchParams(definition || {}))) : undefined, resetLabel: "Back to the opened screen's filters", onClear: footer.clear ? () => setDraft({}) : undefined }}>
    {catalog && shownFields.map(optionRow)}
    {catalog && !shownFields.length && <p className="sf-note sw-search">No matching filters</p>}
  </ScreenerFilterPanel>
  return <div className="screening-workspace options-screening-workspace">
    <OptionsScreenLibrary catalog={catalog} params={params} setParams={setParams} draftQuery={draftQuery} draftDirty={draftDirty} applyOpen={applyOpen} applyIntent={applyIntent} onApplyClose={() => setApplyOpen(false)} onApplyOnly={name => { setNewName(name); setNamePrompted(true); setApplyOpen(false); applyDraftNow() }} newName={newName} onLoaded={next => { setDraft(filterFields(next)); setSearch('') }} onActiveQuery={setSavedQuery} onNew={() => { setDraft({}); setFiltersOpen(true) }}
      filterControl={<button type="button" className="sw-icon" title={filtersOpen ? 'Hide filters' : 'Show filters'} aria-label="Toggle filters" aria-expanded={filtersOpen} onClick={() => setFiltersOpen(value => !value)}><SlidersHorizontal size={16} /></button>}
      tools={<button type="button" className="sw-icon" title="Export displayed contracts (CSV)" aria-label="Export displayed contracts" disabled={!exportRows} onClick={() => exportRows?.()}><Download size={16} /></button>} />
    {catalogQuery.isError && <p className="sw-warning" role="alert"><AlertTriangle size={16} />Contract screening catalog unavailable.</p>}
    <div className={`sw-layout ${filtersOpen && !mobile ? 'sw-with-rail' : ''}`}>
      {mobile ? <dialog ref={drawer} className="sw-drawer" aria-label="Screening filters" onCancel={() => setFiltersOpen(false)} onClose={() => setFiltersOpen(false)} onKeyDown={event => { if (event.key === 'Escape') { event.preventDefault(); event.stopPropagation(); drawer.current?.close(); setFiltersOpen(false) } }}>{filters}</dialog> : filtersOpen && <aside className="sw-rail" aria-label="Screening filters">{filters}</aside>}
      <main className="sw-results" id="os-result-panel" aria-label="Screening results">
        <div className="sw-results-bar"><div>{sessionDate && <button type="button" className="sw-icon" title="Latest stored options" aria-label="Latest stored options" onClick={() => update('session_date', '')}><RotateCcw size={15} /></button>}<strong>{total == null ? '...' : total.toLocaleString('en-US')} matches</strong></div><div className="sw-sort"><label>Sort<select aria-label="Sort results" value={params.get('sort') || 'day_volume'} onChange={event => update('sort', event.target.value)}>{Object.entries(catalog?.contract_filters || {}).map(([key, field]) => <option key={key} value={key}>{field.label}</option>)}</select></label><button type="button" className="sw-icon" title={params.get('descending') === '0' ? 'Ascending order' : 'Descending order'} aria-label="Reverse sort order" onClick={() => update('descending', params.get('descending') === '0' ? '1' : '0')}>{params.get('descending') === '0' ? <ArrowUp size={15} /> : <ArrowDown size={15} />}</button></div></div>
        {/* Dec 6 (user): like the Stocks Screener - the applied conditions of any screen (built-in or saved) as chips. */}
        <div className="sw-chips" aria-label="Applied filters">{catalog && !invalid && optionRuleLabels(applied, catalog).filter(label => label !== 'All eligible retained contracts').map(label => {
          const field = Object.keys(catalog.contract_filters || {}).find(key => label.startsWith(`${catalog.contract_filters![key].label}:`)) || (label.startsWith('Underlying:') ? 'underlyer' : label === 'Calls' || label === 'Puts' ? 'type' : '')
          return field ? <span key={label}>{label}<button type="button" aria-label={`Remove ${catalog.contract_filters?.[field]?.label || field} filter`} onClick={() => remove(field)}><X size={12} /></button></span> : <small key={label}>{label}</small>
        })}{draftDirty && <small className="sw-draft-status">Unapplied changes</small>}</div>
        {!invalid && <OptionsChainResults catalog={catalog} params={params} setParams={setParams} sessionDate={sessionDate || undefined} resultsOnly onTotal={setTotal} onExport={onExport} />}
      </main>
    </div>
    {help && catalog?.contract_filters?.[help] && <Modal title={`${catalog.contract_filters[help].label} details`} close={() => setHelp(null)}><div className="sw-help-content"><dl><dt>Units</dt><dd>{catalog.contract_filters[help].unit === 'fraction' ? 'Percent; enter 25 for 25%' : catalog.contract_filters[help].unit}</dd><dt>Matching</dt><dd>Inclusive minimum and maximum on the same stored contract. Missing values do not match a numeric bound.</dd><dt>Source</dt><dd>Retained model-eligible contract snapshot, not an executable quote or alert signal.</dd></dl>{help === 'volume_open_interest_ratio' && <p>Volume divided by snapshot open interest. Zero or missing OI is unavailable. The ratio does not identify opening activity or buyer/seller direction.</p>}{help === 'absolute_delta' && <p>Absolute model delta, not a calibrated probability of profit.</p>}</div></Modal>}
  </div>
}

/** Nov 10: a minimum that differs by underlying tier (Unusual-activity Volume and Day premium), one box per tier. */
function TierMinimums({ field, tiers, draft, edit }: { field: string; tiers: string[]; draft: Record<string, string>; edit: (key: string, value: string) => void }) {
  return <div className="os-tier-grid" aria-label={`${field} minimum by tier`}>{tiers.map(tier => <label key={tier}>{screenTierLabel(tier)}<input aria-label={`${field} minimum for ${screenTierLabel(tier)}`} inputMode="decimal" maxLength={16} placeholder="0" value={draft[`tier_${field}_${tier}`] || ''} onChange={event => edit(`tier_${field}_${tier}`, event.target.value)} /></label>)}</div>
}
