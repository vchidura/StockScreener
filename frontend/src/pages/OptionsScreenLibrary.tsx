import { useEffect, useRef, useState, type ReactNode, type KeyboardEvent } from 'react'
import { Link, type SetURLSearchParams } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { ArrowDown, ArrowLeft, ArrowRight, ArrowUp, Copy, Download, Eye, FolderOpen, Pencil, Plus, Save, Search, Trash2, Upload, RotateCcw, Check, ChevronDown, X } from 'lucide-react'
import { formatCompactNumber, missingLabel, missingTitle, nameTaken, nameTakenMessage } from './screenerFilterModel'
import { ColumnPicker } from '../layout/PageChrome'
import { optionsDataTierLabel, queryEligibleChain, type EligibleChainRow, type EligibleChainRequest, type OptionDiscoveryCatalog } from '../services/api'
import { Modal } from './ScreenLibrary'
import { useTabFit } from './useTabFit'
import { TabMeasure } from './TabMeasure'
import { builtinScreenRuleLabels, chainFilterRanges, serverScreenOverrides, columnsForView, independentScreenQuery, makeOptionsScreen, optionColumnPresets, optionContractDetailSections, optionRuleLabels, optionTemplates, optionsChainCsv, OPTIONS_LIBRARY_KEY, serverScreenFor, readOptionsLibrary, screenQuery, visibleOptionsColumns, writeOptionsLibrary, type OptionsLibrary, type OptionsScreen, type OptionsView } from './optionsScreenLibrary'
import { optionAlertMoney, optionAlertPercent, optionAlertTime, optionFlowPath } from './optionsAlertPresentation'
import { SinceOpenLabel } from './optionsSinceOpen'
import './StockScreeningPage.css'

type ControlsProps = { catalog?: OptionDiscoveryCatalog; params: URLSearchParams; setParams: SetURLSearchParams }
const readable = (value: string) => value.replace(/_/g, ' ')
const timestamp = (value: string) => new Date(value).toLocaleString('en-US', { timeZone: 'America/New_York', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' })
function download(content: string, name: string, type: string) {
  const url = URL.createObjectURL(new Blob([content], { type }))
  const anchor = document.createElement('a')
  anchor.href = url
  anchor.download = name
  anchor.click()
  URL.revokeObjectURL(url)
}

function eligibleChainUnavailableReason(reason: string | null | undefined) {
  if (reason === 'EQUITY_ONLY_COHORT') return 'The selected realtime cohort contains no option underlyings.'
  if (reason === 'NO_ACTIVE_POLICY_ELIGIBLE_CHAIN') return 'No complete active-policy option matrix was retained for this cohort.'
  if (reason === 'ACTIVE_COHORT_UNAVAILABLE') return 'The selected realtime cohort is unavailable.'
  return readable(reason || 'NO_ELIGIBLE_CHAIN')
}

type LibraryProps = ControlsProps & {
  filterControl?: ReactNode
  tools?: ReactNode
  draftQuery?: Record<string, string>
  draftDirty?: boolean
  applyOpen?: boolean
  onApplyClose?: () => void
  onLoaded?: (next: URLSearchParams) => void
  onActiveQuery?: (query: Record<string, string> | null) => void
  onNew?: () => void
  applyIntent?: 'SAVE' | 'NEW' | 'QUICK'
  onApplyOnly?: (name: string) => void
  newName?: string
}

export function OptionsScreenLibrary({ catalog, params, setParams, filterControl, tools, draftQuery, draftDirty = false, applyOpen = false, onApplyClose, onLoaded, onNew, applyIntent = 'SAVE', onApplyOnly, onActiveQuery, newName = '' }: LibraryProps) {
  const [library, setLibrary] = useState<OptionsLibrary>({ schema_version: 1, screens: [] })
  const [writable, setWritable] = useState(false)
  const [error, setError] = useState('')
  const [open, setOpen] = useState(false)
  const [search, setSearch] = useState('')
  const [collection, setCollection] = useState('BUILTIN')
  const [preview, setPreview] = useState('builtin:all')
  const [applyMode, setApplyMode] = useState<'SAVE_NEW' | 'UPDATE' | 'NEW'>('SAVE_NEW')
  const [applyName, setApplyName] = useState('')
  const fileInput = useRef<HTMLInputElement>(null)
  const newScreenAfterLoad = useRef(false)
  const closeAfterLoad = useRef<string | null>(null)
  const [naming, setNaming] = useState<{ action: 'SAVE' | 'UPDATE' | 'RENAME' | 'COPY'; screen?: OptionsScreen } | null>(null)
  const [name, setName] = useState('')
  const [deleting, setDeleting] = useState<OptionsScreen | null>(null)
  const [pending, setPending] = useState<Record<string, string> | null>(null)
  const [afterSave, setAfterSave] = useState<Record<string, string> | null>(null)
  const [baseline, setBaseline] = useState(() => {
    try { return catalog ? JSON.stringify(independentScreenQuery(params, catalog)) : '{"view":"chain"}' } catch { return '{}' }
  })
  const active = library.screens.find(item => item.id === params.get('screen'))
  // Dec 6 (user): "New screen" opens its own unsaved tab (?new=1); the other tabs keep what they had.
  const isNew = !active && !!params.get('new')
  const view: OptionsView = 'chain'
  const columns = columnsForView(view)
  const visible = visibleOptionsColumns(view, params.get('columns')).map(column => column.key)
  const presets = optionColumnPresets(view)
  const selectedPreset = Object.entries(presets).find(([, keys]) => columns.every(column => visible.includes(column.key) === keys.includes(column.key)))?.[0] || ''
  let query: Record<string, string> = {}
  let queryError = ''
  try { if (catalog) query = independentScreenQuery(params, catalog) } catch (failure) { queryError = failure instanceof Error ? failure.message : 'Invalid filters' }
  const identity = JSON.stringify(query)
  const dirty = !queryError && (draftDirty || identity !== (active ? JSON.stringify(active.query) : baseline || identity))
  const activeKey = active ? `saved:${active.id}` : isNew ? 'new' : params.get('builtin') && params.get('builtin') !== 'all' ? `builtin:${params.get('builtin')}` : null
  // Built-in screens take temporary changes and are never saved over: leaving one never asks.
  const guarded = dirty && (!!active || isNew)
  const choices = [
    ...optionTemplates(catalog).map(item => ({ ...item, key: `builtin:${item.id}`, kind: 'BUILTIN', saved: undefined as OptionsScreen | undefined })),
    ...library.screens.map(item => {
      let unavailable: string | undefined
      try { if (catalog) independentScreenQuery(new URLSearchParams(item.query), catalog) } catch (failure) { unavailable = failure instanceof Error ? failure.message : 'Unsupported screen' }
      return { ...item, key: `saved:${item.id}`, kind: 'SAVED', summary: 'Saved contract filters and columns.', unavailable, saved: item }
    }),
  ]
  const visibleChoices = choices.filter(item => item.kind === collection && `${item.name} ${item.summary}`.toLowerCase().includes(search.toLowerCase()))
  const selectedChoice = visibleChoices.find(item => item.key === preview)
  const tabKeys = [...new Set([...(library.tabs || []), ...(activeKey ? [activeKey] : [])])]
  const tabs = tabKeys.map(key => choices.find(item => item.key === key)).filter((item): item is typeof choices[number] => !!item && !item.unavailable && item.id !== 'all')
  const tabStrip = useRef<HTMLElement | null>(null)
  const shown = tabs.slice(0, useTabFit(tabStrip, tabs.map(item => item.name), 3, tabs.findIndex(item => item.key === activeKey)))
  const currentTab = tabs.find(item => item.key === activeKey)
  if (currentTab && !shown.includes(currentTab)) shown[shown.length - 1] = currentTab
  const overflow = tabs.filter(item => !shown.includes(item))

  useEffect(() => {
    if (!catalog) return
    const hydrate = () => {
      try { setLibrary(readOptionsLibrary(localStorage, catalog)); setWritable(true); setError('') }
      catch (failure) { setWritable(false); setError(`Library unavailable: ${failure instanceof Error ? failure.message : 'storage error'}. Stored definitions were preserved.`) }
    }
    hydrate()
    const changed = (event: StorageEvent) => { if (event.key === OPTIONS_LIBRARY_KEY) hydrate() }
    window.addEventListener('storage', changed)
    return () => window.removeEventListener('storage', changed)
  }, [catalog])
  // Dec 6 (user): the page compares what is applied with the opened saved screen's own filters (footer state).
  useEffect(() => { onActiveQuery?.(active ? active.query : null) }, [active])
  useEffect(() => {
    if (!guarded) return
    const beforeUnload = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = '' }
    window.addEventListener('beforeunload', beforeUnload)
    return () => window.removeEventListener('beforeunload', beforeUnload)
  }, [guarded])
  // Dec 6: Apply applies from the panel; this dialog is its Save (update the opened saved screen or save a new one) and,
  // for a new screen's first Apply, its name.
  useEffect(() => {
    if (!applyOpen) return
    // Dec 6 (user): a new screen already named at its first Apply saves under that name without asking (QUICK); the
    // dialog opens only when that name is now taken.
    if (applyIntent === 'QUICK' && newName && !nameTaken(newName, library.screens)) { applyDraft(newName, 'SAVE_NEW'); return }
    setApplyMode(applyIntent === 'NEW' ? 'NEW' : active ? 'UPDATE' : 'SAVE_NEW')
    setApplyName(active ? `${active.name.slice(0, 73)} (copy)` : isNew ? newName : `My ${(choices.find(item => item.key === activeKey)?.name || 'All options').slice(0, 76)}`)
  }, [applyOpen])
  const applyNameTaken = applyMode !== 'UPDATE' && nameTaken(applyName, library.screens)
  const namingTaken = !!naming && naming.action !== 'UPDATE' && nameTaken(name, library.screens, naming.action === 'RENAME' ? naming.screen?.id : undefined)

  function commit(transform: (latest: OptionsLibrary) => OptionsLibrary) {
    if (!catalog || !writable) return false
    try {
      const next = transform(readOptionsLibrary(localStorage, catalog))
      writeOptionsLibrary(localStorage, next, catalog)
      setLibrary(next); setError('')
      return true
    } catch (failure) { setError(`Not saved: ${failure instanceof Error ? failure.message : 'storage failed'}`); return false }
  }
  function load(next: Record<string, string>) {
    if (!catalog) return
    try { independentScreenQuery(new URLSearchParams(next), catalog) } catch (failure) { setError(failure instanceof Error ? failure.message : 'Unsupported screen'); return }
    const nextParams = new URLSearchParams(next)
    const currentParams = new URLSearchParams(window.location.search)
    for (const key of ['session_date', 'cohort_id', 'snapshot_id']) {
      const value = currentParams.get(key)
      if (value) nextParams.set(key, value)
    }
    setBaseline(JSON.stringify(screenQuery(nextParams, catalog)))
    const key = next.screen ? `saved:${next.screen}` : next.builtin && next.builtin !== 'all' ? `builtin:${next.builtin}` : null
    if (closeAfterLoad.current && writable) {
      const closing = closeAfterLoad.current
      if (!commit(latest => ({ ...latest, tabs: (latest.tabs || []).filter(tab => tab !== closing) }))) return
      closeAfterLoad.current = null
    }
    if (key && writable && !commit(latest => ({ ...latest, tabs: [...new Set([...(latest.tabs || []), key])] }))) return
    setParams(nextParams); setOpen(false); setPending(null); onLoaded?.(nextParams)
    if (newScreenAfterLoad.current) { newScreenAfterLoad.current = false; onNew?.() }
  }
  function select(next: Record<string, string>) { if (guarded) setPending(next); else load(next) }
  function startNaming(action: 'SAVE' | 'UPDATE' | 'RENAME' | 'COPY', screen?: OptionsScreen) {
    setName(action === 'COPY' ? `${screen?.name.slice(0, 73)} (copy)` : screen?.name || '')
    setNaming({ action, screen })
  }
  function save() {
    if (!naming || !catalog) return
    if (namingTaken) { setError(nameTakenMessage(name)); return }
    try {
      const original = naming.screen
      const saved = makeOptionsScreen(name, naming.action === 'RENAME' || naming.action === 'COPY' ? original!.query : independentScreenQuery(new URLSearchParams(draftQuery || Object.fromEntries(new URLSearchParams(window.location.search))), catalog), catalog,
        naming.action === 'UPDATE' || naming.action === 'RENAME' ? original : undefined)
      if (!commit(latest => ({ ...latest, screens: [...latest.screens.filter(item => item.id !== saved.id), saved] }))) return
      if (afterSave) { load(afterSave); setAfterSave(null) }
      else if (naming.action === 'SAVE' || naming.action === 'UPDATE') {
        const next = new URLSearchParams({ ...saved.query, screen: saved.id })
        const currentParams = new URLSearchParams(window.location.search)
        for (const key of ['session_date', 'cohort_id', 'snapshot_id']) {
          const value = currentParams.get(key)
          if (value) next.set(key, value)
        }
        setParams(next)
        onLoaded?.(next)
      }
      setNaming(null)
    } catch (failure) { setError(failure instanceof Error ? failure.message : 'Save failed') }
  }
  async function importFile(file?: File) {
    if (!file || !catalog) return
    try {
      if (file.size > 250_000) throw new Error('Import exceeds size limit')
      const raw = await file.text()
      const imported = readOptionsLibrary({ getItem: () => raw }, catalog)
      // Dec 6 (user): names stay unique; an imported name already in use gets a number.
      const taken = [...library.screens]
      const copies = imported.screens.map(item => {
        let screenName = item.name, number = 2
        while (nameTaken(screenName, taken)) screenName = `${item.name.slice(0, 74)} (${number++})`
        const copy = makeOptionsScreen(screenName, item.query, catalog)
        taken.push(copy)
        return copy
      })
      commit(latest => ({ ...latest, screens: [...latest.screens, ...copies] }))
    } catch (failure) { setError(failure instanceof Error ? failure.message : 'Import failed') }
  }
  function openPicker() { setCollection(active ? 'SAVED' : 'BUILTIN'); setPreview(activeKey || 'builtin:all'); setSearch(''); setOpen(true) }
  function openChoice(choice: typeof choices[number]) { if (!choice.unavailable) select({ ...choice.query, ...(choice.saved ? { screen: choice.id } : { builtin: choice.id }) }) }
  function closeTab(key: string) {
    if (key === activeKey && guarded) { closeAfterLoad.current = key; setPending({ view: 'chain' }); return }
    if (commit(latest => ({ ...latest, tabs: (latest.tabs || []).filter(item => item !== key) })) && key === activeKey) load({ view: 'chain' })
  }
  function tabKey(event: KeyboardEvent<HTMLButtonElement>) {
    const elements = Array.from(event.currentTarget.closest('[role=tablist]')!.querySelectorAll<HTMLButtonElement>('[role=tab]'))
    const index = elements.indexOf(event.currentTarget)
    const next = event.key === 'Home' ? 0 : event.key === 'End' ? elements.length - 1 : event.key === 'ArrowRight' ? (index + 1) % elements.length : event.key === 'ArrowLeft' ? (index + elements.length - 1) % elements.length : null
    if (next !== null) { event.preventDefault(); elements[next].focus(); elements[next].click() }
  }
  function applyDraft(nameOverride?: string, modeOverride?: typeof applyMode) {
    if (!catalog || !draftQuery) return
    const mode = modeOverride || applyMode
    const screenName = nameOverride ?? applyName
    if (mode !== 'UPDATE' && nameTaken(screenName, library.screens)) { setError(nameTakenMessage(screenName)); return }
    try {
      const validated = independentScreenQuery(new URLSearchParams(draftQuery), catalog)
      const next = new URLSearchParams(validated)
      for (const key of ['session_date', 'cohort_id', 'snapshot_id']) if (params.has(key)) next.set(key, params.get(key)!)
      const saved = makeOptionsScreen(mode === 'UPDATE' ? active!.name : screenName, validated, catalog, mode === 'UPDATE' ? active : undefined)
      if (!commit(latest => ({ ...latest, screens: [...latest.screens.filter(item => item.id !== saved.id), saved], tabs: [...new Set([...(latest.tabs || []), `saved:${saved.id}`])] }))) return
      next.set('screen', saved.id)
      setParams(next); onApplyClose?.(); onLoaded?.(next)
    } catch (failure) { setError(failure instanceof Error ? failure.message : 'Invalid draft') }
  }
  const selectedName = active?.name || (isNew ? newName || 'New screen' : choices.find(item => item.key === activeKey)?.name || 'All options')
  return <>
    <section className="sw-toolbar" aria-label="Screen controls"><div className="sw-screen-navigation">{filterControl}
      <button type="button" className="sw-screen-picker" aria-label="Choose screener" title={selectedName} aria-haspopup="dialog" aria-expanded={open} onClick={openPicker} disabled={!catalog}><FolderOpen size={18} /><span>Screen library</span><ChevronDown size={14} /></button>
      <div className="sw-screen-tabs"><nav ref={tabStrip} className="sw-desktop-pins" role="tablist" aria-label="Open screeners"><TabMeasure names={tabs.map(item => item.name)} />
        <button type="button" role="tab" aria-selected={!activeKey} tabIndex={!activeKey ? 0 : -1} onKeyDown={tabKey} onClick={() => select({ view: 'chain' })}>All options{!activeKey && dirty ? ' *' : ''}</button>
        {shown.map(item => <span key={item.key} data-fit-tab><button type="button" role="tab" className="sw-pin-name" aria-selected={activeKey === item.key} tabIndex={activeKey === item.key ? 0 : -1} onKeyDown={tabKey} title={item.name} onClick={() => openChoice(item)}>{item.name}{activeKey === item.key && dirty ? ' *' : ''}</button><button type="button" className="sw-unpin" aria-label={`Close ${item.name} tab`} title={`Close ${item.name} tab`} onClick={() => closeTab(item.key)}><X size={12} /></button></span>)}
        {isNew && <span><button type="button" role="tab" className="sw-pin-name sw-tab-new" aria-selected tabIndex={0} onKeyDown={tabKey} title={`${newName || 'New screen'} (not saved yet)`}>{newName || 'New screen'}{dirty ? ' *' : ''}</button><button type="button" className="sw-unpin" aria-label="Close New screen tab" title="Close New screen tab" onClick={() => select({ view: 'chain' })}><X size={12} /></button></span>}
        {!!overflow.length && <select aria-label="More open screeners" value="" onChange={event => { const choice = choices.find(item => item.key === event.target.value); if (choice) openChoice(choice) }}><option value="">More ({overflow.length})</option>{overflow.map(item => <option key={item.key} value={item.key}>{item.name}</option>)}</select>}
      </nav><div className="sw-mobile-picker"><select aria-label="Open screeners" value={activeKey || ''} onChange={event => { if (event.target.value === 'new') return; const choice = choices.find(item => item.key === event.target.value); if (choice) openChoice(choice); else select({ view: 'chain' }) }}>{isNew && <option value="new">{newName || 'New screen'}</option>}<option value="">All options</option>{tabs.map(item => <option key={item.key} value={item.key}>{item.name}</option>)}</select>{activeKey && <button type="button" className="sw-icon" aria-label="Close active screener tab" title="Close active tab" onClick={() => isNew ? select({ view: 'chain' }) : closeTab(activeKey)}><X size={15} /></button>}<button type="button" className="sw-icon" aria-label="Choose another screener" title="Choose screener" onClick={openPicker}><Plus size={16} /></button></div></div>
      </div><div className="sw-tools"><label title="Display layout only"><select aria-label="Column preset" value={selectedPreset} onChange={event => { const next = new URLSearchParams(window.location.search); next.set('columns', presets[event.target.value].join(',')); setParams(next) }}>
        <option value="" disabled>Custom columns</option>{Object.keys(presets).map(key => <option key={key}>{key}</option>)}
      </select></label>
      <ColumnPicker columns={columns} hidden={new Set(columns.filter(column => !visible.includes(column.key)).map(column => column.key))}
        onToggle={key => { const next = new URLSearchParams(window.location.search); const current = visibleOptionsColumns(view, next.get('columns')).map(column => column.key); next.set('columns', columns.filter(column => column.locked || (column.key === key ? !current.includes(key) : current.includes(column.key))).map(column => column.key).join(',')); setParams(next) }}
        onShowAll={() => { const next = new URLSearchParams(window.location.search); next.set('columns', columns.map(column => column.key).join(',')); setParams(next) }} onReset={() => { const next = new URLSearchParams(window.location.search); next.delete('columns'); setParams(next) }} />
     {tools}</div></section>
    {(error || queryError) && <div className="screener-state is-warning" role="alert">{error || queryError}</div>}
    {open && <Modal title="Screen library" close={() => setOpen(false)} wide>
      <div className="sw-library-toolbar"><label className="sw-library-search"><Search size={16} /><input aria-label="Search screens" type="search" placeholder="Find a screener" value={search} onChange={event => setSearch(event.target.value)} /></label><button type="button" className="sw-icon" title="Import copies" aria-label="Import definitions" disabled={!writable} onClick={() => fileInput.current?.click()}><Upload size={16} /></button><button type="button" className="sw-icon" title="Export library definitions" aria-label="Export library definitions" disabled={!library.screens.length} onClick={() => download(JSON.stringify(library, null, 2), 'options-screen-library.json', 'application/json')}><Download size={16} /></button><input ref={fileInput} type="file" accept="application/json,.json" hidden onChange={event => { void importFile(event.target.files?.[0]); event.target.value = '' }} /></div>
      <div className="sw-library-modes" role="group" aria-label="Screen collection">{[['BUILTIN', 'Built-in screens'], ['SAVED', 'My saved screens']].map(([key, label]) => <button type="button" key={key} aria-pressed={collection === key} onClick={() => { setCollection(key); setPreview('') }}>{label}</button>)}</div>
      {error && <p role="alert" className="sw-error">{error}</p>}
      <div className="sw-library-browser"><div className="sw-choice-list" aria-label="Screen choices">{visibleChoices.map(item => <button type="button" key={item.key} className="sw-choice" aria-pressed={preview === item.key} aria-label={`Preview ${item.name}`} onClick={() => setPreview(item.key)}><span><strong>{item.name}</strong><small>{item.kind === 'SAVED' ? 'Saved' : 'Recipe'} / Options{item.unavailable ? ' / unavailable' : ''}</small></span>{tabKeys.includes(item.key) && <Check size={14} aria-label="Open tab" />}</button>)}{!visibleChoices.length && <p className="sw-library-empty">No matching screeners</p>}</div>
      <section className="sw-choice-detail" aria-label="Selected screener">{selectedChoice ? <><div className="sw-choice-title"><span className="sw-choice-kind">{selectedChoice.kind === 'SAVED' ? 'Your screen' : 'Built-in'}</span><h3>{selectedChoice.name}</h3><p>{selectedChoice.summary}</p></div>{selectedChoice.unavailable && <p className="sw-warning">{selectedChoice.unavailable}</p>}<ul className="sw-rule-list">{!selectedChoice.unavailable && catalog && ('serverScreen' in selectedChoice && selectedChoice.serverScreen
        ? builtinScreenRuleLabels(selectedChoice.serverScreen)
        : optionRuleLabels(selectedChoice.query, catalog)).map(label => <li key={label}>{label}</li>)}</ul><dl className="sw-screen-facts"><div><dt>Sort</dt><dd>{catalog?.contract_filters?.[selectedChoice.query.sort || 'day_volume']?.label || 'Volume'} / {selectedChoice.query.descending === '0' ? 'ascending' : 'descending'}</dd></div><div><dt>Source</dt><dd>Retained contract facts / selected options session</dd></div></dl>
      {selectedChoice.saved && <div className="sw-row-tools" aria-label="Manage selected screen"><button type="button" className="sw-icon" title="Rename screen" aria-label="Rename selected screen" onClick={() => startNaming('RENAME', selectedChoice.saved)}><Pencil size={15} /></button><button type="button" className="sw-icon" title="Duplicate screen" aria-label="Duplicate selected screen" onClick={() => startNaming('COPY', selectedChoice.saved)}><Copy size={15} /></button><button type="button" className="sw-icon" title="Export definition" aria-label="Export selected screen" onClick={() => download(JSON.stringify({ schema_version: 1, screens: [selectedChoice.saved] }, null, 2), 'options-screen.json', 'application/json')}><Download size={15} /></button><button type="button" className="sw-icon" title="Delete local definition" aria-label="Delete selected screen" onClick={() => setDeleting(selectedChoice.saved!)}><Trash2 size={15} /></button></div>}</> : <p className="sw-library-empty">Select a screener</p>}</section></div>
      <footer className="sw-library-footer"><small>Browser-local / {window.location.host}</small>{collection === 'SAVED' && <button type="button" disabled={!catalog || !writable} onClick={() => { newScreenAfterLoad.current = true; select({ view: 'chain', new: String(Date.now()) }) }}><Plus size={15} />New screen</button>}<button type="button" className="sw-primary" disabled={!selectedChoice || !!selectedChoice.unavailable} onClick={() => selectedChoice && openChoice(selectedChoice)}><FolderOpen size={15} />{selectedChoice && tabKeys.includes(selectedChoice.key) ? 'Go to tab' : 'Open tab'}</button></footer>
    </Modal>}
    {applyOpen && !(applyIntent === 'QUICK' && newName && !nameTaken(newName, library.screens)) && <Modal title={applyMode === 'NEW' ? 'Name this screen' : 'Save screen'} close={() => onApplyClose?.()}><form onSubmit={event => { event.preventDefault(); applyDraft() }}>
      {active ? <fieldset className="sw-apply-options"><legend>{active.name}</legend><label><input type="radio" name="apply-action" checked={applyMode === 'UPDATE'} disabled={!writable} onChange={() => setApplyMode('UPDATE')} />Update this saved screen</label><label><input type="radio" name="apply-action" checked={applyMode === 'SAVE_NEW'} disabled={!writable} onChange={() => setApplyMode('SAVE_NEW')} />Save as a new screen</label></fieldset>
        : <p className="sf-save-kind">{isNew ? 'Name this screen to keep it in My saved screens and open it as its own tab.' : `${selectedName} is built in and stays as it is. Your filters are saved as a new screen in My saved screens.`}</p>}
      {applyMode !== 'UPDATE' && <label>Screen name<input aria-label="Screen name" required autoFocus maxLength={80} placeholder="Name this screen" value={applyName} onChange={event => setApplyName(event.target.value)} /></label>}{applyNameTaken ? <p role="alert" className="sw-error">{nameTakenMessage(applyName)}</p> : error && <p role="alert" className="sw-error">{error}</p>}
      <footer><button type="button" onClick={() => onApplyClose?.()}>Cancel</button>{applyMode === 'NEW' && <button type="button" disabled={applyNameTaken} onClick={() => onApplyOnly?.(applyName.trim())}><Check size={15} />Apply without saving</button>}<button type="submit" disabled={!writable || applyNameTaken || applyMode !== 'UPDATE' && !applyName.trim()}><Save size={15} />{applyMode === 'UPDATE' ? 'Update and apply' : 'Save and apply'}</button></footer></form></Modal>}
    {naming && <Modal title={naming.action === 'RENAME' ? 'Rename options screen' : naming.action === 'COPY' ? 'Duplicate options screen' : 'Save options screen'} close={() => { setNaming(null); setAfterSave(null) }}>
      <form className="os-library-content" onSubmit={event => { event.preventDefault(); save() }}><label>Screen name<input autoFocus aria-label="Screen name" maxLength={80} value={name} onChange={event => setName(event.target.value)} /></label>
        {namingTaken ? <p role="alert" className="sw-error">{nameTakenMessage(name)}</p> : error && <p role="alert">{error}</p>}<footer><button type="button" onClick={() => { setNaming(null); setAfterSave(null) }}>Cancel</button><button type="submit" disabled={!name.trim() || namingTaken}><Save size={15} />Save</button></footer></form>
    </Modal>}
    {deleting && <Modal title="Delete options screen" close={() => setDeleting(null)}><div className="os-library-content"><p>Delete {deleting.name}?</p><footer><button type="button" onClick={() => setDeleting(null)}>Cancel</button><button type="button" onClick={() => {
      if (commit(latest => ({ ...latest, screens: latest.screens.filter(item => item.id !== deleting.id) }))) { if (active?.id === deleting.id) { const next = new URLSearchParams(params); next.delete('screen'); setParams(next); setBaseline(identity) } setDeleting(null) }
    }}><Trash2 size={15} />Delete</button></footer></div></Modal>}
    {pending && <Modal title={isNew ? 'Save the new screen?' : 'Unsaved screen changes'} close={() => { setPending(null); closeAfterLoad.current = null; newScreenAfterLoad.current = false }}><div className="os-library-content"><p>{isNew ? 'This new screen is not saved yet. Save it to keep it in My saved screens, or discard it.' : `Save or discard the changes to ${active?.name} before opening another screen.`}</p><footer>
      <button type="button" onClick={() => { setPending(null); closeAfterLoad.current = null; newScreenAfterLoad.current = false }}>Cancel</button><button type="button" onClick={() => load(pending)}>Discard changes</button>
      <button type="button" onClick={() => { setAfterSave(pending); setPending(null); startNaming(active ? 'UPDATE' : 'SAVE', active) }}><Save size={15} />{active ? 'Update' : 'Save'}</button>
    </footer></div></Modal>}
  </>
}

function OptionContractDetail({ row, close, dataTier }: { row: EligibleChainRow; close: () => void; dataTier?: string }) {
  const detailTone = (key: string, value: unknown) => {
    if (key === 'contract_type') return value === 'CALL' ? 'os-positive' : value === 'PUT' ? 'os-negative' : ''
    if (['model_mark', 'display_mark'].includes(key)) return 'os-option-price'
    if (!['local_delta', 'local_theta_per_day', 'local_vega_per_vol_point', 'local_rho_per_rate_point'].includes(key)) return ''
    const numeric = Number(value)
    return !Number.isFinite(numeric) || numeric === 0 ? '' : numeric > 0 ? 'os-positive' : 'os-negative'
  }
  function fieldValue(field: ReturnType<typeof optionContractDetailSections>[number]['fields'][number]): string {
    const value = field.value
    if (value == null || typeof value === 'string' && !value.trim()) return 'Unavailable'
    if (field.format === 'money') return optionAlertMoney(value)
    if (field.format === 'percent') return optionAlertPercent(value)
    if (field.format === 'time') return optionAlertTime(typeof value === 'string' ? value : null)
    if (field.format === 'boolean') return value === true ? 'Yes' : value === false ? 'No' : 'Unavailable'
    if (field.format === 'flags') return Array.isArray(value) ? value.length ? value.map(readable).join(' / ') : 'None recorded' : 'Unavailable'
    if (field.format === 'number') return typeof value !== 'boolean' && !Array.isArray(value) && Number.isFinite(Number(value))
      ? Number(value).toLocaleString('en-US', { maximumFractionDigits: 6 }) : 'Unavailable'
    return String(value)
  }
  return <Modal title="Option contract details" close={close}><div className="os-contract-detail">
    <div className="os-contract-heading"><h3>{row.underlying} / <span className={row.contract_type === 'CALL' ? 'os-positive' : 'os-negative'}>{row.contract_type}</span> {optionAlertMoney(row.strike)}</h3><p>{row.contract_ticker}</p></div>
    <p className="os-contract-notice">Retained contract snapshot / {optionsDataTierLabel(dataTier)} marks / Not a fill or an alert package</p>
    {optionContractDetailSections(row).map(section => <section key={section.title} aria-label={section.title}>
      <h3>{section.title}</h3><dl className="os-contract-facts">{section.fields.map(field => <div key={field.key}>
        <dt>{field.label}</dt><dd className={detailTone(field.key, field.value)} title={typeof field.value === 'string' ? field.value : undefined}>{fieldValue(field)}</dd>
      </div>)}</dl>
    </section>)}
    <p className="os-contract-notice">No strategy selection, stop/target plan, calibrated probability or execution permission is attached to this screening row.</p>
    <details className="os-contract-raw"><summary>Retained snapshot fields</summary><pre>{JSON.stringify(row, null, 2)}</pre></details>
  </div></Modal>
}

export function OptionsChainResults({ catalog, params, setParams, sessionDate, resultsOnly = false, onTotal, onExport }: ControlsProps & { sessionDate?: string; resultsOnly?: boolean; onTotal?: (total: number | null) => void; onExport?: (run: (() => void) | null) => void }) {
  const [search, setSearch] = useState('')
  const [filtersOpen, setFiltersOpen] = useState(false)
  const [selectedContract, setSelectedContract] = useState<EligibleChainRow | null>(null)
  const contractTrigger = useRef<HTMLButtonElement | null>(null)
  useEffect(() => {
    if (!selectedContract) contractTrigger.current?.focus({ preventScroll: true })
  }, [selectedContract])
  let invalid = ''
  let ranges: EligibleChainRequest['filters'] = []
  try { if (catalog) ranges = chainFilterRanges(independentScreenQuery(params, catalog), catalog) } catch (failure) { invalid = failure instanceof Error ? failure.message : 'Invalid filters' }
  // A backend-defined built-in screen runs on the server; the page only names it.
  const serverScreen = serverScreenFor(params.get('builtin'), catalog)
  // Nov 10: the fields of the opened built-in screen, as edits the server applies to it.
  const screenOverrides = serverScreen && !invalid ? serverScreenOverrides(Object.fromEntries(params), serverScreen, catalog) : undefined
  const rawOffset = Number(params.get('offset') || 0)
  const offset = Number.isInteger(rawOffset) && rawOffset >= 0 ? rawOffset : 0
  const request: EligibleChainRequest = {
    session_date: sessionDate, underlyer: params.get('underlyer') || undefined,
    contract_type: params.get('type') === 'CALL' ? 'CALL' : params.get('type') === 'PUT' ? 'PUT' : undefined,
    filters: ranges, sort: params.get('sort') || serverScreen?.sort || 'day_volume', descending: params.get('descending') !== '0', limit: 100, offset,
    ...(serverScreen ? { screen_id: serverScreen.id, ...(screenOverrides ? { screen_overrides: screenOverrides } : {}) } : {}),
  }
  const query = useQuery({ queryKey: ['options', 'eligible-chain', request], queryFn: () => queryEligibleChain(request), enabled: !!catalog?.contract_filters && !invalid })
  const data = query.data?.data
  const rows = invalid ? [] : data?.rows || []
  const total = invalid ? 0 : data?.total ?? (query.data && !query.data.available ? 0 : null)
  // Dec 6 (user): the page shows "N matches" above the chips, like the Stocks Screener.
  useEffect(() => { onTotal?.(total) }, [total, onTotal])
  const columns = visibleOptionsColumns('chain', params.get('columns'))
  // Dec 6 (user): the toolbar's Export downloads the displayed contracts as CSV (it was a JSON dump at the pager).
  const exportSession = query.data?.retained_session_date || sessionDate || ''
  useEffect(() => {
    if (!onExport) return
    onExport(rows.length ? () => download(optionsChainCsv(rows as unknown as Record<string, unknown>[], columns.map(column => column.key), exportSession), `options-screen-${exportSession || 'latest'}-page-${offset / 100 + 1}.csv`, 'text/csv;charset=utf-8') : null)
  }, [rows, columns.map(column => column.key).join(','), exportSession, offset, onExport]) // eslint-disable-line react-hooks/exhaustive-deps
  const tone = (value: unknown) => { const numeric = Number(value); return !Number.isFinite(numeric) || numeric === 0 ? '' : numeric > 0 ? 'os-positive' : 'os-negative' }
  function update(key: string, value: string) { const next = new URLSearchParams(window.location.search); if (value === '') next.delete(key); else next.set(key, value); if (key !== 'offset') next.delete('offset'); setParams(next) }
  // Dec 6: a header sorts on the server; clicking the sorted column again reverses it.
  function sortBy(key: string) {
    const next = new URLSearchParams(window.location.search)
    next.set('descending', request.sort === key ? request.descending ? '0' : '1' : '1')
    next.set('sort', key); next.delete('offset'); setParams(next)
  }
  const missing = (text: string, reason?: string | null) => <span className="sf-missing" title={missingTitle(reason)}>{text}</span>
  const greeks = new Set(['local_iv', 'local_delta', 'absolute_delta', 'local_gamma', 'local_theta_per_day', 'local_vega_per_vol_point', 'local_rho_per_rate_point'])
  function cell(row: EligibleChainRow, key: string): ReactNode {
    if (key === 'contract') return <><strong className={row.contract_type === 'CALL' ? 'os-positive' : 'os-negative'}>{row.strike} {row.contract_type}</strong><small>{row.expiration_date}</small><small title={row.contract_ticker}>{row.contract_ticker}</small></>
    if (key === 'market_data_time') return <span title={`Observed ${timestamp(row.first_observed_at)} ET / ${readable(row.mark_source)}`}>{timestamp(row.market_data_time)}</span>
    // Nov 12 (user): the ticker opens its Options Flow (it opened the stock ticker page).
    if (key === 'underlying') return <Link to={optionFlowPath(row.underlying)} title={`Open ${row.underlying} Options Flow`}>{row.underlying}</Link>
    if (key === 'mark_market_data_time' || key === 'first_observed_at') return optionAlertTime(row[key])
    if (key === 'mark_source') return row.mark_source ? readable(row.mark_source) : 'Unavailable'
    if (key === 'quality_flags') return row.quality_flags?.length ? row.quality_flags.map(readable).join(' / ') : 'None recorded'
    if (key === 'bid_ask') return row.bid == null || row.ask == null ? 'Unavailable' : `${optionAlertMoney(row.bid)} / ${optionAlertMoney(row.ask)}`
    const value = row[key as keyof EligibleChainRow]
    if (value == null || value === '' || !Number.isFinite(Number(value))) {
      // Dec 6: say why a value is missing instead of a bare "Unavailable".
      if (key === 'iv_rank' || key === 'iv_percentile') return missing(missingLabel(row.iv_rank_reason || 'IV_HISTORY_NOT_AVAILABLE'), row.iv_rank_reason || 'IV_HISTORY_NOT_AVAILABLE')
      if (key === 'open_interest_previous' || (key === 'open_interest_change' || key === 'open_interest_change_fraction') && row.open_interest_previous == null) return missing('No prior OI', 'NO_PRIOR_OI')
      if (key === 'open_interest_change_fraction') return missing('Prior OI 0', 'PRIOR_OPEN_INTEREST_ZERO')
      if (key === 'volume_open_interest_ratio' && row.open_interest === 0) return missing('OI 0', 'OI_ZERO')
      if (greeks.has(key)) return row.greeks_reason ? missing(missingLabel(row.greeks_reason), row.greeks_reason) : missing('No IV', 'GREEKS_NOT_COMPUTED')
      if (key === 'spread_fraction') return missing('No quote', 'NO_TWO_SIDED_QUOTE')
      if (key === 'model_mark' || key === 'day_premium') return missing('No mark', 'NO_MODEL_MARK')
      return missing('Unavailable')
    }
    if (key === 'spot') return optionAlertMoney(value)
    if (key === 'model_mark') return <span className="os-option-price">{optionAlertMoney(value)}</span>
    if (['local_iv', 'otm_fraction', 'open_interest_change_fraction', 'spread_fraction', 'iv_rank', 'iv_percentile'].includes(key)) return <span title={key === 'iv_rank' || key === 'iv_percentile' ? `Underlying ${row.underlying}, session ${row.iv_rank_session || 'unknown'}` : undefined}>{optionAlertPercent(value)}</span>
    // Dec 6 (user): day premium as $1.2M / $3.4B (exact amount on hover).
    if (key === 'day_premium') return <span title={optionAlertMoney(value)}>{formatCompactNumber(Number(value), '$')}</span>
    const formatted = Number(value).toLocaleString('en-US', { maximumFractionDigits: ['day_volume', 'open_interest', 'calendar_dte', 'open_interest_previous', 'open_interest_change'].includes(key) ? 0 : key === 'volume_open_interest_ratio' ? 2 : 4 })
    const displayed = key === 'volume_open_interest_ratio' ? `${formatted}x` : formatted
    return ['local_delta', 'local_theta_per_day', 'local_vega_per_vol_point', 'local_rho_per_rate_point'].includes(key)
      ? <span className={tone(value)}>{displayed}</span> : displayed
  }
  return <>
    {!resultsOnly && <><section className="screener-discovery-controls" aria-label="Eligible chain controls">
      <label>Underlying<input aria-label="Chain underlying" maxLength={15} placeholder="All tracked" value={params.get('underlyer') || ''} onChange={event => update('underlyer', event.target.value.toUpperCase())} /></label>
      <label>Type<select aria-label="Chain contract type" value={params.get('type') || 'ALL'} onChange={event => update('type', event.target.value === 'ALL' ? '' : event.target.value)}><option value="ALL">Calls + puts</option><option value="CALL">Calls</option><option value="PUT">Puts</option></select></label>
      <label>Sort<select aria-label="Chain sort" value={request.sort} onChange={event => update('sort', event.target.value)}>{Object.entries(catalog?.contract_filters || {}).map(([key, field]) => <option key={key} value={key}>{field.label}</option>)}</select></label>
      <label>Order<select aria-label="Chain sort order" value={request.descending ? '1' : '0'} onChange={event => update('descending', event.target.value)}><option value="1">Highest first</option><option value="0">Lowest first</option></select></label>
    </section>
    <details className="os-chain-filters" open={filtersOpen} onToggle={event => setFiltersOpen(event.currentTarget.open)}>
      <summary>Contract filters {ranges.length > 0 ? `(${ranges.length})` : ''}</summary>
      <label className="os-filter-search">Find a filter<input type="search" aria-label="Find a contract filter" value={search} onChange={event => setSearch(event.target.value)} /></label>
      <div className="os-filter-grid">{Object.entries(catalog?.contract_filters || {}).filter(([, field]) => field.label.toLowerCase().includes(search.toLowerCase())).map(([key, field]) => <div className="os-range-field" key={key}>
        <strong>{field.label} <small>({field.unit === 'fraction' ? '%' : field.unit})</small></strong><div className="screener-range">
          {(['min', 'max'] as const).map(bound => <input key={bound} inputMode={field.integer ? 'numeric' : 'decimal'} aria-label={`${bound === 'min' ? 'Minimum' : 'Maximum'} ${field.label}`} maxLength={32} placeholder={bound === 'min' ? 'Min' : 'Max'} value={params.get(`range_${key}_${bound}`) || ''} onChange={event => update(`range_${key}_${bound}`, event.target.value)} />)}
        </div>
      </div>)}</div>
      <button type="button" onClick={() => { const next = new URLSearchParams(window.location.search); for (const key of [...next.keys()]) if (key.startsWith('range_') || key === 'offset') next.delete(key); setParams(next) }}><RotateCcw size={14} />Clear ranges</button>
    </details></>}
    <section className="screener-table-panel os-package-panel os-chain-panel">
      {!resultsOnly && <header><div><h2>Eligible retained chain</h2><span>{invalid ? 0 : data?.total ?? 0} matched / {rows.length} shown</span></div><button type="button" title="Export displayed chain" aria-label="Export displayed chain" disabled={!rows.length} onClick={() => download(optionsChainCsv(rows as unknown as Record<string, unknown>[], columns.map(column => column.key), exportSession), `options-chain-${exportSession || 'latest'}.csv`, 'text/csv;charset=utf-8')}><Download size={16} /></button></header>}
      {query.isLoading && <p role="status">Loading eligible contracts...</p>}{query.isError && <p role="alert">Eligible-chain data unavailable.</p>}
      {!invalid && <SinceOpenLabel read={query.data} />}
      {/* Dec 6 (user): the page header already shows the data time; the Screener drops this line. */}
      {!resultsOnly && !invalid && query.data?.available && <p className={`sf-banner${query.data.stale ? ' is-stale' : ''}`} role="status">{query.data.as_of ? `Contracts as of ${timestamp(query.data.as_of)} ET` : 'Contract time unavailable'}{query.data.retained_session_date ? ` / session ${query.data.retained_session_date}` : ''}{query.data.stale ? ' / stored, not live: the session is over or the release is late' : ''}</p>}
      {data && !resultsOnly && <details className="os-chain-coverage"><summary>Source coverage: {data.coverage.length} / {data.requested_underlyers?.length ?? 0} underlyings</summary>
        {!!data.missing_underlyers?.length && <p>Missing active-policy matrix: {data.missing_underlyers.join(', ')}</p>}
        <div className="os-coverage-grid">{data.coverage.map(row => <div key={row.underlying}><strong>{row.underlying}</strong><span>{timestamp(row.market_time)} ET</span><span>{row.eligible} eligible / {row.retained} retained / {row.received} received</span></div>)}</div>
      </details>}
      {!invalid && query.data && !query.data.available && <p role="status">{eligibleChainUnavailableReason(query.data.reason)}</p>}
      {/* Dec 6 (user): internal for now (the close-capture gap is G106 H6); the Screener does not show it. */}
      {!resultsOnly && !invalid && !!data?.open_interest_change_coverage?.not_computed && <p className="sf-banner" role="note">OI change not computed for {data.open_interest_change_coverage.not_computed.toLocaleString('en-US')} of {(data.open_interest_change_coverage.computed + data.open_interest_change_coverage.not_computed).toLocaleString('en-US')} contracts (not in the previous close capture); they never match an OI change filter. Prior OI is an optional column.</p>}
      {/* Dec 6 (user): only when the built-in's own limit cut the list, in plain words (every underlying is screened). */}
      {!invalid && data?.screen && (data.screen.shown < data.screen.matched || data.screen.untiered_underlyings.length > 0) && <p role="status" className="os-screen-note">{data.screen.shown < data.screen.matched ? `This screen shows its top ${data.screen.shown} of ${data.screen.matched.toLocaleString('en-US')} matching contracts${data.screen.caps?.total ? ` (at most ${data.screen.caps.total}${data.screen.caps.per_underlying ? `, ${data.screen.caps.per_underlying} per underlying` : ''})` : ''}.` : ''}{data.screen.untiered_underlyings.length ? ` Not screened: ${data.screen.untiered_underlyings.join(', ')}.` : ''}</p>}
      <div className={resultsOnly ? 'screener-table-wrap sw-table-scroll' : 'screener-table-wrap'} tabIndex={0} role="region" aria-label="Eligible option contracts"><table className="os-package-table"><thead><tr><th className="os-contract-view" scope="col">View</th>{columns.map(column => { const sortable = !!catalog?.contract_filters?.[column.key]; const sorted = request.sort === column.key ? request.descending ? 'descending' : 'ascending' : 'none'
          return <th key={column.key} scope="col" title={column.tip} aria-sort={sortable ? sorted : undefined}>{sortable ? <button type="button" className="sf-sort-header" title={`Sort by ${column.label}`} onClick={() => sortBy(column.key)}>{column.label}{sorted === 'ascending' ? <ArrowUp size={11} /> : sorted === 'descending' ? <ArrowDown size={11} /> : null}</button> : column.label}</th> })}</tr></thead><tbody>
        {rows.map(row => <tr key={row.snapshot_id}><td className="os-contract-view"><button type="button" className="sw-icon" title="View retained contract details" aria-label={`View ${row.contract_ticker} details`} onClick={event => { contractTrigger.current = event.currentTarget; setSelectedContract(structuredClone(row)) }}><Eye size={16} /></button></td>{columns.map(column => <td key={column.key}>{cell(row, column.key)}</td>)}</tr>)}
        {!query.isLoading && rows.length === 0 && <tr><td colSpan={columns.length + 1}>{invalid || (query.isError || query.data?.available === false ? 'Data unavailable' : 'No eligible contracts on this page.')}</td></tr>}
      </tbody></table></div>
      {resultsOnly ? <footer className="sw-pager"><span>{rows.length ? `${offset + 1}-${offset + rows.length} of ${(data?.total ?? rows.length).toLocaleString('en-US')}` : '0 results'}</span><div>
        <button type="button" className="sw-icon" aria-label="Previous page" title="Previous page" disabled={offset === 0} onClick={() => update('offset', String(Math.max(0, offset - 100)))}><ArrowLeft size={15} /></button>
        <button type="button" className="sw-icon" aria-label="Next page" title="Next page" disabled={offset + 100 >= (data?.total || 0)} onClick={() => update('offset', String(offset + 100))}><ArrowRight size={15} /></button></div></footer>
      : <footer><span>Retained policy-filtered chain / {optionsDataTierLabel(query.data?.data_tier)} model marks</span><div><button type="button" disabled={offset === 0} onClick={() => update('offset', String(Math.max(0, offset - 100)))}>Previous</button><button type="button" disabled={offset + 100 >= (data?.total || 0)} onClick={() => update('offset', String(offset + 100))}>Next</button></div></footer>}
    </section>
    {selectedContract && <OptionContractDetail row={selectedContract} dataTier={query.data?.data_tier} close={() => setSelectedContract(null)} />}
  </>
}
