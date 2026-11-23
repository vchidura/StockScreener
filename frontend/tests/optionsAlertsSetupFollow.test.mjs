// G106 SP4a (Nov 22): the follow-up status of an OS1 / OS2 alert on the Options Alerts page. The Options window writes
// `setup_follow` on the stored alert (what the stock did after the breakout: ACTIVE / FADED / STOPPED / REVERSED /
// TARGET_REACHED); the API passes the stored alert through; the Management column shows it in place of "Not applicable".
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import ts from 'typescript'

const read = path => readFileSync(new URL(path, import.meta.url), 'utf8')
const compiled = ts.transpileModule(read('../src/pages/optionsAlertPresentation.ts'),
  { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } })
const model = await import(`data:text/javascript;base64,${Buffer.from(compiled.outputText).toString('base64')}`)
const page = read('../src/pages/OptionsAlertsPage.tsx')
const api = read('../src/services/api.ts')

// The block as the window stores it (advanced_options_os_alert_follow.follow_setup): GOOGL OS1, Nov 20.
const block = (status, events) => ({
  policy: 'os_alert_follow_v1', status, status_at: events.length ? events.at(-1).at : null,
  first_change: events.length ? { status: events[0].status, at: events[0].at } : null, events,
  level: '277.8095', stop: '272.48', target: '283.46', opposite_level: '267.1505',
})
const faded = { status: 'FADED', at: '2026-11-20T15:55:00+00:00', price: '277.66' }
const stopped = { status: 'STOPPED', at: '2026-11-20T17:40:00+00:00', price: '272.48' }
const reversed = { status: 'REVERSED', at: '2026-11-20T20:35:00+00:00', price: '266.41' }

test('each status has a plain label, a tone and the level it refers to', () => {
  const active = model.optionSetupFollowView(block('ACTIVE', []))
  assert.deepEqual([active.label, active.tone, active.at, active.first], ['Setup active', 'good', null, null])
  assert.equal(active.detail, 'Stock still beyond the level 277.81')
  const fade = model.optionSetupFollowView(block('FADED', [faded]))
  assert.deepEqual([fade.label, fade.tone, fade.at], ['Faded', 'warn', faded.at])
  assert.equal(fade.detail, 'Stock closed back inside the level 277.81')
  assert.equal(model.optionSetupFollowView(block('STOPPED', [faded, stopped])).detail, 'Stock touched the stop 272.48')
  assert.equal(model.optionSetupFollowView(block('REVERSED', [faded, stopped, reversed])).detail,
    'Stock closed beyond the opposite level 267.15')
  const target = model.optionSetupFollowView(block('TARGET_REACHED', [{ status: 'TARGET_REACHED', at: faded.at, price: '283.46' }]))
  assert.deepEqual([target.label, target.tone, target.detail], ['Target reached', 'good', 'Stock reached the target 283.46'])
})

test('a later status still names the first change, and a change before the alert is flagged', () => {
  const view = model.optionSetupFollowView(block('REVERSED', [faded, stopped, reversed]), '2026-11-20T14:50:00+00:00')
  assert.deepEqual(view.first, { label: 'Faded', at: faded.at })
  assert.equal(view.beforeAlert, false)
  assert.equal(model.optionSetupFollowView(block('FADED', [faded])).first, null)
  // Nov 19 QQQ: the breakout had already failed (18:25) when the alert was published (18:44).
  assert.equal(model.optionSetupFollowView(block('FADED', [{ ...faded, at: '2026-11-19T18:25:00+00:00' }]),
    '2026-11-19T18:44:47+00:00').beforeAlert, true)
})

test('an alert without the block, or with an unknown status, keeps the management status it had', () => {
  assert.equal(model.optionSetupFollowView(undefined), null)
  assert.equal(model.optionSetupFollowView(null), null)
  assert.equal(model.optionSetupFollowView({ ...block('ACTIVE', []), status: 'SOMETHING_NEW' }), null)
})

test('the Management column shows the follow-up for a row that has one, else the management status', () => {
  assert.match(page, /management_status: optionSetupFollowView\(row\.setup_follow\) \? <SetupFollowStatus follow=\{row\.setup_follow\} triggeredAt=\{row\.triggered_at\} \/> : <ManagementStatus /)
  assert.match(page, /Stock setup status \/ Not an option exit/)
  assert.match(api, /setup_follow\?: import\('\.\.\/pages\/optionsAlertPresentation'\)\.OptionSetupFollow \| null;/)
})
