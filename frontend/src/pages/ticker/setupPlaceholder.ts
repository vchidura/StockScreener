/**
 * R89: while a running session's next 5-minute window loads, the ticker page keeps the analysis of the previous
 * window on screen instead of the "Analyzing strategies..." spinner.
 *
 * `previousKey` is the key of the last trade-setup read that had data: ['trade-setup-multi', symbol, cohort, snapshot]
 * for a live read, with 'session_close' appended for a closing view. An analysis is borrowed only from a live read of
 * the same ticker in the same cohort (one cohort is one session), and only by a live read: another ticker, another
 * session, a closing view and the legacy portal never show a borrowed analysis.
 */
export function keepsPreviousWindowSetup(
  previousKey: readonly unknown[] | undefined,
  current: { realtimeOnly: boolean; closingView: boolean; symbol?: string; cohortId?: string; snapshotId?: string },
): boolean {
  if (!current.realtimeOnly || current.closingView || !current.symbol || !current.cohortId || !current.snapshotId) return false
  return previousKey?.length === 4 && previousKey[0] === 'trade-setup-multi' && previousKey[1] === current.symbol
    && previousKey[2] === current.cohortId && typeof previousKey[3] === 'string'
}
