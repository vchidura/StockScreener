import { useLayoutEffect, useState, type RefObject } from 'react'
import { fitTabCount } from './screenerFilterModel'

/** Dec 6 (user): show as many open-screen tabs as the toolbar has room for before the rest go into "More".
 * `nav` is the tab strip. It holds a hidden `.sw-tab-measure` copy of every open tab (TabMeasure), whose widths are
 * the tabs' real widths; the tabs it shows carry `data-fit-tab`, and its other children (the first "All ..." tab, a
 * New screen tab) always stay. */
export function useTabFit(nav: RefObject<HTMLElement | null>, names: string[], fallback: number, active = -1): number {
  const [count, setCount] = useState(fallback)
  const key = `${active}\u0000${names.join('\u0000')}`
  useLayoutEffect(() => {
    const strip = nav.current
    const host = strip?.parentElement
    if (!strip || !host || typeof ResizeObserver === 'undefined') return
    const measure = () => {
      const gap = parseFloat(getComputedStyle(strip).columnGap) || 4
      const children = [...strip.children]
      const kept = children.filter(child => !child.hasAttribute('data-fit-tab') && child.tagName !== 'SELECT' && !child.classList.contains('sw-tab-measure'))
        .reduce((sum, child) => sum + child.getBoundingClientRect().width + gap, 0)
      const widths = [...(strip.querySelector('.sw-tab-measure')?.children || [])].map(child => child.getBoundingClientRect().width)
      if (widths.length !== names.length) return
      const more = strip.querySelector(':scope > select')?.getBoundingClientRect().width || 94
      setCount(fitTabCount(host.clientWidth - kept + 0.5, widths, more + gap, gap, active))
    }
    measure()
    const observer = new ResizeObserver(measure)
    observer.observe(host)
    return () => observer.disconnect()
  }, [nav, key]) // eslint-disable-line react-hooks/exhaustive-deps
  return count
}
