import type {
  IPrimitivePaneRenderer,
  IPrimitivePaneView,
  ISeriesApi,
  ISeriesPrimitive,
  SeriesAttachedParameter,
  SeriesType,
  Time,
} from 'lightweight-charts'
import type { DealerBand } from './dealerLevelsModel'

// Nov 26 (user): the dealer gamma clusters as solid horizontal bands across the price pane. The library has no band
// series, so a series primitive draws them at the series' own price scale: the fill and its label under the candles, the
// G1/G2 tag at the left edge above them. Nov 26 review (user: SPY / NVDA "not clear"): no border lines, a solid fill
// that is stronger for the bands holding more gamma, a minimum height so a narrow band still reads as a band and keeps
// its label, and a gap between neighbouring bands.

export type DealerBandColors = {
  positive: string
  negative: string
  neutral: string
  /** Label text on the fill (the theme's ink). */
  text: string
  /** The chart background (text on the coloured tags). */
  background: string
}

/** The canvas target the library passes to a renderer (typed from the library, so fancy-canvas is not imported here). */
type DrawTarget = Parameters<IPrimitivePaneRenderer['draw']>[0]
/** One band in pixels on the current price scale, with the colour of its side. */
type Placed = { band: DealerBand; y: number; height: number; colour: string }

const MIN_HEIGHT = 16 // px: a narrower band is widened around its centre so it reads as a band and its tag fits
const GAP = 1 // px: kept clear between a band and its neighbour

/**
 * Draws a fixed set of bands; the chart creates a new primitive when the read changes (see TickerDetail), so nothing is
 * updated in place. Coordinates are taken from the series at draw time, so zooming and scrolling need no extra work.
 */
export class DealerBandsPrimitive implements ISeriesPrimitive<Time> {
  private series: ISeriesApi<SeriesType, Time> | null = null
  // The same array on every call: the library caches pane views by reference.
  private readonly views: readonly IPrimitivePaneView[]

  constructor(private readonly bands: DealerBand[], private readonly colors: DealerBandColors) {
    this.views = [
      { zOrder: () => 'bottom', renderer: () => this.renderer('fill') }, // under the candles
      { zOrder: () => 'top', renderer: () => this.renderer('tag') }, // above them
    ]
  }

  /** The library attaches the primitive to the candle series; draw once straight away. */
  attached(param: SeriesAttachedParameter<Time>): void {
    this.series = param.series
    param.requestUpdate()
  }

  detached(): void {
    this.series = null
  }

  paneViews(): readonly IPrimitivePaneView[] {
    return this.views
  }

  /** The bands in pixels: price edges to coordinates, inset by GAP, widened to MIN_HEIGHT, never overlapping. */
  private place(): Placed[] {
    const series = this.series
    if (!series) return []
    const placed: Placed[] = []
    for (const band of this.bands) {
      const top = series.priceToCoordinate(band.high)
      const bottom = series.priceToCoordinate(band.low)
      if (top === null || bottom === null) continue
      let y = Math.min(top, bottom) + GAP
      let height = Math.abs(bottom - top) - 2 * GAP
      if (height < MIN_HEIGHT) {
        y -= (MIN_HEIGHT - height) / 2
        height = MIN_HEIGHT
      }
      const colour = band.side === 'POSITIVE' ? this.colors.positive
        : band.side === 'NEGATIVE' ? this.colors.negative : this.colors.neutral
      placed.push({ band, y, height, colour })
    }
    // A band widened to the minimum height must not cover its neighbour: two that would overlap meet at the midpoint.
    placed.sort((a, b) => a.y - b.y)
    for (let index = 1; index < placed.length; index += 1) {
      const above = placed[index - 1], below = placed[index]
      if (above.y + above.height + GAP <= below.y) continue
      const middle = (above.y + above.height + below.y) / 2
      const bottom = below.y + below.height
      above.height = Math.max(4, middle - GAP - above.y)
      below.y = middle + GAP
      below.height = Math.max(4, bottom - below.y)
    }
    return placed
  }

  /**
   * `fill`: the full-width band under the candles. `tag`: the G1/G2 tag and the label at the left edge, above them.
   * Media coordinates (CSS pixels): the library scales them for the screen's pixel ratio.
   */
  private renderer(layer: 'fill' | 'tag'): IPrimitivePaneRenderer | null {
    if (!this.series || this.bands.length === 0) return null
    const colors = this.colors
    return {
      draw: (target: DrawTarget) => target.useMediaCoordinateSpace(({ context, mediaSize }) => {
        for (const { band, y, height, colour } of this.place()) {
          if (y > mediaSize.height || y + height < 0) continue // off the visible price range
          context.save()
          if (layer === 'fill') {
            // Opacity 0.16-0.40 by strength (the band's share of gamma), so G1 reads as the main zone.
            context.globalAlpha = band.side === 'ZERO' ? 0.14 : 0.16 + 0.24 * band.strength
            context.fillStyle = colour
            context.fillRect(0, y, mediaSize.width, height)
          } else if (height >= 10) {
            // Nov 26 (user, MSFT): a label in the middle of the pane sat on the candles that traded at that price; the
            // tag and the label are at the left edge, on their own backing, over the oldest bars only.
            context.font = '700 10px system-ui, -apple-system, Segoe UI, sans-serif'
            context.textAlign = 'left'
            context.textBaseline = 'middle'
            const tagWidth = context.measureText(band.tag).width + 8
            const labelWidth = context.measureText(band.label).width + 10
            const boxHeight = Math.min(14, height - 2)
            const boxY = y + (height - boxHeight) / 2
            const middle = boxY + boxHeight / 2 + 0.5
            context.globalAlpha = 0.95
            context.fillStyle = colour
            context.fillRect(4, boxY, tagWidth, boxHeight)
            context.fillStyle = colors.background
            context.fillText(band.tag, 8, middle)
            if (height >= 12 && 4 + tagWidth + labelWidth < mediaSize.width * 0.6) {
              context.globalAlpha = 0.8
              context.fillStyle = colors.background
              context.fillRect(4 + tagWidth, boxY, labelWidth, boxHeight)
              context.globalAlpha = 1
              context.fillStyle = colors.text
              context.fillText(band.label, 4 + tagWidth + 5, middle)
            }
          }
          context.restore()
        }
      }),
    }
  }
}
