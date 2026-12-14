const compact = new Intl.NumberFormat(undefined, { notation: 'compact', maximumFractionDigits: 1 })
const whole = new Intl.NumberFormat()

/** A per-second rate: one decimal below 10, compact (1.2K) from 10 000. */
export function formatRate(perSecond: number): string {
  if (perSecond === 0) return '0'
  if (perSecond < 10) return perSecond.toFixed(1)
  return perSecond < 10_000 ? whole.format(Math.round(perSecond)) : compact.format(perSecond)
}

/** A count: grouped below 100 000, compact above. */
export function formatCount(n: number): string {
  return n < 100_000 ? whole.format(n) : compact.format(n)
}
