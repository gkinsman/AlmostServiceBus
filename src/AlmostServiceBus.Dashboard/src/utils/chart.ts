/** Round axis ticks from 0 to at least `max`: steps of 1, 2 or 5 × 10ⁿ. */
export function niceTicks(max: number, target = 4): number[] {
  if (!(max > 0)) return [0, 1]
  const rough = max / target
  const magnitude = 10 ** Math.floor(Math.log10(rough))
  const step = [1, 2, 5, 10].map(m => m * magnitude).find(s => s >= rough) ?? 10 * magnitude
  const ticks: number[] = []
  for (let v = 0; v < max + step * 1e-9; v += step) ticks.push(Number(v.toPrecision(12)))
  if (ticks[ticks.length - 1] < max) ticks.push(Number((ticks.length * step).toPrecision(12)))
  return ticks
}

/** Whole minutes inside [start, end], for the time axis. */
export function minuteTicks(start: number, end: number): number[] {
  const ticks: number[] = []
  for (let t = Math.ceil(start / 60_000) * 60_000; t <= end; t += 60_000) ticks.push(t)
  return ticks
}

/** The index of the time nearest `t` in an ascending list, or -1 when it is empty. */
export function nearestIndex(times: readonly number[], t: number): number {
  if (times.length === 0) return -1
  let lo = 0
  let hi = times.length - 1
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (times[mid] < t) lo = mid + 1
    else hi = mid
  }
  return lo > 0 && t - times[lo - 1] < times[lo] - t ? lo - 1 : lo
}

const clock = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit' })
const clockSeconds = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit' })

export const formatClock = (t: number) => clock.format(t)
export const formatClockSeconds = (t: number) => clockSeconds.format(t)
