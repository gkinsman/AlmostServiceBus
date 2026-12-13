import { computed, onMounted, onUnmounted, readonly, shallowRef } from 'vue'
import { api } from '../api/client'
import type { BrokerMetrics, NamespaceMetrics } from '../types'

/** The running totals shown as rates. */
export const RATE_KEYS = ['sent', 'delivered', 'completed', 'abandoned', 'deadLettered'] as const
export type RateKey = (typeof RATE_KEYS)[number]
export type Rates = Record<RateKey, number>

/** A namespace's metrics with its rates (per second) over the last poll interval. */
export interface NamespaceRow extends NamespaceMetrics {
  rates: Rates
}

/** One poll, kept for the sparklines: the all-namespace figures only. */
export interface MetricsSample {
  at: number
  rates: Rates
  connections: number
  links: number
  activeMessages: number
  scheduledMessages: number
  deadLetterMessages: number
}

export interface UseBrokerMetricsOptions {
  /** How often to poll. Default 2s. */
  intervalMs?: number
  /** How much history the sparklines show. Default 5 minutes. */
  windowMs?: number
}

const ZERO_RATES: Rates = { sent: 0, delivered: 0, completed: 0, abandoned: 0, deadLettered: 0 }

// Per-second rates between two snapshots of running totals. A total that went down means the
// emulator restarted; that interval reads as zero rather than negative.
function ratesBetween(previous: NamespaceMetrics | undefined, current: NamespaceMetrics, seconds: number): Rates {
  if (!previous || seconds <= 0) return ZERO_RATES
  const rates = { ...ZERO_RATES }
  for (const key of RATE_KEYS) rates[key] = Math.max(0, (current[key] - previous[key]) / seconds)
  return rates
}

// "default" first, then by name: a stable order, so rows don't jump about as traffic changes.
function byName(a: NamespaceMetrics, b: NamespaceMetrics): number {
  if (a.name === 'default') return -1
  if (b.name === 'default') return 1
  return a.name.localeCompare(b.name)
}

/**
 * Polls the broker's metrics while the calling component is mounted. Rates come from the
 * difference between consecutive snapshots, timed by the server's timestamps; the history
 * keeps the all-namespace figures for the last `windowMs`.
 */
export function useBrokerMetrics(options: UseBrokerMetricsOptions = {}) {
  const { intervalMs = 2000, windowMs = 5 * 60_000 } = options

  const latest = shallowRef<BrokerMetrics | null>(null)
  const rows = shallowRef<NamespaceRow[]>([])
  const history = shallowRef<MetricsSample[]>([])
  const error = shallowRef<string | null>(null)

  let previous: BrokerMetrics | null = null
  let timer: ReturnType<typeof setTimeout> | undefined
  let controller: AbortController | undefined
  let stopped = false

  function apply(snapshot: BrokerMetrics) {
    const at = Date.parse(snapshot.timestamp)
    const seconds = previous ? (at - Date.parse(previous.timestamp)) / 1000 : 0
    const before = new Map(previous?.namespaces.map(n => [n.name, n]))

    rows.value = snapshot.namespaces
      .map(n => ({ ...n, rates: ratesBetween(before.get(n.name), n, seconds) }))
      .sort(byName)

    const totals = snapshot.totals
    const sample: MetricsSample = {
      at,
      rates: ratesBetween(previous?.totals, totals, seconds),
      connections: snapshot.activeConnections,
      links: totals.activeLinks,
      activeMessages: totals.activeMessages,
      scheduledMessages: totals.scheduledMessages,
      deadLetterMessages: totals.deadLetterMessages,
    }
    // The first snapshot has nothing to take a rate against, so it starts the history only.
    const kept = history.value.filter(s => s.at > at - windowMs)
    history.value = previous ? [...kept, sample] : kept

    previous = snapshot
    latest.value = snapshot
  }

  async function poll() {
    if (stopped) return
    // Skip polls while the tab is hidden; the next visible poll's rate covers the gap.
    if (!document.hidden) {
      controller = new AbortController()
      try {
        apply(await api.getMetrics(controller.signal))
        error.value = null
      } catch (e) {
        if (stopped) return
        error.value = e instanceof Error ? e.message : String(e)
      }
    }
    if (!stopped) timer = setTimeout(poll, intervalMs)
  }

  onMounted(poll)
  onUnmounted(() => {
    stopped = true
    clearTimeout(timer)
    controller?.abort()
  })

  /** The latest all-namespace rates (zero until two snapshots have arrived). */
  const currentRates = computed<Rates>(() => history.value[history.value.length - 1]?.rates ?? ZERO_RATES)

  return {
    latest: readonly(latest),
    rows: readonly(rows),
    history: readonly(history),
    currentRates,
    error: readonly(error),
  }
}
