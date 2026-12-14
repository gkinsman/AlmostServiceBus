import { onMounted, onUnmounted, readonly, shallowRef, toValue, watch, type MaybeRefOrGetter } from 'vue'
import { api } from '../api/client'
import type { BrokerMetrics, MetricsPoint, NamespaceMetrics } from '../types'

/** The rates the page shows, in display order. */
export const RATE_KEYS = ['sent', 'delivered', 'completed', 'abandoned', 'deadLettered'] as const
export type RateKey = (typeof RATE_KEYS)[number]

/** A sample with its time parsed, for the charts. */
export interface Sample extends MetricsPoint {
  at: number
}

const toSample = (p: MetricsPoint): Sample => ({ ...p, at: Date.parse(p.timestamp) })

// "default" first, then by name: a stable order, so rows don't jump about as traffic changes.
function byName(a: NamespaceMetrics, b: NamespaceMetrics): number {
  if (a.name === 'default') return -1
  if (b.name === 'default') return 1
  return a.name.localeCompare(b.name)
}

/**
 * The broker's metrics while the calling component is mounted. The emulator samples them every
 * couple of seconds and keeps the last few minutes, so the first request brings the whole history
 * and later ones ask only for samples newer than the last one held. The history is overall, or
 * `namespace`'s when that is set; changing it starts over with that namespace's history.
 */
export function useBrokerMetrics(namespace: MaybeRefOrGetter<string | null> = null) {
  const latest = shallowRef<BrokerMetrics | null>(null)
  const rows = shallowRef<NamespaceMetrics[]>([])
  const history = shallowRef<Sample[]>([])
  const error = shallowRef<string | null>(null)

  let timer: ReturnType<typeof setTimeout> | undefined
  let controller: AbortController | undefined
  let stopped = false
  // Bumped when the namespace changes, so a reply to an older request is dropped, not applied.
  let generation = 0

  function apply(snapshot: BrokerMetrics, incremental: boolean) {
    const now = Date.parse(snapshot.timestamp)
    const incoming = snapshot.history.map(toSample)
    const held = history.value
    // An emulator that restarted has a fresh history; take its word for everything.
    const restarted = held.length > 0 && now < held[held.length - 1].at
    const merged = incremental && !restarted ? [...held, ...incoming] : incoming
    history.value = merged.filter(s => s.at > now - snapshot.windowMs)

    rows.value = [...snapshot.namespaces].sort(byName)
    latest.value = snapshot
  }

  async function poll() {
    if (stopped) return
    const mine = generation
    // While the tab is hidden, skip polls; the emulator keeps sampling, so the next poll catches up.
    if (!document.hidden) {
      controller = new AbortController()
      const held = history.value
      const since = held.length > 0 ? held[held.length - 1].timestamp : undefined
      try {
        const snapshot = await api.getMetrics({ since, namespace: toValue(namespace) }, controller.signal)
        if (mine !== generation) return
        apply(snapshot, since !== undefined)
        error.value = null
      } catch (e) {
        if (stopped || mine !== generation) return
        error.value = e instanceof Error ? e.message : String(e)
      }
    }
    if (!stopped && mine === generation) timer = setTimeout(poll, latest.value?.intervalMs || 2000)
  }

  function restart() {
    generation++
    clearTimeout(timer)
    controller?.abort()
    history.value = []
    void poll()
  }

  onMounted(poll)
  watch(() => toValue(namespace), restart)
  onUnmounted(() => {
    stopped = true
    clearTimeout(timer)
    controller?.abort()
  })

  return {
    latest: readonly(latest),
    rows: readonly(rows),
    history: readonly(history),
    error: readonly(error),
  }
}
