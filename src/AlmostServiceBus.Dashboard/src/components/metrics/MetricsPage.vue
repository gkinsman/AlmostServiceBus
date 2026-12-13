<script setup lang="ts">
import { computed } from 'vue'
import { Activity } from 'lucide-vue-next'
import MetricTile from './MetricTile.vue'
import NamespaceMetricsTable from './NamespaceMetricsTable.vue'
import { useBrokerMetrics, type MetricsSample, type RateKey } from '../../composables/useBrokerMetrics'
import { formatCount, formatRate } from '../../utils/format'

const emit = defineEmits<{ openNamespace: [namespace: string] }>()

const { latest, rows, history, currentRates, error } = useBrokerMetrics()

const RATE_TILES: { key: RateKey; label: string; color: string }[] = [
  { key: 'sent', label: 'Sent', color: 'var(--blue)' },
  { key: 'delivered', label: 'Delivered', color: 'var(--mauve)' },
  { key: 'completed', label: 'Completed', color: 'var(--green)' },
  { key: 'abandoned', label: 'Abandoned', color: 'var(--yellow)' },
  { key: 'deadLettered', label: 'Dead-lettered', color: 'var(--red)' },
]

type GaugeKey = Exclude<keyof MetricsSample, 'at' | 'rates'>
const GAUGE_TILES: { key: GaugeKey; label: string; color: string }[] = [
  { key: 'connections', label: 'Connections', color: 'var(--blue)' },
  { key: 'links', label: 'Links', color: 'var(--blue)' },
  { key: 'activeMessages', label: 'Active messages', color: 'var(--green)' },
  { key: 'scheduledMessages', label: 'Scheduled', color: 'var(--peach)' },
  { key: 'deadLetterMessages', label: 'Dead-letter', color: 'var(--red)' },
]

const rateTiles = computed(() => RATE_TILES.map(t => ({
  ...t,
  value: formatRate(currentRates.value[t.key]),
  series: history.value.map(s => s.rates[t.key]),
})))

// The gauges read the latest snapshot directly, so they show before the first rate does.
const gaugeTiles = computed(() => {
  const snapshot = latest.value
  const now: Record<GaugeKey, number> = {
    connections: snapshot?.activeConnections ?? 0,
    links: snapshot?.totals.activeLinks ?? 0,
    activeMessages: snapshot?.totals.activeMessages ?? 0,
    scheduledMessages: snapshot?.totals.scheduledMessages ?? 0,
    deadLetterMessages: snapshot?.totals.deadLetterMessages ?? 0,
  }
  return GAUGE_TILES.map(t => ({
    ...t,
    value: formatCount(now[t.key]),
    series: history.value.map(s => s[t.key]),
  }))
})
</script>

<template>
  <div class="metrics-page">
    <div class="entity-header">
      <div class="title-row">
        <span class="name">Metrics</span>
        <span class="type-badge"><Activity :size="11" />all namespaces</span>
      </div>
      <div class="subtitle">
        Live from the emulator's meter, polled every 2s; sparklines cover the last 5 minutes.
        <span v-if="error" class="error">Not updating: {{ error }}</span>
      </div>
    </div>

    <div class="body">
      <section>
        <h2>Rates <span class="hint">per second</span></h2>
        <div class="tiles">
          <MetricTile
            v-for="t in rateTiles" :key="t.key"
            :label="t.label" :value="t.value" unit="/s" :series="t.series" :color="t.color"
          />
        </div>
      </section>

      <section>
        <h2>Now</h2>
        <div class="tiles">
          <MetricTile
            v-for="t in gaugeTiles" :key="t.key"
            :label="t.label" :value="t.value" :series="t.series" :color="t.color"
          />
        </div>
      </section>

      <section>
        <h2>By namespace <span class="hint">click a row to open it; connections are not tied to a namespace, so only the total is shown</span></h2>
        <div class="table-wrap">
          <NamespaceMetricsTable :rows="rows" @open="ns => emit('openNamespace', ns)" />
        </div>
      </section>
    </div>
  </div>
</template>

<style scoped>
.metrics-page { flex: 1; display: flex; flex-direction: column; min-width: 0; background: var(--bg-base); }
.entity-header { padding: 12px 14px; border-bottom: 1px solid var(--dark-border); background: var(--dark); }
.title-row { display: flex; align-items: center; gap: 8px; }
.name { color: var(--dark-text); font-weight: 700; font-size: 14px; }
.type-badge {
  background: var(--blue); color: #fff; padding: 2px 8px; border-radius: 4px; font-size: 10px;
  font-weight: 600; text-transform: uppercase; opacity: 0.85; display: inline-flex; align-items: center; gap: 4px;
}
.subtitle { font-size: 10px; color: var(--dark-text-muted); margin-top: 2px; }
.error { color: var(--red); margin-left: 8px; font-weight: 600; }
.body { flex: 1; overflow-y: auto; padding: 14px 16px 24px; display: flex; flex-direction: column; gap: 18px; }
h2 { font-size: 12px; font-weight: 700; color: var(--text-dim); margin: 0 0 8px; }
.hint { font-weight: 400; color: var(--text-muted); font-size: 10px; margin-left: 6px; }
.tiles { display: grid; grid-template-columns: repeat(auto-fill, minmax(180px, 1fr)); gap: 10px; }
.tiles :deep(.sparkline) { width: 100%; }
.table-wrap { background: var(--bg-mantle); border: 1px solid var(--border); border-radius: 8px; overflow: auto; }
</style>
