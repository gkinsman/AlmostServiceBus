<script setup lang="ts">
import { computed, useTemplateRef, watch } from 'vue'
import { Activity, ChevronRight, ArrowRight } from 'lucide-vue-next'
import MetricTile from './MetricTile.vue'
import TimeSeriesChart, { type ChartSeries } from './TimeSeriesChart.vue'
import NamespaceMetricsTable from './NamespaceMetricsTable.vue'
import { useBrokerMetrics, type RateKey, type Sample } from '../../composables/useBrokerMetrics'
import { formatCount, formatRate } from '../../utils/format'

const props = defineProps<{
  /** One namespace's metrics, or null for all of them. */
  namespace: string | null
}>()
const emit = defineEmits<{
  /** Show one namespace's metrics (null: all namespaces). */
  drill: [namespace: string | null]
  /** Leave the Metrics page for the namespace's entities. */
  browseEntities: [namespace: string]
}>()

const { latest, rows, history, error } = useBrokerMetrics(() => props.namespace)

// Drilling in or out is a new page: start it at the top.
const bodyEl = useTemplateRef<HTMLElement>('body')
watch(() => props.namespace, () => bodyEl.value?.scrollTo({ top: 0 }))

// Categorical slots for the dark surface, in fixed order (validated: every adjacent pair clears
// the colour-vision checks). Each chart takes them from slot 1, so a colour names a series only
// within its own chart, beside its legend.
const SLOTS = ['#338ced', '#e76624', '#00a888', '#d28e05', '#e24d8b'] as const

interface SeriesSpec { key: string; label: string; pick: (s: Sample) => number }

const RATE_SERIES: (SeriesSpec & { key: RateKey })[] = [
  { key: 'sent', label: 'Sent', pick: s => s.rates.sent },
  { key: 'delivered', label: 'Delivered', pick: s => s.rates.delivered },
  { key: 'completed', label: 'Completed', pick: s => s.rates.completed },
  { key: 'abandoned', label: 'Abandoned', pick: s => s.rates.abandoned },
  { key: 'deadLettered', label: 'Dead-lettered', pick: s => s.rates.deadLettered },
]
const HELD_SERIES: SeriesSpec[] = [
  { key: 'active', label: 'Active', pick: s => s.activeMessages },
  { key: 'scheduled', label: 'Scheduled', pick: s => s.scheduledMessages },
  { key: 'deadLetter', label: 'Dead-letter', pick: s => s.deadLetterMessages },
]
const CONNECTIONS: SeriesSpec = { key: 'connections', label: 'Connections', pick: s => s.activeConnections ?? 0 }
const LINKS: SeriesSpec = { key: 'links', label: 'Links', pick: s => s.activeLinks }

// Connections open before their namespace is known, so they belong to none: a namespace's view
// leaves them out rather than show the overall count as if it were the namespace's.
const linkSeriesSpecs = computed(() => (props.namespace ? [LINKS] : [CONNECTIONS, LINKS]))

// The namespace on show: its row, or the totals. Names match as the emulator's do.
const current = computed(() => {
  if (!props.namespace) return latest.value?.totals ?? null
  const wanted = props.namespace.toLowerCase()
  return rows.value.find(r => r.name.toLowerCase() === wanted) ?? null
})
const unknownNamespace = computed(() => props.namespace !== null && latest.value !== null && current.value === null)

const times = computed(() => history.value.map(s => s.at))
const toSeries = (specs: readonly SeriesSpec[]): ChartSeries[] => specs.map((spec, i) => ({
  key: spec.key, label: spec.label, color: SLOTS[i], values: history.value.map(spec.pick),
}))
const rateSeries = computed(() => toSeries(RATE_SERIES))
const heldSeries = computed(() => toSeries(HELD_SERIES))
const linkSeries = computed(() => toSeries(linkSeriesSpecs.value))

// Every chart shows the same window, ending at the emulator's latest reading.
const end = computed(() => (latest.value ? Date.parse(latest.value.timestamp) : Date.now()))
const windowMs = computed(() => latest.value?.windowMs || 5 * 60_000)
const start = computed(() => end.value - windowMs.value)
const gapMs = computed(() => (latest.value?.intervalMs || 2000) * 2.5)
const intervalSeconds = computed(() => (latest.value?.intervalMs ?? 2000) / 1000)
const windowLabel = computed(() => `${Math.round(windowMs.value / 60_000)} minutes`)
const scope = computed(() => (props.namespace ? 'this namespace' : 'all namespaces'))

// Tiles: rates over the last interval; counts as of the latest reading.
const rateTiles = computed(() => RATE_SERIES.map((s, i) => ({
  key: s.key, label: s.label, color: SLOTS[i], value: formatRate(current.value?.rates[s.key] ?? 0),
})))
const heldTiles = computed(() => {
  const m = current.value
  const now = [m?.activeMessages ?? 0, m?.scheduledMessages ?? 0, m?.deadLetterMessages ?? 0]
  return HELD_SERIES.map((s, i) => ({ key: s.key, label: s.label, color: SLOTS[i], value: formatCount(now[i]) }))
})
const linkTiles = computed(() => linkSeriesSpecs.value.map((s, i) => ({
  key: s.key, label: s.label, color: SLOTS[i],
  value: formatCount(s.key === 'connections' ? latest.value?.activeConnections ?? 0 : current.value?.activeLinks ?? 0),
})))
</script>

<template>
  <div class="metrics-page">
    <div class="entity-header">
      <nav class="crumbs" aria-label="Metrics">
        <template v-if="namespace">
          <a href="#/metrics" class="crumb-link" @click.prevent="emit('drill', null)">All namespaces</a>
          <ChevronRight :size="12" class="crumb-sep" aria-hidden="true" />
          <span class="crumb-here" aria-current="page">{{ namespace }}</span>
        </template>
        <span v-else class="crumb-here" aria-current="page">Metrics</span>
      </nav>
      <div class="title-row">
        <span class="name">{{ namespace ?? 'All namespaces' }}</span>
        <span class="type-badge"><Activity :size="11" />{{ namespace ? 'namespace' : 'metrics' }}</span>
        <button
          v-if="namespace && !unknownNamespace" type="button" class="entities-link"
          :title="`Browse the queues and topics of ${namespace}`" @click="emit('browseEntities', namespace)"
        >Browse entities<ArrowRight :size="11" /></button>
      </div>
      <div class="subtitle">
        Sampled by the emulator every {{ intervalSeconds }}s; charts cover the last {{ windowLabel }}.
        Hover a chart (or focus it and use the arrow keys) to read exact values; click a legend entry to hide a series.
        <span v-if="error" class="error">Not updating: {{ error }}</span>
      </div>
    </div>

    <div v-if="unknownNamespace" class="body">
      <p class="missing">
        The emulator has no namespace called <strong>{{ namespace }}</strong>.
        <a href="#/metrics" @click.prevent="emit('drill', null)">See all namespaces</a>
      </p>
    </div>

    <div v-else ref="body" class="body">
      <div class="tile-groups" :class="{ single: namespace }">
        <section class="tile-group rates">
          <h2>Message rates</h2>
          <div class="tiles">
            <MetricTile v-for="t in rateTiles" :key="t.key" :label="t.label" :value="t.value" unit="/s" :color="t.color" />
          </div>
        </section>
        <section class="tile-group held">
          <h2>Messages held</h2>
          <div class="tiles">
            <MetricTile v-for="t in heldTiles" :key="t.key" :label="t.label" :value="t.value" :color="t.color" />
          </div>
        </section>
        <section class="tile-group conns">
          <h2>{{ namespace ? 'Links' : 'Connections' }}</h2>
          <div class="tiles">
            <MetricTile v-for="t in linkTiles" :key="t.key" :label="t.label" :value="t.value" :color="t.color" />
          </div>
        </section>
      </div>

      <TimeSeriesChart
        title="Message rates" :unit="`messages per second, ${scope}`"
        :times="times" :series="rateSeries" :start="start" :end="end" :gap-ms="gapMs"
        :height="260" :format="formatRate"
      />

      <div class="chart-row">
        <TimeSeriesChart
          title="Messages held" unit="in queues and subscriptions"
          :times="times" :series="heldSeries" :start="start" :end="end" :gap-ms="gapMs"
          :height="210" :format="formatCount"
        />
        <TimeSeriesChart
          :title="namespace ? 'Links' : 'Connections and links'"
          :unit="namespace ? 'on connections authenticated to this namespace' : ''"
          :times="times" :series="linkSeries" :start="start" :end="end" :gap-ms="gapMs"
          :height="210" :format="formatCount"
        />
      </div>
      <p v-if="namespace" class="note">
        Connections aren't counted per namespace: a connection opens before its token names one.
        <a href="#/metrics" @click.prevent="emit('drill', null)">All namespaces</a> shows the total.
      </p>

      <section v-if="!namespace">
        <h2>
          By namespace
          <span class="hint">rates over the last {{ intervalSeconds }}s · click a row for that namespace's charts ·
            connections aren't tied to a namespace, so only the total is shown</span>
        </h2>
        <div class="table-wrap">
          <NamespaceMetricsTable :rows="rows" @open="ns => emit('drill', ns)" />
        </div>
      </section>
    </div>
  </div>
</template>

<style scoped>
.metrics-page {
  /* Chart chrome for the dark surface (shared with the tiles, charts and table below). */
  --chart-page: #151619;
  --chart-surface: var(--dark);
  --chart-tooltip: var(--dark-surface);
  --chart-border: rgba(255, 255, 255, 0.08);
  --chart-grid: #2c2f35;
  --chart-axis: #474b53;
  --chart-ink: var(--dark-text);
  --chart-ink-2: #9aa0a9;
  --chart-ink-3: #6b7079;

  flex: 1; display: flex; flex-direction: column; min-width: 0; background: var(--chart-page); color: var(--chart-ink);
}
.entity-header { padding: 10px 16px 12px; border-bottom: 1px solid var(--dark-border); background: var(--dark); }
.crumbs { display: flex; align-items: center; gap: 4px; font-size: 10px; color: var(--chart-ink-2); margin-bottom: 3px; }
.crumb-link { color: var(--blue); text-decoration: none; font-weight: 600; }
.crumb-link:hover { text-decoration: underline; }
.crumb-sep { color: var(--chart-ink-3); }
.crumb-here { color: var(--chart-ink-2); }
.title-row { display: flex; align-items: center; gap: 8px; min-width: 0; }
.name { color: var(--dark-text); font-weight: 700; font-size: 14px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.type-badge {
  background: var(--blue); color: #fff; padding: 2px 8px; border-radius: 4px; font-size: 10px; flex-shrink: 0;
  font-weight: 600; text-transform: uppercase; opacity: 0.85; display: inline-flex; align-items: center; gap: 4px;
}
.entities-link {
  margin-left: auto; flex-shrink: 0; display: inline-flex; align-items: center; gap: 4px;
  background: none; color: var(--chart-ink-2); font-size: 11px; padding: 3px 6px; border-radius: 5px;
}
.entities-link:hover { color: var(--chart-ink); background: rgba(255, 255, 255, 0.06); }
.entities-link:focus-visible { outline: 2px solid var(--blue); outline-offset: 1px; }
.subtitle { font-size: 10px; color: var(--chart-ink-2); margin-top: 3px; }
.error { color: #eb6263; margin-left: 8px; font-weight: 600; }

.body { flex: 1; overflow-y: auto; padding: 14px 16px 24px; display: flex; flex-direction: column; gap: 14px; }
h2 { font-size: 11px; font-weight: 700; color: var(--chart-ink-2); margin: 0 0 6px; text-transform: uppercase; letter-spacing: 0.04em; }
.hint { font-weight: 400; text-transform: none; letter-spacing: 0; color: var(--chart-ink-3); margin-left: 6px; }
.note { font-size: 10px; color: var(--chart-ink-3); margin-top: -6px; }
.note a, .missing a { color: var(--blue); }
.missing { font-size: 12px; color: var(--chart-ink-2); }

/* Three groups of tiles, one per chart, on one line when there is room. */
.tile-groups { display: grid; grid-template-columns: 5fr 3fr 2fr; gap: 14px; }
.tile-groups.single { grid-template-columns: 5fr 3fr 1fr; }
.tiles { display: grid; gap: 8px; grid-auto-flow: column; grid-auto-columns: minmax(0, 1fr); }
@media (max-width: 1500px) {
  .tile-groups, .tile-groups.single { grid-template-columns: 1fr 1fr; }
  .rates { grid-column: 1 / -1; }
}

.chart-row { display: grid; grid-template-columns: 3fr 2fr; gap: 14px; }
@media (max-width: 1100px) {
  .chart-row { grid-template-columns: 1fr; }
}

.table-wrap { background: var(--chart-surface); border: 1px solid var(--chart-border); border-radius: 10px; overflow: auto; }
.body::-webkit-scrollbar { width: 8px; }
.body::-webkit-scrollbar-thumb { background: #33363c; border-radius: 4px; }
</style>
