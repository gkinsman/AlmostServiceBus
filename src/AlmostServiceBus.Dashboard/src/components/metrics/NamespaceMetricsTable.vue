<script setup lang="ts">
import type { RateKey } from '../../composables/useBrokerMetrics'
import type { NamespaceMetrics } from '../../types'
import { formatCount, formatRate } from '../../utils/format'

defineProps<{ rows: readonly NamespaceMetrics[] }>()
const emit = defineEmits<{ open: [namespace: string] }>()

const rateColumns: { key: RateKey; label: string }[] = [
  { key: 'sent', label: 'Sent/s' },
  { key: 'delivered', label: 'Delivered/s' },
  { key: 'completed', label: 'Completed/s' },
  { key: 'abandoned', label: 'Abandoned/s' },
  { key: 'deadLettered', label: 'Dead-lettered/s' },
]
</script>

<template>
  <table class="ns-table">
    <thead>
      <tr>
        <th class="name-col">Namespace</th>
        <th v-for="c in rateColumns" :key="c.key">{{ c.label }}</th>
        <th>Links</th>
        <th>Active</th>
        <th>Scheduled</th>
        <th>Dead-letter</th>
      </tr>
    </thead>
    <tbody>
      <tr v-if="rows.length === 0">
        <td class="empty" :colspan="rateColumns.length + 5">No namespaces yet</td>
      </tr>
      <tr
        v-for="row in rows" :key="row.name"
        tabindex="0" :title="`Show the metrics of ${row.name}`"
        @click="emit('open', row.name)"
        @keydown.enter="emit('open', row.name)"
      >
        <td class="name-col">{{ row.name }}</td>
        <td v-for="c in rateColumns" :key="c.key" :class="{ zero: row.rates[c.key] === 0 }">
          {{ formatRate(row.rates[c.key]) }}
        </td>
        <td :class="{ zero: row.activeLinks === 0 }">{{ formatCount(row.activeLinks) }}</td>
        <td :class="{ zero: row.activeMessages === 0 }">{{ formatCount(row.activeMessages) }}</td>
        <td :class="{ zero: row.scheduledMessages === 0 }">{{ formatCount(row.scheduledMessages) }}</td>
        <td :class="{ zero: row.deadLetterMessages === 0, warn: row.deadLetterMessages > 0 }">
          {{ formatCount(row.deadLetterMessages) }}
        </td>
      </tr>
    </tbody>
  </table>
</template>

<style scoped>
.ns-table { width: 100%; border-collapse: collapse; font-size: 11px; font-variant-numeric: tabular-nums; }
th {
  position: sticky; top: 0; background: var(--chart-surface); color: var(--chart-ink-2);
  font-weight: 600; font-size: 10px; text-transform: uppercase; letter-spacing: 0.03em;
  padding: 8px 10px; text-align: right; border-bottom: 1px solid var(--chart-axis); white-space: nowrap;
}
td { padding: 7px 10px; text-align: right; border-bottom: 1px solid var(--chart-grid); color: var(--chart-ink); white-space: nowrap; }
tbody tr:last-child td { border-bottom: none; }
.name-col { text-align: left; max-width: 320px; overflow: hidden; text-overflow: ellipsis; font-weight: 600; }
tbody tr { cursor: pointer; transition: background 0.1s; }
tbody tr:hover, tbody tr:focus-visible { background: rgba(255, 255, 255, 0.05); outline: none; }
td.zero { color: var(--chart-ink-3); }
td.warn { font-weight: 700; }
td.empty { text-align: center; color: var(--chart-ink-2); cursor: default; }
</style>
