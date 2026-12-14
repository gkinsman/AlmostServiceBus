<script setup lang="ts">
withDefaults(defineProps<{
  label: string
  /** Already formatted. */
  value: string
  unit?: string
  /** The series colour in the chart below, so the tile and its line read as one. */
  color: string
}>(), { unit: '' })
</script>

<template>
  <div class="tile">
    <div class="tile-label"><span class="key" :style="{ background: color }" />{{ label }}</div>
    <div class="tile-value">{{ value }}<span v-if="unit" class="tile-unit">{{ unit }}</span></div>
  </div>
</template>

<style scoped>
.tile {
  background: var(--chart-surface); border: 1px solid var(--chart-border); border-radius: 8px;
  padding: 8px 12px; display: flex; flex-direction: column; gap: 2px; min-width: 0;
}
.tile-label {
  display: flex; align-items: center; gap: 6px; font-size: 10px; font-weight: 600;
  letter-spacing: 0.04em; text-transform: uppercase; color: var(--chart-ink-2); white-space: nowrap;
}
.key { width: 12px; height: 2px; border-radius: 1px; flex-shrink: 0; }
.tile-value { font-size: 20px; font-weight: 700; color: var(--chart-ink); line-height: 1.2; }
.tile-unit { font-size: 11px; font-weight: 500; color: var(--chart-ink-2); margin-left: 3px; }
</style>
