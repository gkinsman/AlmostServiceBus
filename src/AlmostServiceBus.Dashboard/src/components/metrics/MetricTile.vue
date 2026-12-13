<script setup lang="ts">
import Sparkline from './Sparkline.vue'

withDefaults(defineProps<{
  label: string
  /** Already formatted. */
  value: string
  unit?: string
  /** The last few minutes, oldest first. */
  series: readonly number[]
  color?: string
}>(), { unit: '', color: 'var(--blue)' })
</script>

<template>
  <div class="tile">
    <div class="tile-label">{{ label }}</div>
    <div class="tile-value">
      {{ value }}<span v-if="unit" class="tile-unit">{{ unit }}</span>
    </div>
    <Sparkline class="tile-spark" :values="series" :color="color" />
  </div>
</template>

<style scoped>
.tile {
  background: var(--bg-mantle); border: 1px solid var(--border); border-radius: 8px;
  padding: 10px 12px 8px; display: flex; flex-direction: column; gap: 2px; min-width: 0;
}
.tile-label { font-size: 10px; font-weight: 600; letter-spacing: 0.04em; text-transform: uppercase; color: var(--text-muted); }
.tile-value { font-size: 22px; font-weight: 700; color: var(--text); font-variant-numeric: tabular-nums; line-height: 1.2; }
.tile-unit { font-size: 11px; font-weight: 500; color: var(--text-muted); margin-left: 3px; }
.tile-spark { margin-top: 4px; }
</style>
