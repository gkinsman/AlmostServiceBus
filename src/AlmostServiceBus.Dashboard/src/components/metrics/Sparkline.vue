<script setup lang="ts">
import { computed } from 'vue'

const props = withDefaults(defineProps<{
  /** Oldest first. */
  values: readonly number[]
  color?: string
  width?: number
  height?: number
}>(), { color: 'var(--blue)', width: 160, height: 32 })

// Scaled to the window's own peak, floored at 1 so a quiet series sits on the baseline
// instead of magnifying noise.
const points = computed(() => {
  const { values, width, height } = props
  if (values.length < 2) return ''
  const peak = Math.max(1, ...values)
  const step = width / (values.length - 1)
  return values
    .map((v, i) => `${(i * step).toFixed(1)},${(height - 1 - (v / peak) * (height - 2)).toFixed(1)}`)
    .join(' ')
})

const area = computed(() => points.value && `0,${props.height} ${points.value} ${props.width},${props.height}`)
</script>

<template>
  <svg class="sparkline" :viewBox="`0 0 ${width} ${height}`" :width="width" :height="height" preserveAspectRatio="none" aria-hidden="true">
    <template v-if="points">
      <polygon class="sparkline-area" :points="area" :fill="color" />
      <polyline class="sparkline-line" :points="points" :stroke="color" />
    </template>
    <line v-else class="sparkline-empty" x1="0" :y1="height - 1" :x2="width" :y2="height - 1" />
  </svg>
</template>

<style scoped>
.sparkline { display: block; width: 100%; }
.sparkline-area { opacity: 0.12; }
.sparkline-line { fill: none; stroke-width: 1.5; vector-effect: non-scaling-stroke; stroke-linejoin: round; }
.sparkline-empty { stroke: var(--border); stroke-width: 1; stroke-dasharray: 3 3; vector-effect: non-scaling-stroke; }
</style>
