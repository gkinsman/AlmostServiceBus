<script setup lang="ts">
import { computed, shallowRef, useTemplateRef } from 'vue'
import { useElementWidth } from '../../composables/useElementWidth'
import { formatClock, formatClockSeconds, minuteTicks, nearestIndex, niceTicks } from '../../utils/chart'

export interface ChartSeries {
  key: string
  label: string
  /** A categorical slot, in the chart's fixed order. */
  color: string
  /** One value per entry of `times`. */
  values: readonly number[]
}

const props = withDefaults(defineProps<{
  title: string
  unit?: string
  /** Sample times (ms since epoch), ascending. */
  times: readonly number[]
  series: readonly ChartSeries[]
  /** The time axis: the same window on every chart, so they line up. */
  start: number
  end: number
  /** A step longer than this between samples is a gap, drawn as a break in the line. */
  gapMs: number
  height?: number
  format: (value: number) => string
}>(), { unit: '', height: 220 })

const MARGIN = { top: 10, right: 14, bottom: 24, left: 48 }

const plotEl = useTemplateRef<HTMLDivElement>('plot')
const width = useElementWidth(plotEl)

// Series the reader switched off in the legend; at least one always stays on.
const hidden = shallowRef<ReadonlySet<string>>(new Set())
function toggle(key: string) {
  const next = new Set(hidden.value)
  if (next.has(key)) next.delete(key)
  else if (props.series.length - next.size > 1) next.add(key)
  hidden.value = next
}
const visible = computed(() => props.series.filter(s => !hidden.value.has(s.key)))

const plotWidth = computed(() => Math.max(0, width.value - MARGIN.left - MARGIN.right))
const plotHeight = computed(() => props.height - MARGIN.top - MARGIN.bottom)

const yTicks = computed(() => niceTicks(Math.max(0, ...visible.value.flatMap(s => s.values))))
const yMax = computed(() => yTicks.value[yTicks.value.length - 1])
const xTicks = computed(() => minuteTicks(props.start, props.end))

const x = (t: number) => MARGIN.left + ((t - props.start) / (props.end - props.start || 1)) * plotWidth.value
const y = (v: number) => MARGIN.top + plotHeight.value - (v / (yMax.value || 1)) * plotHeight.value

// One path per series; a missed sample (the emulator restarted) lifts the pen.
const paths = computed(() => visible.value.map(s => {
  let d = ''
  props.times.forEach((t, i) => {
    const gap = i === 0 || t - props.times[i - 1] > props.gapMs
    d += `${gap ? 'M' : 'L'}${x(t).toFixed(1)},${y(s.values[i] ?? 0).toFixed(1)}`
  })
  return { key: s.key, color: s.color, d }
}))

// ── Hover and keyboard: a crosshair that snaps to the nearest sample ──
const index = shallowRef(-1)
const active = computed(() => (index.value >= 0 && index.value < props.times.length ? index.value : -1))

function onPointerMove(event: PointerEvent) {
  const bounds = (event.currentTarget as SVGElement).getBoundingClientRect()
  const px = event.clientX - bounds.left
  const t = props.start + ((px - MARGIN.left) / (plotWidth.value || 1)) * (props.end - props.start)
  const i = nearestIndex(props.times, t)
  // Over a stretch with no samples (before the emulator started), show nothing rather than
  // jumping to a sample minutes away.
  index.value = i >= 0 && Math.abs(props.times[i] - t) <= props.gapMs ? i : -1
}

function onKeyDown(event: KeyboardEvent) {
  const last = props.times.length - 1
  if (last < 0) return
  if (event.key === 'ArrowLeft') index.value = Math.max(0, (active.value < 0 ? last : active.value) - 1)
  else if (event.key === 'ArrowRight') index.value = Math.min(last, active.value < 0 ? last : active.value + 1)
  else if (event.key === 'Home') index.value = 0
  else if (event.key === 'End') index.value = last
  else if (event.key === 'Escape') index.value = -1
  else return
  event.preventDefault()
}

const crosshairX = computed(() => (active.value < 0 ? 0 : x(props.times[active.value])))

// The tooltip sits beside the crosshair and flips to its left past the middle of the chart.
const tooltipStyle = computed(() => {
  const cx = crosshairX.value
  return cx > width.value * 0.55
    ? { right: `${width.value - cx + 12}px`, top: `${MARGIN.top}px` }
    : { left: `${cx + 12}px`, top: `${MARGIN.top}px` }
})

const summary = computed(() => {
  const last = props.times.length - 1
  if (last < 0) return `${props.title}: no samples yet`
  const unit = props.unit ? ` (${props.unit})` : ''
  return `${props.title}${unit}. Latest: ` +
    props.series.map(s => `${s.label} ${props.format(s.values[last] ?? 0)}`).join(', ')
})
</script>

<template>
  <figure class="chart">
    <figcaption class="chart-head">
      <span class="chart-title">{{ title }}<span v-if="unit" class="chart-unit">{{ unit }}</span></span>
      <!-- One series needs no legend: the title names it. -->
      <div v-if="series.length > 1" class="legend" role="group" :aria-label="`${title} series`">
        <button
          v-for="s in series" :key="s.key" type="button" class="legend-item"
          :class="{ off: hidden.has(s.key) }" :aria-pressed="!hidden.has(s.key)"
          :title="hidden.has(s.key) ? `Show ${s.label}` : `Hide ${s.label}`"
          @click="toggle(s.key)"
        >
          <span class="key" :style="{ background: s.color }" />{{ s.label }}
        </button>
      </div>
    </figcaption>

    <div ref="plot" class="plot" :style="{ height: `${height}px` }">
      <svg
        v-if="width > 0" :width="width" :height="height" role="img" :aria-label="summary"
        tabindex="0" @pointermove="onPointerMove" @pointerleave="index = -1"
        @keydown="onKeyDown" @blur="index = -1"
      >
        <g class="grid">
          <line
            v-for="v in yTicks" :key="`g${v}`"
            :x1="MARGIN.left" :x2="MARGIN.left + plotWidth" :y1="y(v)" :y2="y(v)"
            :class="{ baseline: v === 0 }"
          />
        </g>
        <g class="axis">
          <text v-for="v in yTicks" :key="`y${v}`" :x="MARGIN.left - 8" :y="y(v)" text-anchor="end" dominant-baseline="middle">
            {{ format(v) }}
          </text>
          <text v-for="t in xTicks" :key="`x${t}`" :x="x(t)" :y="height - 6" text-anchor="middle">{{ formatClock(t) }}</text>
        </g>

        <path v-for="p in paths" :key="p.key" class="line" :d="p.d" :stroke="p.color" />

        <g v-if="active >= 0" class="hover">
          <line class="crosshair" :x1="crosshairX" :x2="crosshairX" :y1="MARGIN.top" :y2="MARGIN.top + plotHeight" />
          <circle
            v-for="s in visible" :key="s.key" class="dot"
            :cx="crosshairX" :cy="y(s.values[active] ?? 0)" r="4" :fill="s.color"
          />
        </g>
        <!-- The whole plot is the hover target: the reader aims at a time, not a 2px line. -->
        <rect class="hit" :x="MARGIN.left" :y="MARGIN.top" :width="plotWidth" :height="plotHeight" />
      </svg>

      <p v-if="times.length === 0" class="empty">Collecting the first samples…</p>

      <div v-if="active >= 0" class="tooltip" :style="tooltipStyle" aria-hidden="true">
        <div class="tooltip-time">{{ formatClockSeconds(times[active]) }}</div>
        <div v-for="s in series" :key="s.key" class="tooltip-row" :class="{ off: hidden.has(s.key) }">
          <span class="tooltip-key" :style="{ background: s.color }" />
          <strong>{{ format(s.values[active] ?? 0) }}</strong>
          <span class="tooltip-label">{{ s.label }}</span>
        </div>
      </div>
    </div>
  </figure>
</template>

<style scoped>
.chart { margin: 0; background: var(--chart-surface); border: 1px solid var(--chart-border); border-radius: 10px; padding: 12px 14px 8px; min-width: 0; }
.chart-head { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 6px 16px; margin-bottom: 6px; }
.chart-title { font-size: 12px; font-weight: 700; color: var(--chart-ink); }
.chart-unit { font-weight: 400; color: var(--chart-ink-2); margin-left: 6px; }

.legend { display: flex; flex-wrap: wrap; gap: 2px; }
.legend-item {
  display: inline-flex; align-items: center; gap: 6px; background: none; color: var(--chart-ink-2);
  font-size: 11px; padding: 3px 8px; border-radius: 5px;
}
.legend-item:hover { background: rgba(255, 255, 255, 0.06); color: var(--chart-ink); }
.legend-item:focus-visible { outline: 2px solid var(--blue); outline-offset: 1px; }
.legend-item.off { opacity: 0.45; }
.legend-item.off .key { background: transparent !important; outline: 1.5px solid var(--chart-ink-2); outline-offset: -1.5px; }
.key { width: 14px; height: 2px; border-radius: 1px; flex-shrink: 0; }

.plot { position: relative; width: 100%; }
svg { display: block; outline: none; touch-action: none; }
svg:focus-visible { outline: 2px solid var(--blue); outline-offset: 2px; border-radius: 4px; }
.grid line { stroke: var(--chart-grid); stroke-width: 1; shape-rendering: crispEdges; }
.grid line.baseline { stroke: var(--chart-axis); }
.axis text { fill: var(--chart-ink-2); font-size: 10px; font-variant-numeric: tabular-nums; }
.line { fill: none; stroke-width: 2; stroke-linejoin: round; stroke-linecap: round; }
.crosshair { stroke: var(--chart-ink-2); stroke-width: 1; stroke-dasharray: 3 3; }
.dot { stroke: var(--chart-surface); stroke-width: 2; }
.hit { fill: transparent; cursor: crosshair; }

.empty {
  position: absolute; inset: 0; display: flex; align-items: center; justify-content: center;
  font-size: 11px; color: var(--chart-ink-2); pointer-events: none;
}

.tooltip {
  position: absolute; pointer-events: none; z-index: 2; min-width: 120px;
  background: var(--chart-tooltip); border: 1px solid var(--chart-border); border-radius: 6px;
  padding: 7px 10px; box-shadow: 0 6px 20px rgba(0, 0, 0, 0.45);
}
.tooltip-time { font-size: 10px; color: var(--chart-ink-2); margin-bottom: 4px; font-variant-numeric: tabular-nums; }
.tooltip-row { display: flex; align-items: center; gap: 7px; font-size: 11px; line-height: 1.7; }
.tooltip-row strong { color: var(--chart-ink); font-variant-numeric: tabular-nums; min-width: 28px; text-align: right; }
.tooltip-row.off { opacity: 0.45; }
.tooltip-key { width: 12px; height: 2px; border-radius: 1px; flex-shrink: 0; }
.tooltip-label { color: var(--chart-ink-2); }
</style>
