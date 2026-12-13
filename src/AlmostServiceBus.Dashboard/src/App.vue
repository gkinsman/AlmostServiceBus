<script setup lang="ts">
import { shallowRef, watch, provide, onUnmounted, onMounted } from 'vue'
import type { MessageInfo, EntityType } from './types'
import EntityTree from './components/EntityTree.vue'
import MessageList from './components/MessageList.vue'
import MessageDetail from './components/MessageDetail.vue'
import MetricsPage from './components/metrics/MetricsPage.vue'
import { useNamespaceSse, sseKey } from './composables/useNamespaceSse'

// '#/metrics' is the metrics page for all namespaces, '#/metrics/<namespace>' for one. Namespaces
// are written without a leading slash ('#ns', '#ns/queue/name'), so a namespace called "metrics"
// still reads as a namespace.
const METRICS_HASH = '#/metrics'
type View = 'browse' | 'metrics'

/** The metrics namespace in the hash (null: all namespaces), or undefined when it isn't a metrics hash. */
function readMetricsHash(): string | null | undefined {
  const hash = location.hash
  if (hash === METRICS_HASH) return null
  if (!hash.startsWith(`${METRICS_HASH}/`)) return undefined
  const ns = decodeURIComponent(hash.slice(METRICS_HASH.length + 1))
  return ns || null
}

function readHash(): { ns: string; entity?: string; type?: EntityType } {
  const hash = location.hash.replace(/^#\/?/, '')
  if (!hash) return { ns: 'default' }
  const parts = hash.split('/')
  // Format: #namespace or #namespace/queue/entityName or #namespace/topic/entityName
  // (a subscription's entityName is itself "topicName/subscriptions/subName")
  const ns = decodeURIComponent(parts[0]) || 'default'
  if (parts.length >= 3) {
    const type = parts[1] as EntityType
    const entity = decodeURIComponent(parts.slice(2).join('/'))
    return { ns, entity, type }
  }
  return { ns }
}

const initialMetrics = readMetricsHash()
const view = shallowRef<View>(initialMetrics !== undefined ? 'metrics' : 'browse')
const metricsNamespace = shallowRef<string | null>(initialMetrics ?? null)
const initial = initialMetrics !== undefined ? { ns: 'default' } : readHash()
const selectedNamespace = shallowRef(initial.ns)
const selectedEntity = shallowRef<string | null>(initial.entity ?? null)
const selectedEntityType = shallowRef<EntityType | null>(initial.type ?? null)
const selectedMessage = shallowRef<MessageInfo | null>(null)

// Sync state → URL hash
function updateHash() {
  if (view.value === 'metrics') {
    location.hash = metricsNamespace.value === null
      ? METRICS_HASH
      : `${METRICS_HASH}/${encodeURIComponent(metricsNamespace.value)}`
    return
  }
  const ns = encodeURIComponent(selectedNamespace.value)
  if (selectedEntity.value && selectedEntityType.value) {
    const entity = encodeURIComponent(selectedEntity.value)
    location.hash = `${ns}/${selectedEntityType.value}/${entity}`
  } else {
    location.hash = ns
  }
}

watch([view, metricsNamespace, selectedNamespace, selectedEntity, selectedEntityType], updateHash)

// Picking a namespace in the sidebar leaves the metrics page.
watch(selectedNamespace, () => { view.value = 'browse' })

// The Metrics page's own navigation: all namespaces, or one.
function showMetrics(ns: string | null) {
  metricsNamespace.value = ns
  view.value = 'metrics'
}

function openNamespace(ns: string) {
  selectedNamespace.value = ns
  selectedEntity.value = null
  selectedEntityType.value = null
  selectedMessage.value = null
  view.value = 'browse'
}

// Sync URL hash → state (browser back/forward)
function onHashChange() {
  const metrics = readMetricsHash()
  if (metrics !== undefined) {
    showMetrics(metrics)
    return
  }
  view.value = 'browse'
  const { ns, entity, type } = readHash()
  if (ns !== selectedNamespace.value) selectedNamespace.value = ns
  selectedEntity.value = entity ?? null
  selectedEntityType.value = type ?? null
  selectedMessage.value = null
}

onMounted(() => window.addEventListener('hashchange', onHashChange))
onUnmounted(() => window.removeEventListener('hashchange', onHashChange))

const sse = useNamespaceSse()
provide(sseKey, sse)

// Connect SSE when namespace changes
watch(selectedNamespace, (ns) => {
  sse.connect(ns)
}, { immediate: true })

onUnmounted(() => sse.disconnect())
</script>

<template>
  <div class="app">
    <EntityTree
      v-model:namespace="selectedNamespace"
      v-model:entity="selectedEntity"
      v-model:entityType="selectedEntityType"
      :metrics-active="view === 'metrics'"
      @select="selectedMessage = null; view = 'browse'"
    />
    <MetricsPage
      v-if="view === 'metrics'" :namespace="metricsNamespace"
      @drill="showMetrics" @browse-entities="openNamespace"
    />
    <template v-else>
    <MessageList
      v-if="selectedEntity"
      :namespace="selectedNamespace"
      :entity="selectedEntity"
      :entity-type="selectedEntityType"
      v-model:selectedMessage="selectedMessage"
      @selectQueue="(q) => { selectedEntity = q; selectedEntityType = 'queue'; selectedMessage = null }"
    />
    <MessageDetail
      v-if="selectedMessage"
      :message="selectedMessage"
    />
    <div v-if="!selectedEntity" class="empty-state">
      <p>Select an entity from the sidebar to browse messages</p>
    </div>
    </template>
  </div>
</template>

<style scoped>
.app {
  display: flex;
  height: 100vh;
  overflow: hidden;
}
.empty-state {
  flex: 1;
  display: flex;
  align-items: center;
  justify-content: center;
  color: var(--text-muted);
}
</style>
