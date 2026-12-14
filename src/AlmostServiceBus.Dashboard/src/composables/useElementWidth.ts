import { onMounted, onUnmounted, shallowRef, type ShallowRef } from 'vue'

/** The element's content width, kept current as it resizes. */
export function useElementWidth(target: Readonly<ShallowRef<HTMLElement | null>>) {
  const width = shallowRef(0)
  let observer: ResizeObserver | undefined

  onMounted(() => {
    observer = new ResizeObserver(([entry]) => { width.value = Math.floor(entry.contentRect.width) })
    if (target.value) observer.observe(target.value)
  })
  onUnmounted(() => observer?.disconnect())

  return width
}
