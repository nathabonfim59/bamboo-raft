<script setup lang="ts">
/** Above a page's title: the sidebar group the page belongs to, with that group's brand icon. */
import { computed } from 'vue'
import { useData } from 'vitepress'
import { useSidebar } from 'vitepress/theme'
import BrandIcon from './BrandIcon.vue'

const icons: Record<string, string> = {
  'Start here': 'start',
  'Use sandboxes': 'sandbox',
  'Work with agents': 'guest',
  'Run the server': 'server',
  'Run the nodes': 'nodes',
  'Provision hosts': 'machine-size',
  Develop: 'terminal',
  'HTTP API reference': 'api',
  'Go API reference': 'docs',
}

const { page } = useData()
const { sidebarGroups } = useSidebar()
const group = computed(() => {
  const path = '/' + page.value.relativePath.replace(/(index)?\.md$/, '')
  return sidebarGroups.value.find((g) => g.items?.some((item) => item.link === path))?.text
})
</script>

<template>
  <p v-if="group" class="section"><BrandIcon :name="icons[group] ?? 'docs'" :size="20" />{{ group }}</p>
</template>

<style scoped>
.section { display: flex; align-items: center; gap: 9px; margin: 0 0 12px; font-size: 15px; font-weight: 600; line-height: 1.4; color: var(--bb-accent); }
</style>
