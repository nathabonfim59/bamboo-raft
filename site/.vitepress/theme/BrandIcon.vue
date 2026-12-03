<script setup lang="ts">
/** One icon from the brand set (icons.ts), drawn in currentColor. Decorative: hidden from screen readers. */
import { computed } from 'vue'
import { icons } from './icons'

const props = withDefaults(defineProps<{ name: string; size?: number }>(), { size: 24 })
const body = computed(() => icons[props.name] ?? '')
</script>

<template>
  <svg
    class="bb-icon" :width="size" :height="size" viewBox="0 0 24 24" aria-hidden="true"
    fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"
    v-html="body"
  />
</template>
