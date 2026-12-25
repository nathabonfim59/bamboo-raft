<script setup lang="ts">
/** Hero action: copies a ready-made install prompt for a coding agent. */
import { ref } from 'vue'
import { withBase } from 'vitepress'
import BrandIcon from './BrandIcon.vue'

const prompt = [
  'Install bamboo-raft for me: self-hosted VMs for AI agents.',
  'Follow https://nathabonfim59.github.io/bamboo-raft/agent-install.md step by step.',
  'Ask me before you run anything on a remote host.',
].join('\n')

const copied = ref(false)
let timer: ReturnType<typeof setTimeout> | undefined

async function copy() {
  try {
    await navigator.clipboard.writeText(prompt)
  } catch {
    // No clipboard (insecure context, denied): open the page with the prompt instead.
    window.location.href = withBase('/agent-install')
    return
  }
  copied.value = true
  clearTimeout(timer)
  timer = setTimeout(() => (copied.value = false), 2000)
}
</script>

<template>
  <div class="agent">
    <button type="button" :title="prompt" @click="copy">
      <BrandIcon :name="copied ? 'check' : 'terminal'" :size="18" />
      {{ copied ? 'Copied, paste it into your agent' : 'Copy prompt for your agent' }}
    </button>
    <a :href="withBase('/agent-install')">What it does</a>
    <span class="sr-only" aria-live="polite">{{ copied ? 'Prompt copied' : '' }}</span>
  </div>
</template>

<style scoped>
.agent { display: flex; flex-wrap: wrap; align-items: center; gap: 0 18px; font-size: 15px; }
button { display: inline-flex; align-items: center; gap: 9px; min-height: 44px; font-size: inherit; font-weight: 550; color: var(--vp-c-text-1); }
button .bb-icon { color: var(--bb-accent); }
button:hover { color: var(--bb-accent); }
a {
  padding: 10px 0;
  color: var(--vp-c-text-2);
  text-decoration: underline;
  text-decoration-color: var(--vp-c-border);
  text-underline-offset: 3px;
}
a:hover { color: var(--bb-accent); }
</style>
