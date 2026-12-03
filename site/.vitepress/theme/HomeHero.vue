<script setup lang="ts">
/**
 * Replaces VitePress's VPHomeHero (aliased in config.mts). Reads the same `hero` frontmatter, plus
 * `hero.command` and `hero.commandNote`. Below the copy, the raft laid flat: three stalks with node
 * cuts at 40 / 60 / 40 % (the logo on its side), running off both edges; the middle stalk carries
 * the first command and its copy button.
 */
import { ref } from 'vue'
import { useData, withBase } from 'vitepress'
import AgentPrompt from './AgentPrompt.vue'
import BrandIcon from './BrandIcon.vue'

const { frontmatter: fm } = useData()
const href = (link: string) => (/^[a-z]+:/i.test(link) ? link : withBase(link))

const copied = ref(false)
let timer: ReturnType<typeof setTimeout> | undefined
async function copy() {
  try {
    await navigator.clipboard.writeText(fm.value.hero.command)
  } catch {
    return // no clipboard (insecure context, denied): the command stays selectable
  }
  copied.value = true
  clearTimeout(timer)
  timer = setTimeout(() => (copied.value = false), 2000)
}
</script>

<template>
  <section v-if="fm.hero" class="bb-hero">
    <div class="bb-hero-copy">
      <p v-if="fm.hero.name" class="bb-hero-name"><span>[</span>&nbsp;{{ fm.hero.name }}&nbsp;<span>]</span></p>
      <h1 class="bb-hero-title">{{ fm.hero.text }}</h1>
      <p v-if="fm.hero.tagline" class="bb-hero-tagline">{{ fm.hero.tagline }}</p>
      <div class="bb-hero-actions">
        <template v-for="a in fm.hero.actions" :key="a.link">
          <a v-if="a.theme === 'brand'" class="bb-btn bb-btn--primary bb-btn--split" :href="href(a.link)">
            <span>{{ a.text }}</span><span><BrandIcon name="arrow" :size="16" /></span>
          </a>
          <a v-else class="bb-btn" :href="href(a.link)">
            <BrandIcon v-if="a.icon" :name="a.icon" :size="16" />{{ a.text }}
          </a>
        </template>
        <AgentPrompt />
      </div>
    </div>

    <div v-if="fm.hero.command" class="bb-raft">
      <div class="bb-stalk" aria-hidden="true"><i /><i /></div>
      <div class="bb-stalk bb-raft-mid">
        <code><span class="bb-raft-prompt" aria-hidden="true">$ </span>{{ fm.hero.command }}</code>
        <button type="button" class="bb-raft-copy" :aria-label="copied ? 'Copied' : 'Copy the command'" @click="copy">
          <BrandIcon name="copy" :size="18" /><span class="bb-raft-copy-label">{{ copied ? 'Copied' : 'Copy' }}</span>
          <span class="sr-only" aria-live="polite">{{ copied ? 'Command copied' : '' }}</span>
        </button>
      </div>
      <div class="bb-stalk" aria-hidden="true"><i /><i /></div>
    </div>
    <p v-if="fm.hero.commandNote" class="bb-raft-note">{{ fm.hero.commandNote }}</p>
  </section>
</template>
