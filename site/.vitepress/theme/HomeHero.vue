<script setup lang="ts">
/**
 * Replaces VitePress's VPHomeHero (aliased in config.mts). Reads the same `hero` frontmatter, plus
 * `hero.command` and `hero.commandNote`. The copy sits on a deep culm field; under it the raft shows
 * what "persistent" means (HomeRaft.vue).
 */
import { ref } from 'vue'
import { useData, withBase } from 'vitepress'
import AgentPrompt from './AgentPrompt.vue'
import BrandIcon from './BrandIcon.vue'
import HomeRaft from './HomeRaft.vue'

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
    <div class="bb-wrap">
      <h1>{{ fm.hero.text }}</h1>
      <div class="intro">
        <div>
          <p class="tagline">{{ fm.hero.tagline }}</p>
          <div class="actions">
            <a
              v-for="a in fm.hero.actions" :key="a.link" class="bb-btn"
              :class="{ 'bb-btn--primary': a.theme === 'brand' }" :href="href(a.link)"
            >{{ a.text }}</a>
            <AgentPrompt />
          </div>
        </div>
        <div v-if="fm.hero.command" class="try">
          <div class="line">
            <code>{{ fm.hero.command }}</code>
            <button type="button" :aria-label="copied ? 'Copied' : 'Copy the command'" @click="copy">
              <BrandIcon :name="copied ? 'check' : 'copy'" :size="18" /><span>{{ copied ? 'Copied' : 'Copy' }}</span>
            </button>
            <span class="sr-only" aria-live="polite">{{ copied ? 'Command copied' : '' }}</span>
          </div>
          <p>{{ fm.hero.commandNote }}</p>
        </div>
      </div>
    </div>
    <HomeRaft />
  </section>
</template>

<style scoped>
/* The same field in both themes, so its roles are set to the brand constants here. */
.bb-hero {
  --bb-accent: var(--bb-leaf);
  --vp-c-text-1: #f9faf7;
  --vp-c-text-2: #c9dccd;
  --vp-c-border: #5d8a69;
  overflow-x: clip;
  padding: clamp(40px, 5vw, 72px) 0 clamp(52px, 5.5vw, 84px);
  background: var(--bb-culm);
  color: var(--vp-c-text-1);
}
h1 {
  max-width: 9.7em;
  margin: 0;
  font-size: clamp(2.6rem, 7vw, 6rem);
  font-weight: 640;
  line-height: 0.98;
  letter-spacing: -0.04em;
}
.intro { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 27em); align-items: start; gap: 32px 72px; margin-top: clamp(22px, 2.6vw, 36px); }
.tagline { max-width: 36em; margin: 0; font-size: clamp(1.05rem, 1.35vw, 1.2rem); line-height: 1.55; color: var(--vp-c-text-2); text-wrap: pretty; }
.actions { display: flex; flex-wrap: wrap; align-items: center; gap: 12px; margin-top: 26px; }
.actions .agent { margin-left: 12px; }
.actions .bb-btn { background: #1f5631; color: var(--bb-paper); }
.actions .bb-btn:hover { background: #28693d; }
.actions .bb-btn--primary { background: var(--bb-leaf); color: var(--bb-night); }
.actions .bb-btn--primary:hover { background: #74d48c; }

.try p { margin: 12px 0 0; font-size: 15px; line-height: 1.5; color: var(--vp-c-text-2); text-wrap: pretty; }
.line { display: flex; justify-content: space-between; border-radius: 6px; background: #0b2614; }
.line code { overflow-x: auto; padding: 0 0 0 20px; font: 500 15px/54px var(--bb-mono); white-space: nowrap; }
.line button {
  display: inline-flex;
  flex: none;
  align-items: center;
  gap: 8px;
  min-width: 48px;
  padding: 0 18px;
  border-radius: 6px;
  font-size: 14px;
  font-weight: 600;
  color: var(--bb-leaf);
}
.line button:hover { color: #9fe0ae; }

@media (max-width: 1023px) { .intro { grid-template-columns: minmax(0, 1fr); } .try { max-width: 30em; } }
@media (max-width: 1279px) { .actions .agent { margin-left: 0; } }
@media (max-width: 719px) { h1 { text-wrap: balance; } }
@media (max-width: 519px) {
  .line code { padding-left: 14px; font-size: 13px; }
  .line button { justify-content: center; padding: 0; }
  .line button span { display: none; }
}
</style>
