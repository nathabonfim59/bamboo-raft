<script setup lang="ts">
/**
 * Replaces VitePress's VPFooter (aliased in config.mts): the lockup, the licence line and the
 * top-level links on a deep culm field. Shown on pages without a sidebar, like the default footer.
 */
import { useData, withBase } from 'vitepress'
import { useSidebar } from 'vitepress/theme'

const { theme, frontmatter } = useData()
const { hasSidebar } = useSidebar()
const href = (link: string) => (/^[a-z]+:/i.test(link) ? link : withBase(link))
</script>

<template>
  <footer v-if="theme.footer && frontmatter.footer !== false && !hasSidebar">
    <div class="bb-wrap inner">
      <a :href="withBase('/')" aria-label="bamboo-raft home">
        <img :src="withBase('/lockup-dark.svg')" alt="" width="175" height="24" />
      </a>
      <p v-if="theme.footer.message" v-html="theme.footer.message" />
      <nav aria-label="Footer">
        <a v-for="item in theme.nav" :key="item.text" :href="href(item.link)">{{ item.text }}</a>
      </nav>
    </div>
  </footer>
</template>

<style scoped>
footer { margin-top: clamp(72px, 9vw, 128px); padding: 44px 0; background: var(--bb-culm); color: #c9dccd; font-size: 15px; }
.inner { display: flex; flex-wrap: wrap; align-items: center; gap: 16px 36px; }
img { display: block; width: auto; height: 24px; }
p { margin: 0; }
nav { display: flex; flex-wrap: wrap; gap: 8px 28px; margin-left: auto; }
nav a { padding: 6px 0; color: var(--bb-paper); }
nav a:hover { color: var(--bb-leaf); }
footer a:focus-visible { outline-color: var(--bb-leaf); }
@media (max-width: 767px) { nav { margin-left: 0; } }
</style>
