<script setup lang="ts">
/**
 * Replaces VitePress's VPFooter (aliased in config.mts): a dotted rule with leaf end ticks, the
 * lockup, the top-level links and the licence line. Shown on pages without a sidebar, like the
 * default footer.
 */
import { useData, withBase } from 'vitepress'
import { useSidebar } from 'vitepress/theme'

const { theme, frontmatter } = useData()
const { hasSidebar } = useSidebar()
const href = (link: string) => (/^[a-z]+:/i.test(link) ? link : withBase(link))
</script>

<template>
  <footer v-if="theme.footer && frontmatter.footer !== false && !hasSidebar" class="bb-footer">
    <div class="bb-footer-inner">
      <a class="bb-footer-logo" :href="withBase('/')" aria-label="bamboo-raft home">
        <img class="light-only" :src="withBase('/lockup-light.svg')" alt="" width="160" height="22" />
        <img class="dark-only" :src="withBase('/lockup-dark.svg')" alt="" width="160" height="22" />
      </a>
      <nav class="bb-footer-links" aria-label="Footer">
        <a v-for="item in theme.nav" :key="item.text" :href="href(item.link)">{{ item.text }}</a>
      </nav>
      <p v-if="theme.footer.message" class="bb-footer-message" v-html="theme.footer.message" />
    </div>
  </footer>
</template>
