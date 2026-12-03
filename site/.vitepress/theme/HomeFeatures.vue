<script setup lang="ts">
/**
 * Replaces VitePress's VPHomeFeatures (aliased in config.mts). Same `features` frontmatter; `icon`
 * names an icon from the brand set (icons.ts) instead of an emoji or image.
 */
import { useData, withBase } from 'vitepress'
import BrandIcon from './BrandIcon.vue'

const { frontmatter: fm } = useData()
const href = (link: string) => (/^[a-z]+:/i.test(link) ? link : withBase(link))
</script>

<template>
  <section v-if="fm.features" class="bb-features">
    <ul>
      <li v-for="f in fm.features" :key="f.title">
        <component :is="f.link ? 'a' : 'div'" class="bb-feature" :href="f.link ? href(f.link) : undefined">
          <BrandIcon v-if="f.icon" :name="f.icon" :size="32" />
          <h2 class="bb-feature-title"><span>[</span>&nbsp;{{ f.title }}&nbsp;<span>]</span></h2>
          <p class="bb-feature-text">{{ f.details }}</p>
        </component>
      </li>
    </ul>
  </section>
</template>
