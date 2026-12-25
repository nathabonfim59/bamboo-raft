<script setup lang="ts">
/**
 * Replaces VitePress's VPHomeFeatures (aliased in config.mts). Same `features` frontmatter; `art`
 * names the diagram drawn with the feature (FeatureArt.vue). `paths` lists the ways into the docs.
 */
import { useData, withBase } from 'vitepress'
import BrandIcon from './BrandIcon.vue'
import FeatureArt from './FeatureArt.vue'

const { frontmatter: fm } = useData()
const href = (link: string) => (/^[a-z]+:/i.test(link) ? link : withBase(link))
</script>

<template>
  <section v-if="fm.features" class="bb-wrap features">
    <article v-for="f in fm.features" :key="f.title" :class="`is-${f.art}`">
      <div>
        <h2>{{ f.title }}</h2>
        <p>{{ f.details }}</p>
        <a v-if="f.link" :href="href(f.link)">{{ f.linkText }}</a>
      </div>
      <FeatureArt :name="f.art" />
    </article>
  </section>

  <section v-if="fm.paths" class="bb-wrap paths">
    <h2>{{ fm.pathsTitle }}</h2>
    <ul>
      <li v-for="p in fm.paths" :key="p.link">
        <a :href="href(p.link)">
          <strong>{{ p.title }}</strong><span>{{ p.details }}</span><BrandIcon name="arrow" :size="22" />
        </a>
      </li>
    </ul>
  </section>
</template>

<style scoped>
.features { display: grid; grid-template-columns: repeat(12, minmax(0, 1fr)); gap: 16px; }
article {
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 32px;
  grid-column: span 5;
  min-width: 0;
  padding: clamp(22px, 2.6vw, 36px);
  border-radius: 8px;
  background: var(--vp-c-bg-soft);
}
.is-jail, .is-agents, .is-api, .is-usage { grid-column: span 7; }
h2 { margin: 0; font-size: clamp(1.4rem, 2vw, 1.75rem); font-weight: 620; line-height: 1.15; letter-spacing: -0.025em; }
article p { max-width: 38em; margin: 10px 0 0; font-size: 16px; line-height: 1.6; color: var(--vp-c-text-2); text-wrap: pretty; }
article a {
  display: inline-block;
  margin-top: 12px;
  font-size: 15px;
  font-weight: 550;
  color: var(--bb-accent);
  text-decoration: underline;
  text-decoration-thickness: 1px;
  text-underline-offset: 3px;
}
article a:hover { color: var(--bb-accent-hover); }

.paths { display: grid; grid-template-columns: minmax(0, 4fr) minmax(0, 8fr); gap: 24px 48px; margin-top: clamp(64px, 8vw, 112px); }
.paths h2 { font-size: clamp(1.8rem, 3.2vw, 2.6rem); line-height: 1.08; letter-spacing: -0.032em; text-wrap: balance; }
.paths ul { margin: 0; padding: 0; list-style: none; }
.paths li + li { border-top: 1px solid var(--vp-c-divider); }
.paths a { display: grid; grid-template-columns: minmax(0, 13em) minmax(0, 1fr) auto; align-items: center; gap: 4px 24px; padding: 20px 0; }
.paths li:first-child a { padding-top: 8px; }
.paths strong { font-size: 18px; font-weight: 600; letter-spacing: -0.012em; }
.paths span { font-size: 16px; line-height: 1.5; color: var(--vp-c-text-2); }
.paths .bb-icon { color: var(--bb-accent); transition: transform 0.15s; }
.paths a:hover strong { color: var(--bb-accent); }
.paths a:hover .bb-icon { transform: translateX(4px); }

@media (max-width: 899px) {
  article, .is-jail, .is-agents, .is-api, .is-usage { grid-column: 1 / -1; }
  .paths { grid-template-columns: minmax(0, 1fr); }
}
@media (max-width: 639px) {
  .paths a { grid-template-columns: minmax(0, 1fr) auto; }
  .paths span { grid-row: 2; }
  .paths .bb-icon { grid-row: 1 / 3; grid-column: 2; }
}
</style>
