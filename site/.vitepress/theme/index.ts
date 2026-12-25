import DefaultTheme from 'vitepress/theme'
import type { Theme } from 'vitepress'
import { h } from 'vue'
import '@fontsource-variable/inter/opsz.css' // with the optical size axis: display shapes in headings
import '@fontsource-variable/jetbrains-mono'
import './style.css'
import SectionLabel from './SectionLabel.vue'
import TerminalDemo from './TerminalDemo.vue'

export default {
  extends: DefaultTheme,
  // The snapshot timing demo sits between the hero and the feature cards on the home page. The hero,
  // the features and the footer are the brand's own components, aliased in config.mts.
  Layout: () => h(DefaultTheme.Layout, null, {
      'home-features-before': () => h(TerminalDemo),
      'doc-before': () => h(SectionLabel),
    }),
} satisfies Theme
