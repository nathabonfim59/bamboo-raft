import DefaultTheme from 'vitepress/theme'
import type { Theme } from 'vitepress'
import { h } from 'vue'
import '@fontsource-variable/inter'
import '@fontsource-variable/jetbrains-mono'
import './style.css'
import TerminalDemo from './TerminalDemo.vue'

export default {
  extends: DefaultTheme,
  // The terminal demo sits between the hero and the feature cards on the home page. The hero,
  // the features and the footer are the brand's own components, aliased in config.mts.
  Layout: () => h(DefaultTheme.Layout, null, {
      'home-features-before': () => h(TerminalDemo),
    }),
} satisfies Theme
