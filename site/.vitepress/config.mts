import { copyFileSync, existsSync, mkdirSync, readdirSync, readFileSync } from 'node:fs'
import { dirname, join, relative } from 'node:path'
import { fileURLToPath } from 'node:url'
import { defineConfig, type DefaultTheme } from 'vitepress'
import {
  collectPages,
  defaultBranch,
  pageURL,
  repositoryUrl,
  resolveRepoLink,
  siteOnlyPages,
} from '../../scripts/doc-links.mjs'
import { settingsTables } from './settings-tables'

// The repository's Markdown is the single source of the site: VitePress reads it in place
// (srcDir is the repository root) and the rewrites give each file a clean URL. See
// scripts/doc-links.mjs for which files are pages; .publicignore paths never are.
const root = fileURLToPath(new URL('../..', import.meta.url))
const { pages, excluded } = collectPages(root)
const rewrites = Object.fromEntries([...pages].filter(([src, page]) => src !== page))
const toPosix = (p: string) => p.split('\\').join('/')

// One sidebar entry per generated Go package page (scripts/docs-gen.mjs).
function goPackageItems(): DefaultTheme.SidebarItem[] {
  const goDir = join(root, 'docs', 'api-reference', 'go')
  const items: DefaultTheme.SidebarItem[] = []
  const walk = (dir: string) => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const path = join(dir, entry.name)
      if (entry.isDirectory()) walk(path)
      else if (entry.name === 'index.md' && dir !== goDir) {
        const rel = toPosix(relative(goDir, dir))
        items.push({ text: rel, link: `/api-reference/go/${rel}/` })
      }
    }
  }
  if (existsSync(goDir)) walk(goDir)
  return items.sort((a, b) => a.text!.localeCompare(b.text!))
}

// One sidebar entry per generated HTTP API page, by its title; the two catch-all pages go last.
function httpPageItems(): DefaultTheme.SidebarItem[] {
  const httpDir = join(root, 'docs', 'api-reference', 'http')
  if (!existsSync(httpDir)) return []
  const last = ['extensions', 'schemas']
  return readdirSync(httpDir)
    .filter((file) => file.endsWith('.md') && file !== 'index.md')
    .map((file) => file.slice(0, -'.md'.length))
    .sort((a, b) => last.indexOf(a) - last.indexOf(b) || a.localeCompare(b))
    .map((page) => {
      const title = readFileSync(join(httpDir, `${page}.md`), 'utf-8').match(/^# (.+?)(?: \{#.*\})?$/m)
      return { text: title?.[1] ?? page, link: `/api-reference/http/${page}` }
    })
}

// Copy the hand-written pages into the output as .md files at their URLs, so llms.txt can link
// to Markdown. The generated API reference is left out: it is large and has its own HTML pages.
function copyMarkdown(outDir: string) {
  for (const [src, page] of pages) {
    if (siteOnlyPages.has(src) || page.startsWith('api-reference/')) continue
    const url = pageURL(page)
    const out = join(outDir, url.endsWith('/') ? `${url}index.md` : `${url}.md`)
    mkdirSync(dirname(out), { recursive: true })
    copyFileSync(join(root, src), out)
  }
}

export default defineConfig({
  title: 'bamboo-raft',
  description: 'Self-hosted persistent Linux VMs for AI agents.',
  srcDir: '..',
  srcExclude: excluded,
  rewrites,
  base: '/bamboo-raft/',
  cleanUrls: true,
  lastUpdated: true,
  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/bamboo-raft/favicon.svg' }],
    ['link', { rel: 'apple-touch-icon', href: '/bamboo-raft/apple-touch-icon.png' }],
    ['meta', { name: 'theme-color', content: '#123b20' }],
    ['meta', { property: 'og:image', content: 'https://nathabonfim59.github.io/bamboo-raft/social-card.png' }],
    ['meta', { name: 'twitter:card', content: 'summary_large_image' }],
  ],
  // Every HTTP operation has the same subsections; its page outline lists only the operations.
  transformPageData(page) {
    if (page.relativePath.startsWith('api-reference/http/')) page.frontmatter.outline ??= 2
  },
  buildEnd: ({ outDir }) => copyMarkdown(outDir),
  vite: {
    publicDir: join(root, 'docs', 'public'),
    // srcDir is the whole repository: keep the dev server's watcher out of build output and VM images.
    server: { watch: { ignored: ['bin', 'images', '.cache', '.tty59'].map((dir) => join(root, dir, '**')) } },
    // The brand replaces three default-theme components; the theme's slots and data stay the same.
    resolve: {
      alias: [
        { find: /^.*\/VPHomeHero\.vue$/, replacement: fileURLToPath(new URL('./theme/HomeHero.vue', import.meta.url)) },
        { find: /^.*\/VPHomeFeatures\.vue$/, replacement: fileURLToPath(new URL('./theme/HomeFeatures.vue', import.meta.url)) },
        { find: /^.*\/VPFooter\.vue$/, replacement: fileURLToPath(new URL('./theme/BrandFooter.vue', import.meta.url)) },
      ],
    },
  },
  markdown: {
    // Links are written for GitHub, relative to the file. Resolve each one from the file's real
    // location: to the page's URL when the target is a page, otherwise to the file on GitHub.
    config(md) {
      md.use(settingsTables)
      md.core.ruler.push('bbraft-repo-links', (state) => {
        // realPath is the file's location in the repository; path is its rewritten page path.
        const file = (state.env?.realPath ?? state.env?.path) as string | undefined
        if (!file) return
        const source = toPosix(relative(root, file))
        for (const block of state.tokens) {
          for (const token of block.children ?? []) {
            if (token.type !== 'link_open') continue
            const href = token.attrGet('href')
            const resolved = href && resolveRepoLink(root, pages, source, href)
            if (resolved) token.attrSet('href', resolved)
          }
        }
      })
    },
  },
  themeConfig: {
    // The lockup (mark and wordmark, text outlined) replaces the plain site title.
    logo: { light: '/lockup-light.svg', dark: '/lockup-dark.svg', alt: 'bamboo-raft' },
    siteTitle: false,
    nav: [
      { text: 'Docs', link: '/get-started', activeMatch: '^/(?!api-reference/).+' },
      { text: 'API reference', link: '/api-reference/http/', activeMatch: '^/api-reference/' },
      { text: 'Releases', link: `${repositoryUrl}/releases` },
    ],
    // Two sidebars: the guides, grouped by what the reader is doing, and the generated reference.
    sidebar: {
      '/': [
        {
          text: 'Start here',
          items: [
            { text: 'Get started', link: '/get-started' },
            { text: 'Install with an agent', link: '/agent-install' },
          ],
        },
        {
          text: 'Use sandboxes',
          items: [
            { text: 'CLI', link: '/cli' },
            { text: 'API behavior', link: '/api' },
            { text: 'HTTP API reference', link: '/api-reference/http/' },
            { text: 'Environments and secrets', link: '/environments' },
            { text: 'Logs', link: '/logs' },
          ],
        },
        {
          text: 'Work with agents',
          items: [
            { text: 'Integrated agents', link: '/integrated-agents' },
            { text: 'An agent on your repository', link: '/recipes/agent-on-your-repo' },
            { text: 'Many agents in parallel', link: '/recipes/parallel-agents' },
            { text: 'Computer use', link: '/computer-use' },
            { text: 'Desktop stream', link: '/desktop-stream' },
            { text: 'AI credentials', link: '/ai-credentials' },
            { text: 'AI proxy', link: '/ai-proxy' },
          ],
        },
        {
          text: 'Run the server',
          items: [
            { text: 'Control plane', link: '/server' },
            { text: 'Accounts and API keys', link: '/accounts' },
            { text: 'Scoped API keys', link: '/api-keys' },
            { text: 'Organizations', link: '/orgs' },
            { text: 'Quotas and rate limits', link: '/quotas' },
            { text: 'Edge and hosted ports', link: '/edge' },
            { text: 'Webhooks', link: '/webhooks' },
            { text: 'Telemetry', link: '/telemetry' },
            { text: 'Data retention and deletion', link: '/data-retention' },
            { text: 'Upgrade checklist', link: '/upgrade-checklist' },
          ],
        },
        {
          text: 'Run the nodes',
          items: [
            { text: 'KVM node', link: '/node' },
            { text: 'Several nodes', link: '/deploy' },
            { text: 'Guest image', link: '/guest-image' },
            { text: 'Memory snapshots', link: '/memory-snapshots' },
            { text: 'Hyper-V dev node', link: '/windows-hyperv-node' },
          ],
        },
        {
          text: 'Provision hosts',
          items: [
            { text: 'Infrastructure', link: '/infra/' },
            { text: 'Install stick for nodes', link: '/infra/usb' },
            { text: 'Role: bbraft_node', link: '/infra/bbraft-node' },
            { text: 'Role: bbraft_server', link: '/infra/bbraft-server' },
            { text: 'Role: postgres', link: '/infra/postgres' },
          ],
        },
        {
          text: 'Develop',
          items: [
            { text: 'End-to-end tests', link: '/e2e-smoke' },
            { text: 'Go API reference', link: '/api-reference/go/' },
          ],
        },
      ],
      '/api-reference/': [
        {
          text: 'HTTP API reference',
          items: [
            { text: 'Overview', link: '/api-reference/http/' },
            { text: 'API behavior', link: '/api' },
            ...httpPageItems(),
          ],
        },
        {
          text: 'Go API reference',
          collapsed: true,
          items: [{ text: 'Overview', link: '/api-reference/go/' }, ...goPackageItems()],
        },
      ],
    },
    socialLinks: [{ icon: 'github', link: repositoryUrl }],
    // Every hand-written page edits its own source file, wherever it lives in the repository.
    editLink: {
      // This function runs in the browser, so it cannot use the constants above.
      pattern: ({ filePath }) => `https://github.com/nathabonfim59/bamboo-raft/edit/main/${filePath}`,
    },
    search: { provider: 'local' },
    outline: { label: 'On this page', level: [2, 3] },
    footer: { message: 'Released under the MIT License.' },
  },
})
