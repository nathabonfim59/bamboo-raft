import type { MarkdownRenderer } from 'vitepress'

/**
 * Lays out the reference tables of flags and variables. Their names are long and cannot wrap, so a
 * column each for the flag and its environment variable leaves no room for the meaning. A table
 * whose first column is a flag, variable or setting gets the class `settings`; the environment
 * column moves under the flag, and names may break after `_`, `-`, `.` and `/`. Cells carry their
 * column title for the stacked layout on phones. The Markdown source stays a plain table.
 */
export function settingsTables(md: MarkdownRenderer) {
  md.core.ruler.push('bbraft-settings-tables', (state) => {
    const { tokens, Token } = state
    for (let i = 0; i < tokens.length; i++) {
      if (tokens[i].type !== 'table_open') continue
      const end = tokens.findIndex((t, j) => j > i && t.type === 'table_close')
      // Every cell is three tokens (open, inline, close); a row is the list of its cells.
      const rows: (typeof tokens)[] = []
      for (let j = i; j < end; j++) {
        if (tokens[j].type === 'tr_open') rows.push([])
        if (tokens[j].type === 'th_open' || tokens[j].type === 'td_open') rows.at(-1)!.push(tokens[j + 1])
      }
      const titles = rows[0].map((cell) => cell.content)
      if (!/^(flag|variable|setting)\b/i.test(titles[0])) continue
      tokens[i].attrJoin('class', 'settings')

      const flag = titles.indexOf('Flag')
      const env = titles.findIndex((title) => /^Env/.test(title))
      const merge = flag >= 0 && env >= 0
      const dropped = new Set<(typeof tokens)[number]>()
      rows.forEach((cells, r) => {
        for (const cell of cells) {
          for (const child of cell.children ?? []) if (child.type === 'code_inline') child.meta = { breakable: true }
        }
        cells.forEach((cell, c) => {
          const open = tokens[tokens.indexOf(cell, i) - 1]
          if (r > 0) open.attrSet('data-label', titles[c])
          if (merge && c === env) dropped.add(cell)
        })
        if (!merge || !cells[env]?.children?.length) return
        if (r === 0) {
          const text = new Token('text', '', 0)
          text.content = ' and environment'
          cells[flag].children!.push(text)
        } else {
          cells[flag].children!.push(new Token('hardbreak', 'br', 0), ...cells[env].children!)
        }
      })
      if (dropped.size) {
        const kept = tokens.filter((_, j) => !dropped.has(tokens[j - 1]) && !dropped.has(tokens[j]) && !dropped.has(tokens[j + 1]))
        tokens.splice(0, tokens.length, ...kept)
      }
    }
  })

  // VitePress renders the opening tag without the token's attributes; put the class back.
  const table = md.renderer.rules.table_open
  md.renderer.rules.table_open = (tokens, idx, options, env, self) => {
    const html = table ? table(tokens, idx, options, env, self) : self.renderToken(tokens, idx, options)
    const name = tokens[idx].attrGet('class')
    return name && !html.includes('class=') ? html.replace('<table', `<table class="${name}"`) : html
  }

  const code = md.renderer.rules.code_inline!
  md.renderer.rules.code_inline = (tokens, idx, options, env, self) => {
    const html = code(tokens, idx, options, env, self)
    if (!tokens[idx].meta?.breakable) return html
    return html.replace(/>([^<]*)</, (_, text: string) => `>${text.replace(/(?<=\w)[_./-]+(?=\w)/g, '$&<wbr>')}<`)
  }
}
