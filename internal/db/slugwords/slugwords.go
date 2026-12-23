// Package slugwords embeds the adjective and noun lists that generated
// sandbox subdomains are drawn from. The lists are ours: short lowercase
// words with no numbers, no reserved names and nothing offensive.
package slugwords

import (
	_ "embed"
	"strings"
)

//go:embed adjectives.txt
var adjectivesFile string

//go:embed nouns.txt
var nounsFile string

// Adjectives is the embedded adjective list, one word per line in
// adjectives.txt.
var Adjectives = parse(adjectivesFile)

// Nouns is the embedded noun list, one word per line in nouns.txt.
var Nouns = parse(nounsFile)

// parse splits an embedded word list into its lines, dropping blanks.
func parse(file string) []string {
	var words []string
	for line := range strings.Lines(file) {
		if w := strings.TrimSpace(line); w != "" {
			words = append(words, w)
		}
	}
	return words
}
