package slugwords_test

// The embedded word lists are a contract, not an implementation detail: a
// bad entry (a number, a reserved name, an offensive word, an overlong word)
// either produces an invalid subdomain or ships something we never want in a
// public hostname. Every rule is checked over every word of both lists.

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db/slugwords"
)

// slugWordShape is the per-word shape both lists must hold: lowercase ASCII
// letters only, three to eight of them.
var slugWordShape = regexp.MustCompile(`^[a-z]{3,8}$`)

// slugNumberWords are the spelled-out numbers a word must not be or end
// with: a slug tail that reads like a number would collide, visually and in
// route parsing, with the reserved `-<digits>` suffix. The check is a plain
// suffix match, so "kitten" (ends "ten") or "stone" (ends "one") are also
// out.
var slugNumberWords = []string{
	"zero", "one", "two", "three", "four", "five", "six", "seven", "eight",
	"nine", "ten", "eleven", "twelve", "thirteen", "fourteen", "fifteen",
	"sixteen", "seventeen", "eighteen", "nineteen", "twenty", "thirty",
	"forty", "fifty", "sixty", "seventy", "eighty", "ninety", "hundred",
	"thousand", "million", "billion", "dozen", "score", "gross",
	"first", "second", "third", "fourth", "fifth", "sixth", "seventh",
	"eighth", "ninth", "tenth",
}

// slugDeniedWords are words that must never appear in a public hostname:
// profanity, slurs, crude terms and the reserved "-desktop" and "-browser" route suffixes.
// The list is necessarily illustrative; the lists above it were curated by
// hand to stay neutral.
var slugDeniedWords = []string{
	// The reserved route suffixes: a slug can never end in them.
	"desktop", "browser",
	// Crude or vulgar words.
	"ass", "arse", "bastard", "bitch", "boob", "butt", "cock", "crap",
	"cum", "dick", "damn", "fart", "fuck", "hell", "horny", "jerk",
	"naked", "pee", "piss", "poop", "porn", "prick", "pussy", "sex",
	"shit", "slut", "suck", "tit", "turd", "twat", "wank", "whore",
	"xxx",
	// Slurs and hate terms must never surface in a hostname.
	"chink", "dyke", "fag", "gook", "gyp", "gypsy", "injun", "jap",
	"kike", "kraut", "nazi", "negro", "nigga", "paki", "retard",
	"skinhead", "spic", "squaw", "tranny", "wop",
	// Violence and disturbing terms.
	"kill", "lynch", "murder", "rape", "slave", "suicide",
	// Drugs and alcohol.
	"booze", "coke", "drunk", "heroin", "meth", "vodka", "weed",
}

func TestSlugWordsRules(t *testing.T) {
	t.Parallel()
	lists := map[string][]string{
		"adjectives": slugwords.Adjectives,
		"nouns":      slugwords.Nouns,
	}
	for name, words := range lists {
		t.Run(name, func(t *testing.T) {
			if len(words) < 256 {
				t.Fatalf("%s: %d words, want at least 256", name, len(words))
			}
			seen := make(map[string]bool, len(words))
			for _, w := range words {
				if !slugWordShape.MatchString(w) {
					t.Errorf("%s: %q is not 3-8 lowercase a-z letters", name, w)
				}
				if seen[w] {
					t.Errorf("%s: %q duplicated", name, w)
				}
				seen[w] = true
				for _, n := range slugNumberWords {
					if w == n {
						t.Errorf("%s: %q is a number", name, w)
					} else if strings.HasSuffix(w, n) {
						t.Errorf("%s: %q ends like the number %q", name, w, n)
					}
				}
				if slices.Contains(slugDeniedWords, w) {
					t.Errorf("%s: %q is a denied word", name, w)
				}
			}
		})
	}
}
