package db

// Generator unit tests run without PostgreSQL: the draw shape, the word
// lists it indexes and the reader seam are all in-memory.

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db/slugwords"
)

// slugScriptReader returns a reader that serves each pick as a big-endian
// uint16, so a test controls exactly which list indexes newSlug draws.
func slugScriptReader(picks ...uint16) io.Reader {
	var buf bytes.Buffer
	for _, p := range picks {
		var b [2]byte
		binary.BigEndian.PutUint16(b[:], p)
		buf.Write(b[:])
	}
	return &buf
}

func TestNewSlugShapeAndValidity(t *testing.T) {
	t.Parallel()
	seen := make(map[string]bool, 10_000)
	for range 10_000 {
		slug, err := newSlug(rand.Reader)
		if err != nil {
			t.Fatalf("newSlug: %v", err)
		}
		if err := ValidateSubdomain(slug); err != nil {
			t.Fatalf("newSlug drew invalid subdomain %q: %v", slug, err)
		}
		parts := strings.Split(slug, "-")
		if len(parts) != 3 {
			t.Fatalf("slug %q is not three words", slug)
		}
		if !slices.Contains(slugwords.Adjectives, parts[0]) ||
			!slices.Contains(slugwords.Adjectives, parts[1]) ||
			!slices.Contains(slugwords.Nouns, parts[2]) {
			t.Fatalf("slug %q uses words outside the lists", slug)
		}
		if parts[0] == parts[1] {
			t.Fatalf("slug %q repeats an adjective", slug)
		}
		seen[slug] = true
	}
	// Ten thousand draws from ~10^8 combinations should virtually never
	// repeat; a much weaker bar still catches a broken draw.
	if len(seen) < 9_000 {
		t.Fatalf("10,000 draws produced only %d distinct slugs", len(seen))
	}
}

func TestNewSlugScripted(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		picks []uint16
		want  string
	}{
		{"zeros", []uint16{0, 0, 0},
			slugwords.Adjectives[0] + "-" + slugwords.Adjectives[1] + "-" + slugwords.Nouns[0]},
		{"same index twice", []uint16{5, 5, 7},
			slugwords.Adjectives[5] + "-" + slugwords.Adjectives[6] + "-" + slugwords.Nouns[7]},
		{"second under first", []uint16{9, 3, 2},
			slugwords.Adjectives[9] + "-" + slugwords.Adjectives[3] + "-" + slugwords.Nouns[2]},
		{"rejection resamples", []uint16{0xFFFF, 4, 4, 4},
			slugwords.Adjectives[4] + "-" + slugwords.Adjectives[5] + "-" + slugwords.Nouns[4]},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			slug, err := newSlug(slugScriptReader(tc.picks...))
			if err != nil {
				t.Fatalf("newSlug: %v", err)
			}
			if slug != tc.want {
				t.Fatalf("newSlug = %q, want %q", slug, tc.want)
			}
		})
	}
}

func TestNewSlugReaderErrors(t *testing.T) {
	t.Parallel()
	slug, err := newSlug(slugScriptReader(1, 2)) // only two picks for three draws
	if err == nil {
		t.Fatalf("newSlug = %q over an exhausted reader, want error", slug)
	}
	if _, err := newSlug(io.MultiReader(slugScriptReader(9), errSlugTestReader{})); err == nil {
		t.Fatal("newSlug over a failing reader succeeded")
	}
}

// errSlugTestReader always fails.
type errSlugTestReader struct{}

var errSlugTestRead = errors.New("read failed")

func (errSlugTestReader) Read([]byte) (int, error) { return 0, errSlugTestRead }
