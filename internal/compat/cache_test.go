package compat

import (
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// TestLoadFileOncePerProcess checks that tests share one parsed document, that
// it outlives the test that loaded it, and that they can use it at once.
func TestLoadFileOncePerProcess(t *testing.T) {
	// A path of its own, so no other test has loaded it.
	source, err := os.ReadFile(filepath.Join(Root(t), SpecPath))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "spec.yaml")
	if err := os.WriteFile(path, source, 0o600); err != nil {
		t.Fatal(err)
	}

	var first *Validator
	t.Run("first test", func(t *testing.T) { first = LoadFile(t, path) })
	if first == nil {
		t.Fatal("the first test did not load the document")
	}
	if err := first.ctx.Err(); err != nil {
		t.Errorf("the validator ended with the test that loaded it: %v", err)
	}
	if second := LoadFile(t, path); second != first {
		t.Error("the document was parsed again")
	}
	if other := Load(t); other == first {
		t.Error("two paths share one validator")
	}

	header := mediaType(ndjsonMediaType)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := first.NDJSON("command", http.StatusOK, header, []byte("{\"type\":\"bogus\"}\n")); err == nil {
				t.Error("a bogus frame was accepted")
			}
		})
	}
	wg.Wait()
}
