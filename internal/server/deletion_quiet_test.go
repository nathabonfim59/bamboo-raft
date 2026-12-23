package server

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// TestDeletionQuietOnlyFromTests: the deletion quiet window is a test seam
// of Options alone. No field of the loaded configuration carries it, so no
// flag, environment variable or config file can shorten it, and a fully set
// configuration leaves it at zero (db.DeletionQuiet, the real bound).
func TestDeletionQuietOnlyFromTests(t *testing.T) {
	var walk func(t reflect.Type, path string)
	walk = func(typ reflect.Type, path string) {
		for typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice || typ.Kind() == reflect.Map {
			typ = typ.Elem()
		}
		if typ.Kind() != reflect.Struct {
			return
		}
		for f := range typ.Fields() {
			name := path + "." + f.Name
			if l := strings.ToLower(f.Name); strings.Contains(l, "quiet") || strings.Contains(l, "deletion") {
				t.Errorf("config field %s may set the deletion quiet window", name)
			}
			if f.IsExported() {
				walk(f.Type, name)
			}
		}
	}
	walk(reflect.TypeFor[config.Config](), "Config")

	// The binary builds its Options without the seam.
	src, err := os.ReadFile("../../cmd/bbraft-server/main.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(src), "DeletionQuiet") {
		t.Fatal("cmd/bbraft-server sets DeletionQuiet")
	}
}
