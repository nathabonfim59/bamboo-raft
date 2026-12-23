package dbtest

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/compat"
)

const modulePath = "github.com/nathabonfim59/bamboo-raft"

// testSupport are packages that only tests, and each other, may import. They
// keep state for the whole process or start other programs, and none belongs
// in a binary.
var testSupport = []string{
	modulePath + "/internal/db/dbtest",
	modulePath + "/internal/compat",
	modulePath + "/internal/objstore/s3/s3test",
	modulePath + "/internal/testport",
}

// TestOnlyTestsImportTestSupport reads every Go file that is not a test, for
// all platforms and build tags, and fails when one imports a testSupport
// package. A direct import is enough to look for: a package in between would
// have one itself.
func TestOnlyTestsImportTestSupport(t *testing.T) {
	files, found := importersOf(t, os.DirFS(compat.Root(t)), modulePath, testSupport)
	if files < 100 {
		t.Fatalf("only %d files read: this does not look at the repository", files)
	}
	for _, f := range found {
		t.Errorf("%s: only tests may import this package", f)
	}
}

// TestImportersOf checks the search itself on planted files.
func TestImportersOf(t *testing.T) {
	const (
		module = "example.test"
		target = module + "/support"
		second = module + "/support/second"
	)
	source := func(imports string) string { return "package p\n\nimport " + imports + "\n" }
	root := os.DirFS(plant(t, map[string]string{
		"a/plain.go":        source(`"` + target + `"`),
		"a/renamed.go":      source(`_ "` + target + `"`),
		"a/other_os.go":     "//go:build windows\n\n" + source(`"`+target+`"`),
		"a/longer.go":       source(`"` + target + `/more"`),
		"a/ok_test.go":      source(`"` + target + `"`),
		"a/testdata/x.go":   source(`"` + target + `"`),
		".hidden/copy.go":   source(`"` + target + `"`),
		"node_modules/m.go": source(`"` + target + `"`),
		// Support packages may use each other, but nothing below them may.
		"support/second/s.go":     source(`"` + target + `"`),
		"support/second/sub/s.go": source(`"` + target + `"`),
	}))
	files, found := importersOf(t, root, module, []string{target, second})
	got := strings.Join(found, "\n")
	want := strings.Join([]string{
		"a/other_os.go imports " + target, "a/plain.go imports " + target, "a/renamed.go imports " + target,
		"support/second/sub/s.go imports " + target,
	}, "\n")
	if got != want || files != 6 {
		t.Errorf("%d files read, found:\n%s\nwant 6 files and:\n%s", files, got, want)
	}
}

func plant(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for name, text := range files {
		if err := root.MkdirAll(path.Dir(name), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := root.WriteFile(name, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// importersOf returns how many non-test Go files root, the directory of module,
// has and which of them import one of targets, in path order. Files of the
// targets themselves are only counted.
func importersOf(t *testing.T, root fs.FS, module string, targets []string) (files int, found []string) {
	t.Helper()
	err := fs.WalkDir(root, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		base := entry.Name()
		if entry.IsDir() {
			// The go tool ignores these too, except node_modules.
			if name != "." && (strings.HasPrefix(base, ".") || strings.HasPrefix(base, "_") || base == "testdata" || base == "node_modules") {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(base, ".go") || strings.HasSuffix(base, "_test.go") {
			return nil
		}
		source, err := fs.ReadFile(root, name)
		if err != nil {
			return err
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, source, parser.ImportsOnly)
		if err != nil {
			return err
		}
		files++
		if slices.Contains(targets, path.Join(module, path.Dir(name))) {
			return nil
		}
		for _, spec := range file.Imports {
			imported, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			for _, target := range targets {
				if imported == target {
					found = append(found, name+" imports "+imported)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files, found
}
