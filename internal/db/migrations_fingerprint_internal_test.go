package db

import (
	"maps"
	"testing"
	"testing/fstest"
)

// TestMigrationsFingerprint pins what the fingerprint must notice: a test
// database made from other migrations must never be taken for a current one.
func TestMigrationsFingerprint(t *testing.T) {
	file := func(text string) *fstest.MapFile { return &fstest.MapFile{Data: []byte(text)} }
	base := fstest.MapFS{
		"migrations/00001_a.sql": file("CREATE TABLE a ();"),
		"migrations/00002_b.sql": file("CREATE TABLE b ();"),
	}
	fingerprint := func(files fstest.MapFS) string {
		t.Helper()
		got, err := migrationsFingerprint(files)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	want := fingerprint(base)
	if again := fingerprint(maps.Clone(base)); again != want {
		t.Fatalf("the same migrations gave %s and %s", want, again)
	}

	for _, tc := range []struct {
		name   string
		change func(fstest.MapFS)
	}{
		{"edited", func(m fstest.MapFS) { m["migrations/00002_b.sql"] = file("CREATE TABLE c ();") }},
		{"added", func(m fstest.MapFS) { m["migrations/00003_c.sql"] = file("") }},
		{"removed", func(m fstest.MapFS) { delete(m, "migrations/00002_b.sql") }},
		{"renamed", func(m fstest.MapFS) {
			m["migrations/00003_b.sql"] = m["migrations/00002_b.sql"]
			delete(m, "migrations/00002_b.sql")
		}},
		{"text moved to the next file", func(m fstest.MapFS) {
			m["migrations/00001_a.sql"] = file("CREATE TABLE a ();CREATE")
			m["migrations/00002_b.sql"] = file(" TABLE b ();")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := maps.Clone(base)
			tc.change(changed)
			if got := fingerprint(changed); got == want {
				t.Errorf("the fingerprint did not change: %s", got)
			}
		})
	}

	embedded, err := MigrationsFingerprint()
	if err != nil {
		t.Fatal(err)
	}
	if empty := fingerprint(fstest.MapFS{}); embedded == empty {
		t.Error("the embedded migrations have the fingerprint of no migrations at all")
	}
}
