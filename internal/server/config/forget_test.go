package config

import (
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestLoadForget: `node forget` takes the node, the database URL from a file
// or the environment and the node-loss grace; the URL never shows in errors.
func TestLoadForget(t *testing.T) {
	const url = "postgres://forget-planted-secret@db.example.test/bbraft"
	urlFile := filepath.Join(t.TempDir(), "database-url")
	if err := os.WriteFile(urlFile, []byte(url+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	envOf := func(m map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
	}
	for _, tc := range []struct {
		name    string
		args    []string
		env     map[string]string
		want    *Forget
		wantErr string
	}{
		{name: "flags", args: []string{"-node.id", "node-a", "-database.url-file", urlFile},
			want: &Forget{DatabaseURL: url, NodeID: "node-a", NodeLostSeconds: DefaultNodeLostSeconds}},
		{name: "environment", env: map[string]string{"BBRAFT_NODE_ID": "node-b", EnvDatabaseURL: url, "BBRAFT_LIFECYCLE_NODE_LOST_SECONDS": "0"},
			want: &Forget{DatabaseURL: url, NodeID: "node-b"}},
		{name: "grace flag", args: []string{"-node.id", "node-a", "-lifecycle.node-lost-seconds", "600"}, env: map[string]string{EnvDatabaseURL: url},
			want: &Forget{DatabaseURL: url, NodeID: "node-a", NodeLostSeconds: 600}},
		{name: "no node", args: []string{"-database.url-file", urlFile}, wantErr: "-node.id"},
		{name: "no database", args: []string{"-node.id", "node-a"}, wantErr: "database URL is required"},
		{name: "both database sources", args: []string{"-node.id", "node-a", "-database.url-file", urlFile}, env: map[string]string{EnvDatabaseURL: url}, wantErr: "pick one"},
		{name: "grace too short", args: []string{"-node.id", "node-a", "-lifecycle.node-lost-seconds", "5"}, env: map[string]string{EnvDatabaseURL: url}, wantErr: "node-lost-seconds"},
		{name: "bad grace env", args: []string{"-node.id", "node-a"}, env: map[string]string{EnvDatabaseURL: url, "BBRAFT_LIFECYCLE_NODE_LOST_SECONDS": "soon"}, wantErr: "not an integer"},
		{name: "unknown flag", args: []string{"-node.id", "node-a", "-force"}, env: map[string]string{EnvDatabaseURL: url}, wantErr: "force"},
		{name: "argument", args: []string{"-node.id", "node-a", "extra"}, env: map[string]string{EnvDatabaseURL: url}, wantErr: "unexpected argument"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := LoadForget(t.Context(), tc.args, envOf(tc.env))
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want one with %q", err, tc.wantErr)
				}
				if strings.Contains(err.Error(), "forget-planted-secret") {
					t.Fatal("the error shows the database URL")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if *got != *tc.want {
				t.Fatalf("got %+v, want %+v", *got, *tc.want)
			}
		})
	}
	if _, err := LoadForget(t.Context(), []string{"-h"}, envOf(nil)); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("-h: %v", err)
	}
}
