package dns

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadToken(t *testing.T) {
	tests := []struct {
		name, content, want string
		missing             bool
		wantErr             string
	}{
		{name: "plain", content: "token-abc", want: "token-abc"},
		{name: "trailing newline", content: "token-abc\n", want: "token-abc"},
		{name: "surrounding whitespace", content: " \t token-abc \r\n\n", want: "token-abc"},
		{name: "empty", content: "", wantErr: "is empty"},
		{name: "only whitespace", content: " \n\t\n", wantErr: "is empty"},
		{name: "missing", missing: true, wantErr: "read token file"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "token")
			if !tt.missing {
				if err := os.WriteFile(path, []byte(tt.content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			got, err := LoadToken(path)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) || !strings.Contains(err.Error(), path) {
					t.Fatalf("err = %v, want %q naming %s", err, tt.wantErr, path)
				}
				if tt.missing && !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("err does not wrap fs.ErrNotExist: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadToken: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}
