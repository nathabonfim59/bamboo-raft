package server

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

type forgetFakeStore struct {
	err                   error
	at                    time.Time
	gotFresh, gotLostFrom time.Duration
}

func (f *forgetFakeStore) ForgetNode(_ context.Context, _ string, fresh, lost time.Duration) (time.Time, error) {
	f.gotFresh, f.gotLostFrom = fresh, lost
	return f.at, f.err
}

// TestForgetNodeCommand: the answers of `node forget`, and its one log line
// with the node id and the time only.
func TestForgetNodeCommand(t *testing.T) {
	at := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		err     error
		wantErr string
	}{
		{"forgotten", nil, ""},
		{"unknown", db.ErrNotFound, "no node"},
		{"linked", db.ErrNodeLinked, "connected"},
		{"database", errors.New("db: forget node: connection reset"), "connection reset"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			store := &forgetFakeStore{err: tc.err, at: at}
			cfg := &config.Forget{DatabaseURL: "postgres://forget-planted@db.example.test/x", NodeID: "node-a", NodeLostSeconds: 600}
			err := forgetNode(t.Context(), store, cfg, slog.New(slog.NewJSONHandler(&logs, nil)))
			if store.gotLostFrom != 600*time.Second || store.gotFresh <= 0 {
				t.Fatalf("windows: fresh %v lost %v", store.gotFresh, store.gotLostFrom)
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q", err, tc.wantErr)
				}
				if logs.Len() != 0 {
					t.Fatalf("a refused forget logged: %s", logs.String())
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var line map[string]any
			if err := json.Unmarshal(logs.Bytes(), &line); err != nil {
				t.Fatalf("log: %v: %s", err, logs.String())
			}
			keys := slices.Sorted(maps.Keys(line))
			if !slices.Equal(keys, []string{"at", "level", "msg", "node", "time"}) || line["node"] != "node-a" {
				t.Fatalf("log line holds %v", line)
			}
			if strings.Contains(logs.String(), "forget-planted") {
				t.Fatal("the log shows the database URL")
			}
		})
	}
}

type linkFakeStore struct {
	calls int
	err   error
}

func (f *linkFakeStore) LinkNode(context.Context, string) error { f.calls++; return f.err }

// TestRefuseForgottenNodes: the token is checked first; a node that passes it
// is linked, and a forgotten node or a failed record refuses the link.
func TestRefuseForgottenNodes(t *testing.T) {
	badToken := errors.New("bad node token")
	for _, tc := range []struct {
		name      string
		token     error
		link      error
		wantCalls int
		want      error
	}{
		{"linked", nil, nil, 1, nil},
		{"bad token", badToken, nil, 0, badToken},
		{"forgotten", nil, db.ErrNodeForgotten, 1, db.ErrNodeForgotten},
		{"database down", nil, errors.New("db down"), 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &linkFakeStore{err: tc.link}
			auth := refuseForgottenNodes(store, func(context.Context, nodelink.Hello) error { return tc.token })
			err := auth(t.Context(), nodelink.Hello{NodeID: "node-a", Token: "t"})
			if store.calls != tc.wantCalls {
				t.Fatalf("LinkNode calls %d, want %d", store.calls, tc.wantCalls)
			}
			switch {
			case tc.want != nil && !errors.Is(err, tc.want):
				t.Fatalf("err = %v, want %v", err, tc.want)
			case tc.token == nil && tc.link == nil && err != nil:
				t.Fatalf("err = %v, want nil", err)
			case tc.link != nil && err == nil:
				t.Fatal("a failed record let the node link")
			}
		})
	}
}
