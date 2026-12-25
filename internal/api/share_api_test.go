package api_test

// The two shares over a fake store: what they ask of it, what they answer, and
// when they warn that nothing was wiped. Every answer is validated against its API
// document. Helpers carry the shareAPI prefix.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// shareAPIStore answers a share with result and records the wipe it was asked for.
type shareAPIStore struct {
	result db.ShareResult
	wipes  []bool
}

func (s *shareAPIStore) StopOperation(context.Context, uuid.UUID, string, string) (db.StopOperation, error) {
	return lifecycleCompatStop(), nil
}

func (s *shareAPIStore) ShareSandbox(_ context.Context, _ uuid.UUID, _ string, wipe bool) (db.ShareResult, error) {
	s.wipes = append(s.wipes, wipe)
	return s.result, nil
}

func (s *shareAPIStore) UnshareSandbox(context.Context, uuid.UUID, string) (db.Sandbox, error) {
	return s.result.Sandbox, nil
}

// TestShareWarning: a share that wipes nothing says that the organization can read
// what its creator typed in, and names the option that wipes it. One that waits
// for a wipe says so instead, and why its visibility reads private. Both shares
// answer the same.
func TestShareWarning(t *testing.T) {
	const (
		warning = "This share wiped no logins"
		private = "Until then its visibility reads private."
	)
	ext, validators := memAPIExt(t), coreCompatValidators(t)
	for _, tt := range []struct {
		name             string
		pending, restart bool
		warns            bool
		says             string
	}{
		{name: "nothing to wipe", warns: true, says: "bbraft share ID --wipe"},
		{name: "running with logins", pending: true, restart: true, says: "Stop and resume it"},
		{name: "stopped with logins", pending: true, says: "next start wipes your logins"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			row := lifecycleCompatSandbox()
			row.Visibility = db.VisibilityShared
			row.HoldsCreatorLogins, row.WipePending = tt.pending, tt.pending
			store := &shareAPIStore{result: db.ShareResult{Sandbox: row, RestartRequired: tt.restart}}
			h, err := api.NewShareHandlers(store, nil)
			if err != nil {
				t.Fatal(err)
			}
			request := lifecycleCompatPath(coreCompatRequest(http.MethodPost, api.PathSandboxShare, "", coreCompatOwner), memAPISandbox, "")
			v1 := coreCompatServe(h.ShareSandbox, request)
			coreCompatAssert(t, validators, "share", http.StatusOK, v1)
			var got api.ShareResponse
			if err := json.Unmarshal(v1.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(got.Message, warning) != tt.warns || !strings.Contains(got.Message, tt.says) {
				t.Errorf("message = %q; want the warning %v and %q", got.Message, tt.warns, tt.says)
			}
			if strings.HasSuffix(got.Message, private) != tt.pending {
				t.Errorf("message = %q; want %q at its end: %v", got.Message, private, tt.pending)
			}
			if got.RestartRequired != tt.restart {
				t.Errorf("restartRequired = %v, want %v", got.RestartRequired, tt.restart)
			}
			body := memAPICall(t, ext, h.ShareSandboxOptions, "bbraftShareSandbox", http.MethodPost, api.PathSandboxShareOptions, "", coreCompatOwner, http.StatusOK)
			var a, b any
			if err := errors.Join(json.Unmarshal(body, &a), json.Unmarshal(v1.Body.Bytes(), &b)); err != nil {
				t.Fatal(err)
			}
			// Member order is not fixed by the encoder; the values are.
			if !reflect.DeepEqual(a, b) {
				t.Errorf("the share with options answers %s, the v1 share %s", body, v1.Body)
			}
		})
	}
}

// TestShareOptions: only a body with wipe true asks for the wipe, and a body that
// is not understood shares nothing.
func TestShareOptions(t *testing.T) {
	ext := memAPIExt(t)
	for _, tt := range []struct {
		body   string
		status int
		wipe   bool
	}{
		{body: ``, status: http.StatusOK},
		{body: `{}`, status: http.StatusOK},
		{body: `{"wipe":false}`, status: http.StatusOK},
		{body: `{"wipe":true}`, status: http.StatusOK, wipe: true},
		{body: `{"wipe":"yes"}`, status: http.StatusBadRequest},
		{body: `{"wipes":true}`, status: http.StatusBadRequest},
		{body: `[]`, status: http.StatusBadRequest},
	} {
		t.Run(tt.body, func(t *testing.T) {
			row := lifecycleCompatSandbox()
			row.Visibility = db.VisibilityShared
			store := &shareAPIStore{result: db.ShareResult{Sandbox: row}}
			h, err := api.NewShareHandlers(store, nil)
			if err != nil {
				t.Fatal(err)
			}
			memAPICall(t, ext, h.ShareSandboxOptions, "bbraftShareSandbox", http.MethodPost, api.PathSandboxShareOptions, tt.body, coreCompatOwner, tt.status)
			if tt.status != http.StatusOK {
				if len(store.wipes) != 0 {
					t.Error("a refused request shared the sandbox")
				}
				return
			}
			if len(store.wipes) != 1 || store.wipes[0] != tt.wipe {
				t.Errorf("the store was asked with wipe %v, want once with %v", store.wipes, tt.wipe)
			}
		})
	}
}
