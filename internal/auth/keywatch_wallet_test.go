package auth

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
)

// keyWatchWallet answers one error and keeps the wallet it was asked about.
type keyWatchWallet struct {
	end    error
	wallet chan string
}

func (c keyWatchWallet) CheckKey(_ context.Context, _, wallet string) error {
	select {
	case c.wallet <- wallet:
	default:
	}
	return c.end
}

// TestWatchKeyEndsWithTheAccess: every check of the request runs with the key's, in
// order. One that cannot tell keeps the request, and ErrAccessEnded ends it.
func TestWatchKeyEndsWithTheAccess(t *testing.T) {
	ctx := WithIdentity(t.Context(), Identity{Owner: "the-wallet", KeyID: "key-1"})
	ctx = WithKeyWatch(ctx, &KeyWatch{
		Checker: keyWatchWallet{wallet: make(chan string, 1)}, Every: time.Millisecond, Log: slog.New(slog.DiscardHandler),
	})
	// Both run on the watch's goroutine, which stop joins.
	first, second := 0, 0
	ctx = WithAccessCheck(ctx, func(context.Context) error {
		if first++; first == 1 {
			return errors.New("database unavailable")
		}
		return nil
	})
	ctx = WithAccessCheck(ctx, func(context.Context) error {
		if second++; second == 2 {
			return ErrAccessEnded
		}
		return nil
	})
	watched, stop := WatchKey(ctx)
	defer stop()
	select {
	case <-watched.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the watched context did not end with the access")
	}
	stop()
	if first != 3 || second != 2 {
		t.Errorf("the checks ran %d and %d times, want 3 and 2", first, second)
	}
	ended := KeyEnded(watched)
	if !errors.Is(ended, ErrAccessEnded) {
		t.Fatalf("KeyEnded = %v, want %v", ended, ErrAccessEnded)
	}
	for _, inStream := range []bool{true, false} {
		if got := KeyEndedError(ended, inStream); got.Code != apierr.CodeSandboxPrivate || got.Status != http.StatusForbidden {
			t.Errorf("KeyEndedError(inStream=%v) = %d %s, want 403 %s", inStream, got.Status, got.Code, apierr.CodeSandboxPrivate)
		}
	}
}

// TestWatchKeyEndsWithTheMembership: the watch checks the wallet the request
// acts for, and ends a stream whose person left it or was suspended.
func TestWatchKeyEndsWithTheMembership(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  error
		code string
	}{
		{"membership ended", ErrMembershipEnded, apierr.CodeNotOrgMember},
		{"suspended", ErrSuspended, apierr.CodeOrgSuspended},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checker := keyWatchWallet{end: tc.end, wallet: make(chan string, 1)}
			ctx := WithIdentity(t.Context(), Identity{Owner: "the-wallet", KeyID: "key-1"})
			ctx = WithKeyWatch(ctx, &KeyWatch{Checker: checker, Every: time.Millisecond, Log: slog.New(slog.DiscardHandler)})
			watched, stop := WatchKey(ctx)
			defer stop()
			select {
			case <-watched.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("the watched context did not end")
			}
			if got := <-checker.wallet; got != "the-wallet" {
				t.Errorf("checked wallet %q, want the request's", got)
			}
			ended := KeyEnded(watched)
			if !errors.Is(ended, tc.end) {
				t.Fatalf("KeyEnded = %v, want %v", ended, tc.end)
			}
			for _, inStream := range []bool{true, false} {
				got := KeyEndedError(ended, inStream)
				if got.Code != tc.code || got.Status != http.StatusForbidden {
					t.Errorf("KeyEndedError(inStream=%v) = %d %s, want 403 %s", inStream, got.Status, got.Code, tc.code)
				}
			}
		})
	}
}
