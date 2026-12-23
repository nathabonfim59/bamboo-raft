package db_test

// Desktop-gate persistence against PostgreSQL. These tests need
// BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// desktopHash stands in for the hash of the desktop token at epoch.
func desktopHash(epoch uint) []byte {
	sum := sha256.Sum256([]byte("desktop-" + strconv.FormatUint(uint64(epoch), 10)))
	return sum[:]
}

func desktopMustHost(t *testing.T, s *db.Store, sbx db.Sandbox, spec db.DesktopSpec) db.DesktopRoute {
	t.Helper()
	route, err := s.HostDesktop(t.Context(), sbx.OwnerID, sbx.ID, spec)
	if err != nil {
		t.Fatalf("host desktop: %v", err)
	}
	return route
}

func desktopHashColumn(t *testing.T, s *db.Store, sandboxID string) []byte {
	t.Helper()
	var hash []byte
	if err := s.Pool().QueryRow(t.Context(),
		`SELECT desktop_token_sha256 FROM sandboxes WHERE id = $1`, sandboxID).Scan(&hash); err != nil {
		t.Fatalf("read desktop hash: %v", err)
	}
	return hash
}

// TestHostDesktopEpochs pins the token rules: a protected desktop keeps its
// epoch and hash, going public retires both, and protecting it again mints a
// new epoch's token.
func TestHostDesktopEpochs(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)

	route := desktopMustHost(t, s, sbx, db.DesktopSpec{TokenSHA256: desktopHash})
	if route.Public || route.TokenEpoch != 0 {
		t.Fatalf("first protected: %+v", route)
	}
	if got := desktopHashColumn(t, s, sbx.ID); !bytes.Equal(got, desktopHash(0)) {
		t.Error("the stored hash is not the epoch-0 hash")
	}
	edge, err := s.EdgeDesktopRoute(t.Context(), name)
	if err != nil {
		t.Fatalf("edge desktop route: %v", err)
	}
	if !bytes.Equal(edge.TokenSHA256, desktopHash(0)) || edge.Public {
		t.Error("the edge route does not carry the epoch-0 hash")
	}

	again := desktopMustHost(t, s, sbx, db.DesktopSpec{TokenSHA256: desktopHash})
	if again != route {
		t.Errorf("a second protected call changed the route: %+v", again)
	}

	public := desktopMustHost(t, s, sbx, db.DesktopSpec{Public: true})
	if !public.Public || public.TokenEpoch != 1 {
		t.Errorf("public: %+v, want epoch 1", public)
	}
	if got := desktopHashColumn(t, s, sbx.ID); got != nil {
		t.Error("a public desktop kept a token hash")
	}
	edge, err = s.EdgeDesktopRoute(t.Context(), name)
	if err != nil {
		t.Fatalf("edge desktop route: %v", err)
	}
	if !edge.Public || edge.TokenSHA256 != nil {
		t.Error("the edge route did not go public")
	}

	protected := desktopMustHost(t, s, sbx, db.DesktopSpec{TokenSHA256: desktopHash})
	if protected.Public || protected.TokenEpoch != 1 {
		t.Errorf("protected after public: %+v, want epoch 1", protected)
	}
	if got := desktopHashColumn(t, s, sbx.ID); !bytes.Equal(got, desktopHash(1)) {
		t.Error("re-protecting did not mint the new epoch's hash")
	}
}

func TestHostDesktopNotFound(t *testing.T) {
	s := dbtestOpen(t)
	sbx, _ := hostingSandbox(t, s)
	spec := db.DesktopSpec{TokenSHA256: desktopHash}
	stranger := owner(t, s)

	if _, err := s.HostDesktop(t.Context(), sbx.OwnerID, "bx_99999999", spec); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("missing sandbox: %v", err)
	}
	if _, err := s.HostDesktop(t.Context(), stranger, sbx.ID, spec); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("foreign sandbox: %v", err)
	}
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), sbx.OwnerID, sbx.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HostDesktop(t.Context(), sbx.OwnerID, sbx.ID, spec); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("deleted sandbox: %v", err)
	}
}

func TestHostDesktopInvalidSpec(t *testing.T) {
	s := dbtestOpen(t)
	sbx, _ := hostingSandbox(t, s)

	if _, err := s.HostDesktop(t.Context(), uuid.Nil(), sbx.ID, db.DesktopSpec{TokenSHA256: desktopHash}); !errors.Is(err, db.ErrNoOwner) {
		t.Errorf("no owner: %v", err)
	}
	if _, err := s.HostDesktop(t.Context(), sbx.OwnerID, sbx.ID, db.DesktopSpec{}); err == nil {
		t.Error("accepted a protected desktop without a hash function")
	}
	short := db.DesktopSpec{TokenSHA256: func(uint) []byte { return []byte("short") }}
	if _, err := s.HostDesktop(t.Context(), sbx.OwnerID, sbx.ID, short); err == nil {
		t.Error("accepted a short token hash")
	}
	// A public call needs no hash function at all.
	if _, err := s.HostDesktop(t.Context(), sbx.OwnerID, sbx.ID, db.DesktopSpec{Public: true}); err != nil {
		t.Errorf("public without a hash function: %v", err)
	}
}

// TestHostDesktopNotify checks the desktop write announces the sandbox's
// current subdomain to the edge, like every other route change.
func TestHostDesktopNotify(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)

	conn, err := pgx.ConnectConfig(t.Context(), s.Pool().Config().ConnConfig)
	if err != nil {
		t.Fatal("listen: connect failed")
	}
	defer conn.Close(context.WithoutCancel(t.Context()))
	if _, err := conn.Exec(t.Context(), "LISTEN "+db.EdgeRoutesChannel); err != nil {
		t.Fatalf("listen: %v", err)
	}
	desktopMustHost(t, s, sbx, db.DesktopSpec{TokenSHA256: desktopHash})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			t.Fatalf("desktop write: no notification for %q: %v", name, err)
		}
		if n.Payload == name {
			return
		}
	}
}

// TestNodeHasFeatureStub pins the stand-in the lead replaces with the real
// nodes.features query: it answers false for everything.
func TestNodeHasFeatureStub(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 262144, DiskGiB: 2000})
	for _, feature := range []string{"desktop", "raw_ports", "anything"} {
		if has, err := s.NodeHasFeature(t.Context(), "node-a", feature); err != nil || has {
			t.Errorf("NodeHasFeature(%q) = %t, %v; want false, nil", feature, has, err)
		}
	}
	if has, err := s.NodeHasFeature(t.Context(), "node-missing", "desktop"); err != nil || has {
		t.Errorf("NodeHasFeature(missing) = %t, %v; want false, nil", has, err)
	}
}
