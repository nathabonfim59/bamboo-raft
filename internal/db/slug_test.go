package db_test

// Generated subdomains on admission: every create and fork stores a stable
// three-word slug, caller-chosen subdomains store verbatim, collisions on
// the live-subdomain index retry under a savepoint, and EnsureSubdomain
// fills in pre-slug rows idempotently. PostgreSQL tests: they skip unless
// BBRAFT_TEST_DATABASE_URL is set.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/slugwords"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// slugScriptReader serves each pick as a big-endian uint16 so a test
// controls exactly which list indexes the generator draws.
func slugScriptReader(picks ...uint16) io.Reader {
	var buf bytes.Buffer
	for _, p := range picks {
		var b [2]byte
		binary.BigEndian.PutUint16(b[:], p)
		buf.Write(b[:])
	}
	return &buf
}

// slugZeroReader is an inexhaustible reader of zero bytes: every pick draws
// index 0, so every generated slug is the same value.
type slugZeroReader struct{}

func (slugZeroReader) Read(p []byte) (int, error) { return len(p), nil }

// slugWant renders the slug a script of three equal picks produces.
func slugWant(first, second, noun int) string {
	return slugwords.Adjectives[first] + "-" + slugwords.Adjectives[second] + "-" + slugwords.Nouns[noun]
}

// slugCheck fails unless sub is a non-nil three-word subdomain.
func slugCheck(t *testing.T, sub *string) string {
	t.Helper()
	if sub == nil {
		t.Fatal("subdomain is nil, want a generated slug")
	}
	if err := db.ValidateSubdomain(*sub); err != nil {
		t.Fatalf("stored subdomain %q fails validation: %v", *sub, err)
	}
	if len(strings.Split(*sub, "-")) != 3 {
		t.Fatalf("subdomain %q is not three words", *sub)
	}
	return *sub
}

func TestCreateSandboxStoresGeneratedSubdomain(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)

	res := create(t, s, db.CreateSandboxParams{Owner: own})
	slug := slugCheck(t, res.Sandbox.Subdomain)

	// The slug is persisted, not just returned.
	row, err := s.Sandbox(t.Context(), own, res.Sandbox.ID)
	if err != nil {
		t.Fatalf("Sandbox: %v", err)
	}
	if row.Subdomain == nil || *row.Subdomain != slug {
		t.Fatalf("stored subdomain = %v, want %q", row.Subdomain, slug)
	}
}

func TestCreateSandboxesStoreDistinctSubdomains(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)

	out, err := s.CreateSandboxes(t.Context(), []db.CreateSandboxParams{
		{ID: ids.Sandbox(), Owner: own, NodeID: "node-a", Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10}},
		{ID: ids.Sandbox(), Owner: own, NodeID: "node-a", Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10}},
	})
	if err != nil {
		t.Fatalf("CreateSandboxes: %v", err)
	}
	first := slugCheck(t, out[0].Sandbox.Subdomain)
	second := slugCheck(t, out[1].Sandbox.Subdomain)
	if first == second {
		t.Fatalf("batch sandboxes share subdomain %q", first)
	}
}

func TestCreateSandboxRequestedSubdomain(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)

	chosen := "acme-staging"
	res := create(t, s, db.CreateSandboxParams{Owner: own, Subdomain: &chosen})
	if res.Sandbox.Subdomain == nil || *res.Sandbox.Subdomain != chosen {
		t.Fatalf("subdomain = %v, want %q", res.Sandbox.Subdomain, chosen)
	}

	// A taken caller-chosen subdomain fails instead of retrying.
	_, err := s.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: own, NodeID: "node-a",
		Reserve:   db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
		Subdomain: &chosen,
	})
	if !errors.Is(err, db.ErrSubdomainTaken) {
		t.Fatalf("duplicate requested subdomain: %v, want ErrSubdomainTaken", err)
	}

	// An invalid one never reaches the database.
	bad := "ACME"
	_, err = s.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: own, NodeID: "node-a",
		Reserve:   db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
		Subdomain: &bad,
	})
	if !errors.Is(err, db.ErrInvalidSubdomain) {
		t.Fatalf("invalid requested subdomain: %v, want ErrInvalidSubdomain", err)
	}
}

func TestCreateSandboxSlugCollisionRetry(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)

	// The script makes the first sandbox draw slug (0,1,0), then the second
	// sandbox's first attempt draw the same (a live collision), and its
	// retry draw (2,3,2).
	db.SetSlugRandForTest(s, slugScriptReader(0, 0, 0, 0, 0, 0, 2, 2, 2))
	first := create(t, s, db.CreateSandboxParams{Owner: own})
	if got := slugCheck(t, first.Sandbox.Subdomain); got != slugWant(0, 1, 0) {
		t.Fatalf("first subdomain = %q, want %q", got, slugWant(0, 1, 0))
	}
	second := create(t, s, db.CreateSandboxParams{Owner: own})
	if got := slugCheck(t, second.Sandbox.Subdomain); got != slugWant(2, 3, 2) {
		t.Fatalf("retried subdomain = %q, want %q", got, slugWant(2, 3, 2))
	}
}

func TestCreateSandboxSlugExhaustsAndFailsClosed(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)

	// A reader of zeros yields one fixed slug forever: the first create
	// stores it, the second collides on every attempt and fails closed
	// after the retry cap instead of answering success.
	db.SetSlugRandForTest(s, slugZeroReader{})
	create(t, s, db.CreateSandboxParams{Owner: own})
	_, err := s.CreateSandbox(t.Context(), db.CreateSandboxParams{
		Owner: own, NodeID: "node-a",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
	})
	if err == nil {
		t.Fatal("create over an always-taken slug succeeded")
	}
	if errors.Is(err, db.ErrSubdomainTaken) {
		t.Fatalf("generated-slug exhaustion surfaced as ErrSubdomainTaken: %v", err)
	}
	if !strings.Contains(err.Error(), "subdomain") {
		t.Fatalf("exhaustion error lacks context: %v", err)
	}
}

func TestAdmitForkStoresGeneratedSubdomain(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	source, _ := forkSourceReady(t, s, own)

	result, err := s.AdmitFork(t.Context(), forkAdmitParams(own, source.ID))
	if err != nil {
		t.Fatalf("admit fork: %v", err)
	}
	slug := slugCheck(t, result.Sandbox.Subdomain)
	if source.Subdomain != nil && *source.Subdomain == slug {
		t.Fatalf("fork reused the source subdomain %q", slug)
	}
}

func TestAdmitForkRequestedSubdomain(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	source, _ := forkSourceReady(t, s, own)

	p := forkAdmitParams(own, source.ID)
	p.IdempotencyKey = ""
	chosen := "fork-chosen"
	p.Subdomain = &chosen
	result, err := s.AdmitFork(t.Context(), p)
	if err != nil {
		t.Fatalf("admit fork: %v", err)
	}
	if result.Sandbox.Subdomain == nil || *result.Sandbox.Subdomain != chosen {
		t.Fatalf("fork subdomain = %v, want %q", result.Sandbox.Subdomain, chosen)
	}

	// A fork may not take the source's own live subdomain.
	p2 := forkAdmitParams(own, source.ID)
	p2.IdempotencyKey = ""
	p2.Subdomain = source.Subdomain
	if _, err := s.AdmitFork(t.Context(), p2); !errors.Is(err, db.ErrSubdomainTaken) {
		t.Fatalf("fork with the source's subdomain: %v, want ErrSubdomainTaken", err)
	}
}

func TestEnsureSubdomainAssignsNullRow(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)

	res := create(t, s, db.CreateSandboxParams{Owner: own})
	genExec(t, s, `UPDATE sandboxes SET subdomain = NULL WHERE id = $1`, res.Sandbox.ID)

	got, err := s.EnsureSubdomain(t.Context(), own, res.Sandbox.ID)
	if err != nil {
		t.Fatalf("EnsureSubdomain: %v", err)
	}
	slugCheck(t, &got)
	row, err := s.Sandbox(t.Context(), own, res.Sandbox.ID)
	if err != nil || row.Subdomain == nil || *row.Subdomain != got {
		t.Fatalf("stored subdomain = %v err=%v, want %q", row.Subdomain, err, got)
	}
}

func TestEnsureSubdomainKeepsExisting(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)

	res := create(t, s, db.CreateSandboxParams{Owner: own})
	want := slugCheck(t, res.Sandbox.Subdomain)
	got, err := s.EnsureSubdomain(t.Context(), own, res.Sandbox.ID)
	if err != nil {
		t.Fatalf("EnsureSubdomain: %v", err)
	}
	if got != want {
		t.Fatalf("EnsureSubdomain = %q, want the stored %q", got, want)
	}
}

func TestEnsureSubdomainConcurrentCallersAgree(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)

	res := create(t, s, db.CreateSandboxParams{Owner: own})
	genExec(t, s, `UPDATE sandboxes SET subdomain = NULL WHERE id = $1`, res.Sandbox.ID)

	var (
		wg     sync.WaitGroup
		values = make([]string, 2)
		errs   = make([]error, 2)
	)
	for i := range 2 {
		wg.Go(func() {
			values[i], errs[i] = s.EnsureSubdomain(t.Context(), own, res.Sandbox.ID)
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("caller %d: %v", i, err)
		}
	}
	if values[0] == "" || values[0] != values[1] {
		t.Fatalf("concurrent EnsureSubdomain = %q and %q", values[0], values[1])
	}
}

func TestEnsureSubdomainUnknownForeignDeleted(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)
	other := owner(t, s)

	res := create(t, s, db.CreateSandboxParams{Owner: own})
	genExec(t, s, `UPDATE sandboxes SET subdomain = NULL WHERE id = $1`, res.Sandbox.ID)

	if _, err := s.EnsureSubdomain(t.Context(), other, res.Sandbox.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("foreign owner: %v, want ErrNotFound", err)
	}
	if _, err := s.EnsureSubdomain(t.Context(), own, ids.Sandbox()); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("missing id: %v, want ErrNotFound", err)
	}
	genExec(t, s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, res.Sandbox.ID)
	if _, err := s.EnsureSubdomain(t.Context(), own, res.Sandbox.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("deleted sandbox: %v, want ErrNotFound", err)
	}
}

func TestEnsureSubdomainCollisionRetryAndExhaustion(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 100})
	own := owner(t, s)

	// The holder owns slug (0,1,0); a zeros reader keeps offering it, so
	// EnsureSubdomain on a NULL row collides until the cap and fails closed.
	db.SetSlugRandForTest(s, slugZeroReader{})
	create(t, s, db.CreateSandboxParams{Owner: own})

	chosen := "fill-me"
	target := create(t, s, db.CreateSandboxParams{Owner: own, Subdomain: &chosen})
	genExec(t, s, `UPDATE sandboxes SET subdomain = NULL WHERE id = $1`, target.Sandbox.ID)

	if _, err := s.EnsureSubdomain(t.Context(), own, target.Sandbox.ID); err == nil {
		t.Fatal("EnsureSubdomain over an always-taken slug succeeded")
	} else if errors.Is(err, db.ErrNotFound) || errors.Is(err, db.ErrSubdomainTaken) {
		t.Fatalf("exhaustion surfaced as %v, want an internal error", err)
	}
}
