package db

// Unit tests of the memory snapshot store that need no PostgreSQL: the AAD of
// the sealed key, and the one selector builder every erase goes through.
// Helpers carry the memory prefix.

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"uuid"
)

var (
	memoryOwnerA = uuid.MustParse("0196b1d0-6c34-7cc0-9a8f-2a1d64c51c01")
	memoryOwnerB = uuid.MustParse("0196b1d0-6c34-7cc0-9a8f-2a1d64c51c02")
)

// TestMemoryAADBindsEveryField: changing the owner, the sandbox or the memory
// id changes the AAD, and a key sealed under one opens under no other; the
// field name is not the env's.
func TestMemoryAADBindsEveryField(t *testing.T) {
	base := memoryAAD(memoryOwnerA, "bx_aaaabbbb", "mem-1")
	cases := []struct {
		name string
		aad  []byte
	}{
		{"owner", memoryAAD(memoryOwnerB, "bx_aaaabbbb", "mem-1")},
		{"sandbox", memoryAAD(memoryOwnerA, "bx_bbbbcccc", "mem-1")},
		{"memory id", memoryAAD(memoryOwnerA, "bx_aaaabbbb", "mem-2")},
		{"the env field", aad(memoryOwnerA, "bx_aaaabbbb", "env")},
		{"the memory field without the id", aad(memoryOwnerA, "bx_aaaabbbb", "memory_key")},
	}
	e := mustAEAD(t, testMaster(t))
	key := bytes.Repeat([]byte{0x5a}, memoryKeySize)
	sealed, err := e.seal(key, base)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if _, err := e.open(sealed, base); err != nil {
		t.Fatalf("open with the same AAD: %v", err)
	}
	for _, tc := range cases {
		if bytes.Equal(tc.aad, base) {
			t.Errorf("%s: the AAD did not change", tc.name)
		}
		if _, err := e.open(sealed, tc.aad); err == nil {
			t.Errorf("%s: a key opened under another AAD", tc.name)
		}
	}
}

// TestMemoryAADIsJSON: the id is quoted, so no id can reach into another field.
func TestMemoryAADIsJSON(t *testing.T) {
	got := string(memoryAAD(memoryOwnerA, "bx_aaaabbbb", `x","sandbox":"y`))
	if strings.Count(got, `"sandbox":`) != 1 {
		t.Fatalf("the memory id broke out of its field: %s", got)
	}
	if !strings.HasSuffix(got, "}") || !strings.Contains(got, `"field":"memory_key"`) {
		t.Fatalf("unexpected AAD shape: %s", got)
	}
}

// TestMemorySealHidesKey: the sealed value holds no run of the plain key, and
// the error of a failed open holds neither raw, hex nor base64 of it.
func TestMemorySealHidesKey(t *testing.T) {
	e := mustAEAD(t, testMaster(t))
	key := make([]byte, memoryKeySize)
	for i := range key {
		key[i] = byte(0xa0 + i)
	}
	sealed, err := e.seal(key, memoryAAD(memoryOwnerA, "bx_aaaabbbb", "mem-1"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i+8 <= len(key); i++ {
		if bytes.Contains(sealed, key[i:i+8]) {
			t.Fatalf("the sealed value holds bytes %d..%d of the key", i, i+8)
		}
	}
	_, err = e.open(sealed, memoryAAD(memoryOwnerB, "bx_aaaabbbb", "mem-1"))
	if err == nil {
		t.Fatal("opened for another owner")
	}
	if memoryLeaks(err.Error(), key) {
		t.Fatalf("the open error holds the key (%d bytes of text)", len(err.Error()))
	}
}

// TestMemorySelectorWhere: each constructor selects on the columns it names,
// all through one builder; an empty selector is refused rather than matching
// every row.
func TestMemorySelectorWhere(t *testing.T) {
	env := uuid.MustParse("0196b1d0-6c34-7cc0-9a8f-2a1d64c51c03")
	at := time.Unix(1_700_000_000, 0)
	cases := []struct {
		name string
		sel  MemorySelector
		want string
		args int
	}{
		{"sandbox", MemoryOfSandbox(memoryOwnerA, "bx_aaaabbbb"), "owner_id = $1 AND sandbox_id = $2", 2},
		{"creator", MemoryOfCreator(memoryOwnerA),
			"EXISTS (SELECT 1 FROM sandboxes s WHERE s.id = memory_snapshots.sandbox_id AND s.created_by = $1 AND " + zdrCovered("s") + ")", 1},
		{"environment", MemoryOfEnvironment(env), "environment_id = $1", 1},
		{"git access", MemoryOfOwnerWithGitAccess(memoryOwnerA),
			"git_access AND $1 IN (owner_id, (SELECT e.owner_id FROM environments e WHERE e.id = memory_snapshots.environment_id))", 1},
		{"node", MemoryOfNode("node-a"), "node_id = $1", 1},
		{"memory id", MemoryByID("mem-1"), "memory_id = $1", 1},
		{"expired", MemoryExpiredBefore(at), "expires_at <= $1", 1},
	}
	for _, tc := range cases {
		got, args, err := tc.sel.where()
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if got != tc.want || len(args) != tc.args {
			t.Errorf("%s: where %q with %d args, want %q with %d", tc.name, got, len(args), tc.want, tc.args)
		}
	}
	if _, _, err := (MemorySelector{}).where(); err == nil {
		t.Fatal("an empty selector was accepted")
	}
}

// memoryLeaks reports whether text holds the key raw, as hex or as base64
// (standard and URL alphabets, padded or not).
func memoryLeaks(text string, key []byte) bool {
	forms := []string{
		string(key),
		hex.EncodeToString(key),
		strings.ToUpper(hex.EncodeToString(key)),
		base64.StdEncoding.EncodeToString(key),
		base64.RawStdEncoding.EncodeToString(key),
		base64.URLEncoding.EncodeToString(key),
		base64.RawURLEncoding.EncodeToString(key),
	}
	for _, f := range forms {
		if strings.Contains(text, f) {
			return true
		}
	}
	return false
}
