package storage

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// recentTestKeys returns n distinct valid manifest keys, each of its own
// sandbox.
func recentTestKeys(n int) []RecentManifest {
	keys := make([]RecentManifest, n)
	for i := range n {
		keys[i] = RecentManifest{Key: snapformat.ManifestKey(uuid.NewV7().String(), uint32(i)), Sandbox: ids.Sandbox()}
	}
	return keys
}

// recentWriteFile puts body at phase2/recent-manifests.json directly (the
// store's own writer can be trusted to produce a valid file, so malformed
// input has to be written around it).
func recentWriteFile(t *testing.T, s *Store, body []byte) {
	t.Helper()
	dir := filepath.Join(s.DataDir(), phase2Dir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, recentManifestsName), body, 0o600); err != nil {
		t.Fatal(err)
	}
}

// recentEncode encodes keys in the file's format, bypassing the writer's
// limits.
func recentEncode(t *testing.T, keys []RecentManifest) []byte {
	t.Helper()
	raw, err := json.Marshal(recentManifestsFile{Version: recentManifestsSchema, Manifests: keys})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestRecentManifestsRoundTrip proves a written list reads back unchanged,
// the file sits in phase2/ with mode 0600, and each atomic replace leaves no
// temporary file behind.
func TestRecentManifestsRoundTrip(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	keys := recentTestKeys(3)
	if got, err := s.ReadRecentManifests(); err != nil || len(got) != 0 {
		t.Fatalf("ReadRecentManifests of a fresh store = %v, %v; want empty", got, err)
	}
	if err := s.WriteRecentManifests(keys); err != nil {
		t.Fatalf("WriteRecentManifests: %v", err)
	}
	got, err := s.ReadRecentManifests()
	if err != nil || !slices.Equal(got, keys) {
		t.Fatalf("ReadRecentManifests = %v, %v; want %v", got, err, keys)
	}
	file := filepath.Join(s.DataDir(), phase2Dir, recentManifestsName)
	info, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		t.Fatalf("%s mode %v, want a regular file 0600", file, info.Mode())
	}
	for range 2 {
		entries, err := os.ReadDir(filepath.Dir(file))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if filepath.Ext(e.Name()) == manifestTmpExt {
				t.Fatalf("temporary file %s left behind", e.Name())
			}
		}
		if err := s.WriteRecentManifests(keys[:1]); err != nil {
			t.Fatalf("replace WriteRecentManifests: %v", err)
		}
	}
	if got, err := s.ReadRecentManifests(); err != nil || !slices.Equal(got, keys[:1]) {
		t.Fatalf("after replace ReadRecentManifests = %v, %v; want %v", got, err, keys[:1])
	}
}

// TestRecentManifestsMissingFile: neither the phase2 directory nor the file
// exists yet, which is an empty list, not an error.
func TestRecentManifestsMissingFile(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	if _, err := os.Lstat(filepath.Join(s.DataDir(), phase2Dir)); !os.IsNotExist(err) {
		t.Fatalf("a fresh store has %s: %v", phase2Dir, err)
	}
	got, err := s.ReadRecentManifests()
	if err != nil || len(got) != 0 {
		t.Fatalf("ReadRecentManifests = %v, %v; want an empty list", got, err)
	}
}

// TestRecentManifestsCorruptFile: a file that does not decode is an error,
// and the next write replaces it.
func TestRecentManifestsCorruptFile(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	for _, body := range []string{"", "{", `{"version":2,"manifests":[]} trailing`} {
		recentWriteFile(t, s, []byte(body))
		if _, err := s.ReadRecentManifests(); err == nil {
			t.Fatalf("ReadRecentManifests accepted the corrupt file %q", body)
		}
	}
	keys := recentTestKeys(1)
	if err := s.WriteRecentManifests(keys); err != nil {
		t.Fatalf("overwriting a corrupt file: %v", err)
	}
	if got, err := s.ReadRecentManifests(); err != nil || !slices.Equal(got, keys) {
		t.Fatalf("ReadRecentManifests after the overwrite = %v, %v; want %v", got, err, keys)
	}
}

// TestRecentManifestsUnknownMember: the file's schema is exact: an unknown
// member, a wrong version or a missing version/member is refused.
func TestRecentManifestsUnknownMember(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	for _, body := range []string{
		`{"version":2,"manifests":[],"extra":true}`,
		`{"version":3,"manifests":[]}`,
		`{"version":2,"manifests":[{"key":"manifests/01890a5d-ac96-774b-bcce-b302099a8057/1.json.zst"}]}`,
		`{"version":2,"manifests":[{"key":"manifests/01890a5d-ac96-774b-bcce-b302099a8057/1.json.zst","sandbox":"bx_1"}]}`,
		`{"manifests":[]}`,
		`{}`,
	} {
		recentWriteFile(t, s, []byte(body))
		if _, err := s.ReadRecentManifests(); err == nil {
			t.Fatalf("ReadRecentManifests accepted %s", body)
		}
	}
}

// TestRecentManifestsBadKey: every listed key must be a manifest key, and
// the writer refuses one that is not.
func TestRecentManifestsBadKey(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	for _, body := range []string{
		`{"version":2,"manifests":[{"key":"not-a-manifest-key","sandbox":"bx_23456789"}]}`,
		`{"version":2,"manifests":[{"key":"","sandbox":"bx_23456789"}]}`,
		`{"version":2,"manifests":[{"key":"chains/not-a-uuid/manifests/00000001","sandbox":"bx_23456789"}]}`,
	} {
		recentWriteFile(t, s, []byte(body))
		if _, err := s.ReadRecentManifests(); err == nil {
			t.Fatalf("ReadRecentManifests accepted %s", body)
		}
	}
	if err := s.WriteRecentManifests([]RecentManifest{{Key: "not-a-manifest-key", Sandbox: ids.Sandbox()}}); err == nil {
		t.Fatal("WriteRecentManifests accepted a bad key")
	}
}

// TestRecentManifestsDuplicateKeyRefused: the contract's recent manifests
// list has no repeats, so a file with one is refused.
func TestRecentManifestsDuplicateKeyRefused(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	key := recentTestKeys(1)[0]
	recentWriteFile(t, s, recentEncode(t, []RecentManifest{key, key}))
	if _, err := s.ReadRecentManifests(); err == nil || !strings.Contains(err.Error(), "repeats") {
		t.Fatalf("ReadRecentManifests of a repeated key = %v, want a refusal", err)
	}
}

// TestRecentManifestsWriteDuplicateKeyRefused: the writer refuses a repeated
// key too.
func TestRecentManifestsWriteDuplicateKeyRefused(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	key := recentTestKeys(1)[0]
	if err := s.WriteRecentManifests([]RecentManifest{key, key}); err == nil || !strings.Contains(err.Error(), "repeats") {
		t.Fatalf("WriteRecentManifests of a repeated key = %v, want a refusal", err)
	}
}

// TestRecentManifestsTooManyKeys: the contract's limit is 64, enforced when
// reading a file and when writing one.
func TestRecentManifestsTooManyKeys(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	keys := recentTestKeys(MaxRecentManifests + 1)
	recentWriteFile(t, s, recentEncode(t, keys))
	if _, err := s.ReadRecentManifests(); err == nil || !strings.Contains(err.Error(), "at most") {
		t.Fatalf("ReadRecentManifests of %d keys = %v, want a refusal", len(keys), err)
	}
	if err := s.WriteRecentManifests(keys); err == nil || !strings.Contains(err.Error(), "at most") {
		t.Fatalf("WriteRecentManifests of %d keys = %v, want a refusal", len(keys), err)
	}
	keys = keys[:MaxRecentManifests]
	if err := s.WriteRecentManifests(keys); err != nil {
		t.Fatalf("WriteRecentManifests of exactly %d keys: %v", len(keys), err)
	}
	if got, err := s.ReadRecentManifests(); err != nil || !slices.Equal(got, keys) {
		t.Fatalf("ReadRecentManifests of %d keys = %v, %v", len(keys), got, err)
	}
}

// TestRecentManifestsOversizeFile: a file over the size bound is refused
// before it is decoded.
func TestRecentManifestsOversizeFile(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	body := `{"version":1,"manifests":[],"pad":"` + strings.Repeat("a", recentManifestsMaxSize) + `"}`
	recentWriteFile(t, s, []byte(body))
	if _, err := s.ReadRecentManifests(); err == nil || !strings.Contains(err.Error(), "over") {
		t.Fatalf("ReadRecentManifests of an oversize file = %v, want a size refusal", err)
	}
}

// TestRecentManifestsSymlink: a link in the file's place is not followed,
// even a relative one to a valid list, and the next write replaces it.
func TestRecentManifestsSymlink(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	keys := recentTestKeys(1)
	recentWriteFile(t, s, recentEncode(t, keys))
	file := filepath.Join(s.DataDir(), phase2Dir, recentManifestsName)
	if err := os.Rename(file, filepath.Join(filepath.Dir(file), "elsewhere")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("elsewhere", file); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ReadRecentManifests(); err == nil {
		t.Fatalf("ReadRecentManifests followed a symlink: %v", got)
	}
	if err := s.WriteRecentManifests(keys); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ReadRecentManifests(); err != nil || !slices.Equal(got, keys) {
		t.Fatalf("ReadRecentManifests after the write = %v, %v; want %v", got, err, keys)
	}
}

// TestRecentManifestsVersion1Dropped: a file of schema version 1 names no
// sandbox per key, so no erase could take a key out: it reads as an empty
// list, and the next write replaces it.
func TestRecentManifestsVersion1Dropped(t *testing.T) {
	s := phase2TestStore(t, t.TempDir(), nil)
	recentWriteFile(t, s, []byte(`{"version":1,"manifests":["manifests/01890a5d-ac96-774b-bcce-b302099a8057/1.json.zst"]}`))
	if got, err := s.ReadRecentManifests(); err != nil || len(got) != 0 {
		t.Fatalf("ReadRecentManifests of version 1 = %v, %v; want an empty list", got, err)
	}
}
