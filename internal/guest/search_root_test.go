//go:build linux

package guest_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// TestRootReplaceOwner runs only as root in a throwaway VM:
//
//	BBRAFT_TEST_FILES_ROOT=1 sudo -E go test ./internal/guest -run TestRootReplaceOwner -v
//
// The helper that runs a replace has dropped to the sandbox user, so it
// can't give a new file another owner. A file owned by someone else comes
// back "failed", unchanged, with no staging file left in its directory,
// while a file of the sandbox user is replaced and keeps its owner and mode.
// It skips unless BBRAFT_TEST_FILES_ROOT=1 (see requireRootFiles).
func TestRootReplaceOwner(t *testing.T) {
	h := newRootHelperHarness(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	own := fileWrite(t, h.home, "dir/own.txt", "foo\n", 0o640)
	if err := os.Chown(own, rootSandboxUID, rootSandboxUID); err != nil {
		t.Fatal(err)
	}
	other := fileWrite(t, h.home, "dir/other.txt", "foo\n", 0o644) // owned by root
	if err := os.Chown(filepath.Dir(own), rootSandboxUID, rootSandboxUID); err != nil {
		t.Fatal(err)
	}
	inode := func(p string) (ino uint64, uid uint32) {
		t.Helper()
		fi, err := os.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		st := fi.Sys().(*syscall.Stat_t)
		return st.Ino, st.Uid
	}
	ownIno, _ := inode(own)
	otherIno, _ := inode(other)

	res, err := h.c.ReplaceInFiles(ctx, &guestv1.ReplaceInFilesRequest{
		Paths: []string{"dir/other.txt", "dir/own.txt"}, Pattern: "foo", NewValue: "bar",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Results) != 2 || res.Results[0].Ok || res.Results[0].Error != "failed" || !res.Results[1].Ok || res.Results[1].Replacements != 1 {
		t.Fatalf("results %v, want failed for the root-owned file and ok for the sandbox user's", res.Results)
	}
	if b, err := os.ReadFile(other); err != nil || string(b) != "foo\n" {
		t.Errorf("the root-owned file holds %q (%v), want it unchanged", b, err)
	}
	if ino, uid := inode(other); ino != otherIno || uid != 0 {
		t.Errorf("the root-owned file is inode %d owner %d, was inode %d owner 0", ino, uid, otherIno)
	}
	if b, err := os.ReadFile(own); err != nil || string(b) != "bar\n" {
		t.Errorf("the sandbox user's file holds %q (%v), want the replacement", b, err)
	}
	if ino, uid := inode(own); ino == ownIno || uid != rootSandboxUID {
		t.Errorf("the sandbox user's file is inode %d owner %d: want a new inode (was %d) and its owner %d", ino, uid, ownIno, rootSandboxUID)
	}
	if fi, err := os.Stat(own); err != nil || fi.Mode().Perm() != 0o640 {
		t.Errorf("mode of the replaced file %v (%v), want 0640", fi.Mode(), err)
	}
	entries, err := os.ReadDir(filepath.Dir(own))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if want := []string{"other.txt", "own.txt"}; !slices.Equal(names, want) {
		t.Errorf("directory holds %v, want %v: no staging file may stay", names, want)
	}
}
