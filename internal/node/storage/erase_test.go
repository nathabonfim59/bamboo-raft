package storage

import (
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
)

// eraseHeld holds the inode of one file, as a jailed tool holds its target.
type eraseHeld struct{ dev, ino uint64 }

func (h *eraseHeld) TargetHeld(dev, ino uint64) bool { return h != nil && dev == h.dev && ino == h.ino }

// erasePlantFile writes rel below the data directory.
func erasePlantFile(t *testing.T, s *Store, rel string) string {
	t.Helper()
	name := filepath.Join(s.DataDir(), rel)
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}

// TestCopies: the copies of an id are its vms/ directory and the names under
// orphans/ and removing/ that are the id or begin with it and a dash; a name
// that names no sandbox is reported, another id's copy is not.
func TestCopies(t *testing.T) {
	s := newTestStore(t)
	const id, other = "bx_2345678a", "bx_2345678b"
	for _, rel := range []string{
		"vms/" + id + "/vm.json", "vms/" + other + "/vm.json",
		"orphans/" + id + "-1-ab/x", "orphans/" + id + "/x", "orphans/" + other + "-1-ab/x",
		"orphans/" + id + "c-1-ab/x", "orphans/garbage",
		"removing/" + id + "-2-cd/x",
	} {
		erasePlantFile(t, s, rel)
	}
	copies, unparseable, err := s.Copies(id)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, c := range copies {
		got = append(got, c.String())
	}
	slices.Sort(got)
	want := []string{"orphans/" + id, "orphans/" + id + "-1-ab", "removing/" + id + "-2-cd", "vms/" + id}
	if !slices.Equal(got, want) {
		t.Fatalf("Copies = %v, want %v", got, want)
	}
	slices.Sort(unparseable)
	if want := []string{"orphans/" + id + "c-1-ab", "orphans/garbage"}; !slices.Equal(unparseable, want) {
		t.Fatalf("unparseable = %v, want %v", unparseable, want)
	}
	if _, _, err := s.Copies("../x"); err == nil {
		t.Fatal("Copies accepted an invalid id")
	}
}

// TestRemoveCopy: vms/<id> is set aside in one rename before its removal; a
// symlink is removed, not followed; a copy a tool holds stays; a copy that is
// gone is success; anything that is not a copy is refused.
func TestRemoveCopy(t *testing.T) {
	const id = "bx_2345678a"
	t.Run("vm directory", func(t *testing.T) {
		s := newTestStore(t)
		erasePlantFile(t, s, "vms/"+id+"/disk.qcow2")
		if err := s.RemoveCopy(t.Context(), Copy{vmsDir, id}); err != nil {
			t.Fatal(err)
		}
		for _, dir := range []string{vmsDir, removingDir} {
			if names, err := s.listNames(dir); err != nil || len(names) != 0 {
				t.Fatalf("%s holds %v, %v", dir, names, err)
			}
		}
		if err := s.RemoveCopy(t.Context(), Copy{vmsDir, id}); err != nil {
			t.Fatalf("removing a gone copy: %v", err)
		}
	})
	t.Run("symlink", func(t *testing.T) {
		s := newTestStore(t)
		outside := t.TempDir()
		keep := filepath.Join(outside, "keep")
		if err := os.WriteFile(keep, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(s.DataDir(), orphansDir, id+"-1-ab")); err != nil {
			t.Fatal(err)
		}
		// With tools on the node: the link is not walked for a hold either.
		s.cfg.Leases = &eraseHeld{}
		if err := s.RemoveCopy(t.Context(), Copy{orphansDir, id + "-1-ab"}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Lstat(filepath.Join(s.DataDir(), orphansDir, id+"-1-ab")); !os.IsNotExist(err) {
			t.Fatalf("the symlink is still there: %v", err)
		}
		if _, err := os.Stat(keep); err != nil {
			t.Fatalf("the symlink's target was touched: %v", err)
		}
	})
	t.Run("vm directory fails aside", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root removes what a mode forbids")
		}
		s := newTestStore(t)
		erasePlantFile(t, s, "vms/"+id+"/sub/disk.qcow2")
		sub := filepath.Join(s.DataDir(), vmsDir, id, "sub")
		if err := os.Chmod(sub, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = filepath.WalkDir(s.DataDir(), func(p string, d os.DirEntry, err error) error {
				if err == nil && d.IsDir() {
					_ = os.Chmod(p, 0o700)
				}
				return nil
			})
		})
		if err := s.RemoveCopy(t.Context(), Copy{vmsDir, id}); err == nil {
			t.Fatal("RemoveCopy succeeded")
		}
		if _, err := os.Lstat(filepath.Join(s.DataDir(), vmsDir, id)); !os.IsNotExist(err) {
			t.Fatalf("a failed removal left vms/%s: %v", id, err)
		}
	})
	t.Run("held", func(t *testing.T) {
		s := newTestStore(t)
		name := erasePlantFile(t, s, "orphans/"+id+"-1-ab/disk.qcow2")
		var st syscall.Stat_t
		if err := syscall.Stat(name, &st); err != nil {
			t.Fatal(err)
		}
		s.cfg.Leases = &eraseHeld{dev: uint64(st.Dev), ino: st.Ino}
		if err := s.RemoveCopy(t.Context(), Copy{orphansDir, id + "-1-ab"}); err == nil {
			t.Fatal("a held copy was removed")
		}
		if _, err := os.Stat(name); err != nil {
			t.Fatalf("the held copy is gone: %v", err)
		}
	})
	t.Run("not a copy", func(t *testing.T) {
		s := newTestStore(t)
		for _, c := range []Copy{{vmsDir, id + "-1-ab"}, {"snapshots", id}, {orphansDir, "garbage"}, {orphansDir, "../" + id}} {
			if err := s.RemoveCopy(t.Context(), c); err == nil {
				t.Errorf("RemoveCopy(%s) succeeded", c)
			}
		}
	})
}

// TestRemoveVMSetsAside: DeleteVM's removal leaves neither vms/<id> nor a
// half-removed copy.
func TestRemoveVMSetsAside(t *testing.T) {
	s := newTestStore(t)
	const id = "bx_2345678a"
	erasePlantFile(t, s, "vms/"+id+"/sub/disk.qcow2")
	if err := s.RemoveVM(id); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{vmsDir, removingDir} {
		if names, err := s.listNames(dir); err != nil || len(names) != 0 {
			t.Fatalf("%s holds %v, %v", dir, names, err)
		}
	}
	if err := s.RemoveVM(id); err != nil {
		t.Fatalf("RemoveVM of a gone VM: %v", err)
	}
}

// TestStages: each stage reports the source its snapshot.json names, or ""
// when it can't tell; RemoveStage removes one, keeps a held one, refuses a
// name that is no stage key.
func TestStages(t *testing.T) {
	s := newTestStore(t)
	const id = "bx_2345678a"
	named, unknown, bad := SnapshotKey("named"), SnapshotKey("unknown"), SnapshotKey("bad")
	if err := os.MkdirAll(filepath.Join(s.DataDir(), snapshotStagingDir, named), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.DataDir(), snapshotStagingDir, named, snapshotManifestName), []byte(`{"sourceSandboxId":"`+id+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	erasePlantFile(t, s, snapshotStagingDir+"/"+unknown+"/disk.qcow2")
	erasePlantFile(t, s, snapshotStagingDir+"/"+bad+"/"+snapshotManifestName)
	erasePlantFile(t, s, snapshotStagingDir+"/not-a-key/x")
	stages, err := s.Stages()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, st := range stages {
		got[st.Key] = st.Source
	}
	if want := map[string]string{named: id, unknown: "", bad: ""}; len(got) != 3 || got[named] != id || got[unknown] != "" || got[bad] != "" {
		t.Fatalf("Stages = %v, want %v", got, want)
	}
	if err := s.RemoveStage(t.Context(), named); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(s.DataDir(), snapshotStagingDir, named)); !os.IsNotExist(err) {
		t.Fatalf("the stage is still there: %v", err)
	}
	if err := s.RemoveStage(t.Context(), "not-a-key"); err == nil {
		t.Fatal("RemoveStage accepted a name that is no stage key")
	}
}

// TestRemoveVMFailsAside: a removal that fails in the middle has already
// taken vms/<id> away in one rename; what is left is a copy of the id under
// removing/, which no start reads and the erase finds.
func TestRemoveVMFailsAside(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes what a mode forbids")
	}
	s := newTestStore(t)
	const id = "bx_2345678a"
	erasePlantFile(t, s, "vms/"+id+"/sub/disk.qcow2")
	sub := filepath.Join(s.DataDir(), vmsDir, id, "sub")
	if err := os.Chmod(sub, 0o500); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveVM(id); err == nil {
		t.Fatal("RemoveVM succeeded")
	}
	if _, err := os.Lstat(filepath.Join(s.DataDir(), vmsDir, id)); !os.IsNotExist(err) {
		t.Fatalf("vms/%s is still there: %v", id, err)
	}
	copies, _, err := s.Copies(id)
	if err != nil || len(copies) != 1 || copies[0].dir != removingDir {
		t.Fatalf("Copies = %v, %v; want the one under removing/", copies, err)
	}
	if err := filepath.WalkDir(filepath.Join(s.DataDir(), removingDir), func(p string, d os.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			err = os.Chmod(p, 0o700)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveCopy(t.Context(), copies[0]); err != nil {
		t.Fatal(err)
	}
}
