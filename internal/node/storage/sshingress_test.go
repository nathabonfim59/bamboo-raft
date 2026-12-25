package storage

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// sshIngressTestInode is the inode of the VM's manifest: a write replaces the
// file, so an unchanged inode means nothing was written.
func sshIngressTestInode(t *testing.T, s *Store, id string) uint64 {
	t.Helper()
	fi, err := os.Stat(filepath.Join(s.VMDir(id), manifestName))
	if err != nil {
		t.Fatal(err)
	}
	return fi.Sys().(*syscall.Stat_t).Ino
}

// TestCommitSSHIngressClosed: the flag is written and read back, kept by every
// stop, start and revert, cleared only by an open, not written when it already
// says so, and absent (open) in a record written without it.
func TestCommitSSHIngressClosed(t *testing.T) {
	s, _ := stopTestStore(t)
	id := "bx_22222222"
	stopTestVM(t, s, id)
	read := func(when string) VMMeta {
		t.Helper()
		got, err := s.ReadVM(id)
		if err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		return got
	}
	if read("a new VM").SSHIngressClosed {
		t.Fatal("a new VM is closed")
	}
	raw, err := os.ReadFile(filepath.Join(s.VMDir(id), manifestName))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "sshIngressClosed") {
		t.Errorf("an open record names the field: %s", raw)
	}

	if err := s.CommitSSHIngressClosed(id, true); err != nil {
		t.Fatal(err)
	}
	if !read("after the close").SSHIngressClosed {
		t.Fatal("the close was not recorded")
	}
	inode := sshIngressTestInode(t, s, id)
	if err := s.CommitSSHIngressClosed(id, true); err != nil {
		t.Fatal(err)
	}
	if sshIngressTestInode(t, s, id) != inode {
		t.Error("a close of a closed VM wrote the record again")
	}

	steps := []struct {
		name string
		do   func() error
	}{
		{"CommitStopped", func() error { return s.CommitStopped(id, 1000) }},
		{"PrepareStart", func() error {
			return s.PrepareStart(id, Resources{VCPUs: 2, MemoryMiB: 2048, DiskGiB: testGiB}, nil, "first", true)
		}},
		{"RevertStart", func() error {
			return s.RevertStart(id, Resources{VCPUs: 2, MemoryMiB: 2048, DiskGiB: testGiB}, nil, "first", false)
		}},
		{"CommitReady", func() error {
			_, err := s.CommitReady(id, 2000)
			return err
		}},
		{"CommitFenced", func() error { return s.CommitFenced(id, 3000) }},
		{"CommitIngressOpen", func() error { return s.CommitIngressOpen(id) }},
		{"CommitEnvCleared", func() error { return s.CommitEnvCleared(id) }},
	}
	for _, step := range steps {
		if err := step.do(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if !read(step.name).SSHIngressClosed {
			t.Errorf("%s opened a closed ingress", step.name)
		}
	}

	if err := s.CommitSSHIngressClosed(id, false); err != nil {
		t.Fatal(err)
	}
	if read("after the open").SSHIngressClosed {
		t.Error("the open was not recorded")
	}
	if err := s.CommitSSHIngressClosed("bx_33333333", true); err == nil {
		t.Error("an unknown VM is no error")
	}
}
