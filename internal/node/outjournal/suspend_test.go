package outjournal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestSuspendMarkSurvivesReopen: Suspend marks a journal durably (the mark is
// in its directory), a reopened store reads it back without ending the
// journal, Resume removes it, and an ended journal is never suspended.
func TestSuspendMarkSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, testOptions(dir))
	j := mustCreate(t, s, Spec{ProcessID: 3})
	j.Start(time.Now())
	j.Append(Stdout, []byte("before the snapshot\n"))
	if j.Suspended() {
		t.Fatal("a new journal is suspended")
	}
	if err := j.Suspend(); err != nil {
		t.Fatal(err)
	}
	if err := j.Suspend(); err != nil { // idempotent
		t.Fatal(err)
	}
	if !j.Suspended() {
		t.Fatal("not suspended after Suspend")
	}
	if _, err := os.Stat(filepath.Join(dir, sbA, "c1", suspendedName)); err != nil {
		t.Fatalf("the mark is not on the disk: %v", err)
	}
	mustClose(t, s)

	s = mustOpen(t, testOptions(dir))
	j = mustGet(t, s, sbA, "c1")
	if !j.Suspended() || j.Ended() {
		t.Fatalf("after reopen: suspended %v ended %v; want suspended, open", j.Suspended(), j.Ended())
	}
	if got := j.End(Stdout); got != int64(len("before the snapshot\n")) {
		t.Fatalf("stdout end %d after reopen", got)
	}
	if err := j.Resume(); err != nil {
		t.Fatal(err)
	}
	if j.Suspended() {
		t.Fatal("suspended after Resume")
	}
	if _, err := os.Stat(filepath.Join(dir, sbA, "c1", suspendedName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the mark is still on the disk: %v", err)
	}
	if err := j.Suspend(); err != nil {
		t.Fatal(err)
	}
	j.Finish(End{Status: nodev1.CommandStatus_COMMAND_STATUS_LOST, Truncated: true})
	if j.Suspended() {
		t.Fatal("an ended journal reads suspended")
	}
	if err := j.Suspend(); !errors.Is(err, ErrEnded) {
		t.Fatalf("Suspend of an ended journal: %v, want ErrEnded", err)
	}
	mustClose(t, s)
}
