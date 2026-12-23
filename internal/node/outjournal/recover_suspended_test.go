package outjournal

import (
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestRecoverKeepsSuspended: a journal with the suspended mark and no end is
// recovered suspended and open, cut at every record boundary, in the same host
// boot and in another one (a started journal of another boot is otherwise ended
// LOST by the store). A resume after the restart goes on from the journal's end:
// the offsets continue, no gap, no repeat.
func TestRecoverKeepsSuspended(t *testing.T) {
	const chunks = 4
	for k := range chunks + 1 {
		for _, reboot := range []bool{false, true} {
			t.Run(fmt.Sprintf("after%dRecords/reboot=%v", k, reboot), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					dir := t.TempDir()
					s := mustOpen(t, testOptions(dir))
					j := mustCreate(t, s, Spec{ProcessID: 3})
					j.Start(time.Now())
					var written strings.Builder
					for i := range k {
						chunk := fmt.Sprintf("record %d\n", i)
						j.Append(Stdout, []byte(chunk))
						written.WriteString(chunk)
					}
					if err := j.Suspend(); err != nil {
						t.Fatal(err)
					}
					settle()
					opts := testOptions(copyDir(t, dir))
					mustClose(t, s)
					if reboot {
						opts.BootID = "boot-2"
					}
					s = mustOpen(t, opts)
					defer mustClose(t, s)
					j = mustGet(t, s, sbA, "c1")
					if j.Ended() || !j.Suspended() {
						t.Fatalf("recovered: ended %v suspended %v; want suspended, open", j.Ended(), j.Suspended())
					}
					if len(s.Unfinished(sbA)) != 1 {
						t.Fatalf("Unfinished = %v", s.Unfinished(sbA))
					}
					if got := j.End(Stdout); got != int64(written.Len()) {
						t.Fatalf("stdout end %d, want %d", got, written.Len())
					}
					if err := j.Resume(); err != nil {
						t.Fatal(err)
					}
					j.Append(Stdout, []byte("after the resume\n"))
					written.WriteString("after the resume\n")
					j.Finish(exited)
					got := readAll(t, s, sbA, "c1", Stdout, 0, 7)
					if len(got) != 1 || got[0].from != 0 || got[0].data != written.String() {
						t.Fatalf("output after the resume = %v, want one span of %q", got, written.String())
					}
				})
			})
		}
	}
}

// TestRecoverUnmarkedOtherBootEnds: without the mark a started journal of
// another boot is ended LOST, truncated by the store, as before.
func TestRecoverUnmarkedOtherBootEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		s := mustOpen(t, testOptions(dir))
		j := mustCreate(t, s, Spec{ProcessID: 3})
		j.Start(time.Now())
		j.Append(Stdout, []byte("x"))
		settle()
		opts := testOptions(copyDir(t, dir))
		opts.BootID = "boot-2"
		mustClose(t, s)
		s = mustOpen(t, opts)
		defer mustClose(t, s)
		j = mustGet(t, s, sbA, "c1")
		settle()
		end := j.Status().End
		if end == nil || end.Status != nodev1.CommandStatus_COMMAND_STATUS_LOST || !end.Truncated {
			t.Fatalf("end = %v, want LOST truncated", end)
		}
	})
}
