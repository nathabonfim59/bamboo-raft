package jailer

import (
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

// TestReadThreadStatusIsTheCallers reads the status from several threads held at
// once: each must get its own. At most one of them can be the leader.
func TestReadThreadStatusIsTheCallers(t *testing.T) {
	const threads = 4
	var ready, done sync.WaitGroup
	ready.Add(threads)
	for range threads {
		done.Go(func() {
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			ready.Done()
			ready.Wait() // every goroutine holds a thread of its own
			tid := strconv.Itoa(unix.Gettid())
			raw, err := readThreadStatus()
			if err != nil {
				t.Error(err)
				return
			}
			if got, _ := statusField(raw, "Pid"); got != tid {
				t.Errorf("thread %s read the status of thread %s", tid, got)
			}
		})
	}
	done.Wait()
}

// TestDroppedStatusFields: every field has a bad value and a missing line that
// are refused.
func TestDroppedStatusFields(t *testing.T) {
	const good = "Name:\tx\nUid:\t7\t7\t7\t7\nGid:\t7\t7\t7\t7\nGroups:\t \n" +
		"CapInh:\t0000000000000000\nCapPrm:\t0000000000000000\nCapEff:\t0000000000000000\n" +
		"CapBnd:\t0000000000000000\nCapAmb:\t0000000000000000\n"
	check := func(status string) error {
		if err := checkNoCapabilities([]byte(status)); err != nil {
			return err
		}
		return checkDroppedIDs([]byte(status), 7)
	}
	if err := check(good); err != nil {
		t.Fatalf("the good status is refused: %v", err)
	}
	for _, tc := range []struct{ key, bad string }{
		{"Uid", "7\t0\t7\t7"},
		{"Gid", "7\t7\t7\t0"},
		{"Uid", "7\t7\t7"},
		{"Groups", "0"},
		{"CapInh", "0000000000000001"},
		{"CapPrm", "0000000000000001"},
		{"CapEff", "0000000000000001"},
		{"CapBnd", "00000000082c11eb"},
		{"CapAmb", "0000000000000001"},
		{"CapBnd", "none"},
	} {
		var bad, missing strings.Builder
		for line := range strings.Lines(good) {
			if strings.HasPrefix(line, tc.key+":") {
				bad.WriteString(tc.key + ":\t" + tc.bad + "\n")
				continue
			}
			bad.WriteString(line)
			missing.WriteString(line)
		}
		for name, status := range map[string]string{"bad": bad.String(), "missing": missing.String()} {
			if err := check(status); err == nil || !strings.Contains(err.Error(), tc.key) && tc.key != "Groups" {
				t.Errorf("%s %s (%q): %v, want a refusal that names it", tc.key, name, tc.bad, err)
			}
		}
	}
}
