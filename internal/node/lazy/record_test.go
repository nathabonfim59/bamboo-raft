package lazy

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

func recordIsFinal(r *Recorder) bool {
	select {
	case <-r.Final():
		return true
	default:
		return false
	}
}

func recordWantOrder(t *testing.T, r *Recorder, want []uint32, wantFinal bool) {
	t.Helper()
	got, final := r.Order()
	if !slices.Equal(got, want) || final != wantFinal {
		t.Fatalf("Order = %v final=%v, want %v final=%v", got, final, want, wantFinal)
	}
	if recordIsFinal(r) != final {
		t.Fatalf("Final channel closed = %v, Order says final=%v", recordIsFinal(r), final)
	}
}

func TestRecorderNoteRules(t *testing.T) {
	// 0 data, 1 zero, 2 unlisted, 3 data, 4 data, 5 data.
	m := stateTestManifest(t, "dz-ddd")
	synctest.Test(t, func(t *testing.T) {
		r := recordNew(t, m, time.Minute, nil, false)
		r.Note(0) // before Begin
		recordWantOrder(t, r, nil, false)
		r.Begin()
		r.Begin() // idempotent
		r.Note(4)
		r.Note(1)  // zero entry
		r.Note(2)  // not listed
		r.Note(99) // past the disk
		r.Note(4)  // repeat
		r.Note(0)
		recordWantOrder(t, r, []uint32{4, 0}, false)
		r.Finish()
		r.Note(3) // after final
		recordWantOrder(t, r, []uint32{4, 0}, true)
		r.Finish() // idempotent
		recordWantOrder(t, r, []uint32{4, 0}, true)
	})
}

func TestRecorderOrderIsACopy(t *testing.T) {
	m := stateTestManifest(t, "ddd")
	synctest.Test(t, func(t *testing.T) {
		r := recordNew(t, m, time.Minute, nil, false)
		r.Begin()
		r.Note(1)
		got, _ := r.Order()
		got[0] = 2
		recordWantOrder(t, r, []uint32{1}, false)
		r.Finish()
	})
}

func TestRecorderWindow(t *testing.T) {
	m := stateTestManifest(t, "dddd")
	synctest.Test(t, func(t *testing.T) {
		r := recordNew(t, m, time.Minute, nil, false)
		time.Sleep(time.Hour) // the window runs from Begin, not from creation
		recordWantOrder(t, r, nil, false)
		r.Begin()
		time.Sleep(59 * time.Second)
		r.Note(2)
		recordWantOrder(t, r, []uint32{2}, false)
		r.Begin() // does not restart the window
		time.Sleep(time.Second)
		synctest.Wait()
		r.Note(3) // too late
		recordWantOrder(t, r, []uint32{2}, true)
	})
}

func TestRecorderPause(t *testing.T) {
	m := stateTestManifest(t, "dddd")
	synctest.Test(t, func(t *testing.T) {
		r := recordNew(t, m, time.Minute, nil, false)
		r.Begin()
		r.Note(0)
		r.Pause()
		r.Pause()
		r.Note(1) // ignored: paused
		r.Resume()
		r.Note(1) // still paused once
		r.Resume()
		r.Resume() // extra Resume does not go negative
		r.Note(2)
		recordWantOrder(t, r, []uint32{0, 2}, false)

		// Pausing does not extend the window.
		r.Pause()
		time.Sleep(time.Minute)
		synctest.Wait()
		recordWantOrder(t, r, []uint32{0, 2}, true)
		r.Resume()
		r.Note(3)
		recordWantOrder(t, r, []uint32{0, 2}, true)
	})
}

func TestRecorderFinalWhenEveryDataEntryIsRead(t *testing.T) {
	m := stateTestManifest(t, "dzd-d")
	synctest.Test(t, func(t *testing.T) {
		r := recordNew(t, m, time.Hour, nil, false)
		r.Begin()
		r.Note(0)
		r.Note(2)
		recordWantOrder(t, r, []uint32{0, 2}, false)
		r.Note(4)
		recordWantOrder(t, r, []uint32{0, 2, 4}, true)
	})
}

func TestRecorderCap(t *testing.T) {
	kinds := make([]byte, MaxReadOrder+10)
	for i := range kinds {
		kinds[i] = 'd'
	}
	m := stateTestManifest(t, string(kinds))
	synctest.Test(t, func(t *testing.T) {
		r := recordNew(t, m, time.Hour, nil, false)
		r.Begin()
		for i := range MaxReadOrder - 1 {
			r.Note(uint32(i))
		}
		recordWantOrderLen(t, r, MaxReadOrder-1, false)
		r.Note(uint32(MaxReadOrder + 5))
		recordWantOrderLen(t, r, MaxReadOrder, true)
		r.Note(uint32(MaxReadOrder + 6))
		recordWantOrderLen(t, r, MaxReadOrder, true)
	})
}

func recordWantOrderLen(t *testing.T, r *Recorder, n int, final bool) {
	t.Helper()
	got, f := r.Order()
	if len(got) != n || f != final {
		t.Fatalf("Order has %d entries final=%v, want %d final=%v", len(got), f, n, final)
	}
}

func TestRecorderRestored(t *testing.T) {
	m := stateTestManifest(t, "dzdddd")
	t.Run("final", func(t *testing.T) {
		r := recordNew(t, m, time.Hour, []uint32{3, 0}, true)
		r.Begin()
		r.Note(2)
		recordWantOrder(t, r, []uint32{3, 0}, true)
	})
	t.Run("not final continues", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := recordNew(t, m, time.Minute, []uint32{3, 0}, false)
			recordWantOrder(t, r, []uint32{3, 0}, false)
			r.Note(2) // before Begin
			r.Begin()
			r.Note(3) // already recorded
			r.Note(5)
			recordWantOrder(t, r, []uint32{3, 0, 5}, false)
			time.Sleep(time.Minute)
			synctest.Wait()
			recordWantOrder(t, r, []uint32{3, 0, 5}, true)
		})
	})
	t.Run("already complete", func(t *testing.T) {
		r := recordNew(t, m, time.Hour, []uint32{5, 4, 3, 2, 0}, false)
		recordWantOrder(t, r, []uint32{5, 4, 3, 2, 0}, true)
	})
	t.Run("no data entries", func(t *testing.T) {
		r := recordNew(t, stateTestManifest(t, "zz-"), time.Hour, nil, false)
		recordWantOrder(t, r, nil, true)
	})
	t.Run("bad initial entries are refused", func(t *testing.T) {
		tooMany := make([]uint32, MaxReadOrder+1)
		tests := []struct {
			name    string
			initial []uint32
		}{
			{"zero entry", []uint32{3, 1}},
			{"unlisted", []uint32{3, 99}},
			{"past the disk", []uint32{3, 1 << 31}},
			{"repeat", []uint32{3, 0, 3}},
			{"too many", tooMany},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				if r, err := NewRecorder(m, time.Hour, tt.initial, false); err == nil {
					r.Finish()
					t.Fatal("NewRecorder accepted the initial order")
				}
			})
		}
	})
}

func TestRecorderFinishBeforeBegin(t *testing.T) {
	m := stateTestManifest(t, "dd")
	r := recordNew(t, m, time.Hour, nil, false)
	r.Finish()
	r.Begin() // no timer once final
	r.Note(0)
	recordWantOrder(t, r, nil, true)
}

// recordNew is NewRecorder for tests whose arguments are valid.
func recordNew(t testing.TB, m *snapformat.Manifest, window time.Duration, initial []uint32, final bool) *Recorder {
	t.Helper()
	r, err := NewRecorder(m, window, initial, final)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
