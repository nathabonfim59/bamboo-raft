package node

import (
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

// memsettleReader returns scripted RSS readings, the last one for ever.
type memsettleReader struct {
	mu    sync.Mutex
	rss   []uint64
	err   error
	reads int
}

func (r *memsettleReader) RSS(int) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads++
	if r.err != nil {
		return 0, r.err
	}
	v := r.rss[0]
	if len(r.rss) > 1 {
		r.rss = r.rss[1:]
	}
	return v, nil
}

func TestParseVmRSS(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want uint64
		ok   bool
	}{
		{"normal", "Name:\tqemu\nVmPeak:\t 100 kB\nVmRSS:\t  2048 kB\nRssAnon: 1 kB\n", 2048 << 10, true},
		{"zero", "VmRSS:\t0 kB\n", 0, true},
		{"missing", "Name:\tqemu\n", 0, false},
		{"bad unit", "VmRSS:\t2048 MB\n", 0, false},
		{"bad number", "VmRSS:\tlots kB\n", 0, false},
		{"huge", "VmRSS:\t99999999999999999999 kB\n", 0, false},
	}
	for _, tc := range cases {
		got, err := parseVmRSS([]byte(tc.in))
		if (err == nil) != tc.ok || got != tc.want {
			t.Errorf("%s: %d, %v; want %d, ok %v", tc.name, got, err, tc.want, tc.ok)
		}
	}
}

// TestProcRSSReadsSelf: the production reader reads this process's RSS.
func TestProcRSSReadsSelf(t *testing.T) {
	rss, err := procRSS{}.RSS(os.Getpid())
	if err != nil || rss == 0 {
		t.Fatalf("RSS of self: %d, %v", rss, err)
	}
}

func TestWaitRSSSettled(t *testing.T) {
	p := rssSettle{max: 500 * time.Millisecond, window: 20 * time.Millisecond, every: 2 * time.Millisecond}
	falling := []uint64{8 << 30, 7 << 30, 6 << 30, 5 << 30, 4 << 30, 3 << 30, 2 << 30, 1 << 30}
	cases := []struct {
		name    string
		r       *memsettleReader
		settled bool
		err     bool
	}{
		{"stable", &memsettleReader{rss: []uint64{1 << 30}}, true, false},
		{"falls then settles", &memsettleReader{rss: falling}, true, false},
		{"within one percent", &memsettleReader{rss: []uint64{1000 << 20, 1005 << 20, 998 << 20, 1003 << 20}}, true, false},
		{"never settles", &memsettleReader{rss: zigzag(1000)}, false, false},
		{"unreadable", &memsettleReader{err: errors.New("no such process")}, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			settled, err := waitRSSSettled(t.Context(), tc.r, 1, p)
			if settled != tc.settled || (err != nil) != tc.err {
				t.Fatalf("settled %v, %v; want %v, error %v", settled, err, tc.settled, tc.err)
			}
			took := time.Since(start)
			if tc.settled && took < p.window {
				t.Errorf("settled after %s, before a whole window", took)
			}
			if !tc.err && took > p.max+200*time.Millisecond {
				t.Errorf("took %s, bound %s", took, p.max)
			}
		})
	}
}

// memsettleReportingReader models a guest's free page reporting as QEMU's RSS
// shows it (G1, run 1 vs run 3's diagnostic): after the guest frees memory the
// kernel waits PAGE_REPORTING_DELAY (2 s), reports a part of the free list
// (a budget of about 1/16 of it per pass), and schedules the next pass 2 s
// later; a pass takes milliseconds. RSS is flat for gap, then falls by step,
// passes times, then holds at floor. Time runs from the first read.
type memsettleReportingReader struct {
	mu                 sync.Mutex
	first              time.Time
	gap                time.Duration
	start, step, floor uint64
	passes             int
}

func (r *memsettleReportingReader) RSS(int) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.first.IsZero() {
		r.first = time.Now()
	}
	done := min(int(time.Since(r.first)/r.gap), r.passes)
	return max(r.start-uint64(done)*r.step, r.floor), nil
}

// TestWaitRSSSettledOutlastsReportingPasses: with the node's own settle
// bounds (rssSettleDefault), the wait must not call the RSS settled in the
// flat gap between two reporting passes, while most of the freed memory is
// still unreported: when it reports settled, the RSS must be the floor. Time
// is scaled down 10x for the test (the bounds and the kernel's gap alike);
// the gap is the kernel's 2 s delay plus 400 ms for the pass and scheduling.
// A 2 s window fits into such a gap and settles at the first one (run 1's
// 5812 MiB read where run 3's diagnostic reached 703 MiB); the window must
// be longer than the gap.
func TestWaitRSSSettledOutlastsReportingPasses(t *testing.T) {
	const scale = 10
	p := rssSettle{
		max:    rssSettleDefault.max / scale,
		window: rssSettleDefault.window / scale,
		every:  rssSettleDefault.every / scale,
	}
	r := &memsettleReportingReader{
		gap:    (2*time.Second + 400*time.Millisecond) / scale,
		start:  6 << 30,
		step:   1 << 30,
		floor:  1 << 30,
		passes: 5, // 6 GiB - 5 x 1 GiB: the floor after the 5th pass
	}
	if total := time.Duration(r.passes)*r.gap + p.window; total >= p.max {
		t.Fatalf("the model (%v of passes and one window) does not fit in the wait's bound %v", total, p.max)
	}
	settled, err := waitRSSSettled(t.Context(), r, 1, p)
	if err != nil {
		t.Fatal(err)
	}
	rss, _ := r.RSS(1)
	r.mu.Lock()
	took := time.Since(r.first)
	r.mu.Unlock()
	if !settled {
		t.Fatalf("did not settle within %v (scaled); RSS %d MiB", p.max, rss>>20)
	}
	if rss != r.floor {
		t.Errorf("settled after %v (scaled 1/%d) at RSS %d MiB, while reporting was still on its way to %d MiB: window %v (scaled) fits into the %v gap between two passes",
			took.Round(time.Millisecond), scale, rss>>20, r.floor>>20, p.window, r.gap)
	}
}

// zigzag alternates 10 % apart, n readings.
func zigzag(n int) []uint64 {
	out := make([]uint64, n)
	for i := range out {
		out[i] = 1 << 30
		if i%2 == 1 {
			out[i] += 100 << 20
		}
	}
	return out
}
