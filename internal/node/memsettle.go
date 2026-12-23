package node

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"strconv"
	"time"
)

// Before a SuspendVM pauses the guest, the node waits until QEMU's resident
// memory has settled (design §8, "Must for M1"): the guest dropped its page
// cache in PrepareSuspend, and free page reporting gives those pages back to
// the host in batches over a few seconds. A page given back is not in the
// migration stream, so the wait is what keeps the memory snapshot small.

const (
	// rssSettleMax bounds the wait (node.proto: SuspendVM, "at most 30 s").
	rssSettleMax = 30 * time.Second
	// rssSettleWindow is how long the RSS must stay within rssSettleSpread.
	// It must outlast the pauses of free page reporting: the guest kernel
	// waits PAGE_REPORTING_DELAY (2 s) after memory is freed, then reports
	// it in passes, each a part of the free list, 2 s apart; between passes
	// the RSS holds still. A 2 s window fit into such a pause and called a
	// VM settled with gigabytes still unreported (an 8 GiB guest read at
	// 5.8 GiB where reporting went on to 0.7 GiB), so the snapshot held
	// them. 5 s is 2.5
	// times the pause: an RSS that holds still that long has no pass left.
	rssSettleWindow = 5 * time.Second
	// rssSettleEvery is how often the RSS is read.
	rssSettleEvery = 250 * time.Millisecond
	// rssSettleSpread is the allowed spread within the window, in percent of
	// its largest reading.
	rssSettleSpread = 1
)

// rssReader reads a process's resident set size in bytes. Production reads
// /proc/<pid>/status (procRSS); tests script it.
type rssReader interface {
	RSS(pid int) (uint64, error)
}

// procRSS reads VmRSS from /proc/<pid>/status.
type procRSS struct{}

// RSS implements rssReader.
func (procRSS) RSS(pid int) (uint64, error) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, err
	}
	return parseVmRSS(raw)
}

// parseVmRSS returns the VmRSS line of a /proc/<pid>/status in bytes.
func parseVmRSS(status []byte) (uint64, error) {
	sc := bufio.NewScanner(bytes.NewReader(status))
	for sc.Scan() {
		rest, ok := bytes.CutPrefix(sc.Bytes(), []byte("VmRSS:"))
		if !ok {
			continue
		}
		var fields [][]byte
		for f := range bytes.FieldsSeq(rest) {
			fields = append(fields, f)
		}
		if len(fields) != 2 || string(fields[1]) != "kB" {
			return 0, fmt.Errorf("node: malformed VmRSS line %q", sc.Bytes())
		}
		kb, err := strconv.ParseUint(string(fields[0]), 10, 64)
		if err != nil || kb > 1<<53 {
			return 0, fmt.Errorf("node: malformed VmRSS value %q", fields[0])
		}
		return kb << 10, nil
	}
	if err := sc.Err(); err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("node: no VmRSS line")
}

// rssSettle is one wait's parameters; rssSettleDefault are the production
// ones.
type rssSettle struct {
	max, window, every time.Duration
}

var rssSettleDefault = rssSettle{max: rssSettleMax, window: rssSettleWindow, every: rssSettleEvery}

// waitRSSSettled waits until process pid's RSS stayed within 1 % over
// p.window, at most p.max or until ctx ends. It reports whether it settled; a
// timeout is no error (the caller saves anyway, a larger file). An error is a
// failed read: the process is gone or /proc unreadable.
func waitRSSSettled(ctx context.Context, r rssReader, pid int, p rssSettle) (settled bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, p.max)
	defer cancel()
	type sample struct {
		at  time.Time
		rss uint64
	}
	var samples []sample
	tick := time.NewTicker(p.every)
	defer tick.Stop()
	for {
		rss, err := r.RSS(pid)
		if err != nil {
			return false, fmt.Errorf("node: rss of %d: %w", pid, err)
		}
		now := time.Now()
		samples = append(samples, sample{now, rss})
		// Keep the samples of the last window, and the one just before it,
		// which tells that the readings cover the whole window.
		for len(samples) > 1 && now.Sub(samples[1].at) >= p.window {
			samples = samples[1:]
		}
		if now.Sub(samples[0].at) >= p.window {
			lo, hi := samples[0].rss, samples[0].rss
			for _, s := range samples[1:] {
				lo, hi = min(lo, s.rss), max(hi, s.rss)
			}
			if (hi-lo)*100 <= hi*rssSettleSpread {
				return true, nil
			}
		}
		select {
		case <-ctx.Done():
			return false, nil
		case <-tick.C:
		}
	}
}
