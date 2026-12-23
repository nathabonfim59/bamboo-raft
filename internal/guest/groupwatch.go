package guest

import (
	"errors"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// groupWatcher is one /proc scan shared by every detached process whose
// supervisor waits for its group to end. Each supervisor used to scan all of
// /proc by itself every procGroupPoll, so the cost grew with the number of
// detached processes. The scan loop runs only while somebody watches and ends
// with the last watch.
//
// What a supervisor relies on stays: an unreadable /proc means "alive"; a
// group is over only after procEmptyConfirmations scans in a row that began
// after the watch did; a service's injected groupScan (tests) is asked group
// by group, as before.
type groupWatcher struct {
	mu      sync.Mutex
	watches map[*groupWatch]struct{}
	running bool
	// nextScan numbers the scans: the one that begins next. A watch records
	// the number of the first scan it may count.
	nextScan uint64
}

// groupWatch is one supervisor's wait.
type groupWatch struct {
	pgid  int
	first uint64 // the first scan that began after the watch was added
	empty int    // consecutive empty scans counted so far
	done  chan struct{}
}

// waitGroupEnded returns once the process group pgid has had no live member in
// procEmptyConfirmations scans in a row, each begun after this call.
func (s *Service) waitGroupEnded(pgid int) {
	g := &s.groups
	w := &groupWatch{pgid: pgid, done: make(chan struct{})}
	g.mu.Lock()
	w.first = g.nextScan
	if g.watches == nil {
		g.watches = map[*groupWatch]struct{}{}
	}
	g.watches[w] = struct{}{}
	start := !g.running
	g.running = true
	g.mu.Unlock()
	if start {
		go s.watchGroups()
	}
	<-w.done
}

// watchGroups is the shared scan loop. It is owned by the service and ends
// when no watch is left.
func (s *Service) watchGroups() {
	g := &s.groups
	for {
		g.mu.Lock()
		if len(g.watches) == 0 {
			g.running = false
			g.mu.Unlock()
			return
		}
		n := g.nextScan
		g.nextScan++
		g.mu.Unlock()

		// The scan begins here, after n was taken: a watch added from now on
		// has first > n and does not count this scan.
		s.procMu.Lock()
		injected := s.groupScan
		s.procMu.Unlock()
		if injected != nil {
			s.scanInjected(n, injected)
		} else {
			list := s.listGroups
			if list == nil {
				list = s.liveGroupSet
			}
			live, readable := list()
			g.mu.Lock()
			for w := range g.watches {
				if w.first > n {
					continue
				}
				_, member := live[w.pgid]
				g.count(w, member || !readable) // unreadable: cannot prove emptiness
			}
			g.mu.Unlock()
		}
		time.Sleep(procGroupPoll)
	}
}

// scanInjected counts scan n for every watch with the injected scan, which is
// asked outside g.mu: a test's scan can block.
func (s *Service) scanInjected(n uint64, scan func(int, bool) bool) {
	g := &s.groups
	g.mu.Lock()
	var mine []*groupWatch
	for w := range g.watches {
		if w.first <= n {
			mine = append(mine, w)
		}
	}
	g.mu.Unlock()
	results := make([]bool, len(mine))
	for i, w := range mine {
		results[i] = scan(w.pgid, false)
	}
	g.mu.Lock()
	for i, w := range mine {
		if _, still := g.watches[w]; still {
			g.count(w, results[i])
		}
	}
	g.mu.Unlock()
}

// count takes one scan's answer for w. g.mu is held.
func (g *groupWatcher) count(w *groupWatch, alive bool) {
	if alive {
		w.empty = 0
		return
	}
	w.empty++
	if w.empty >= procEmptyConfirmations {
		delete(g.watches, w)
		close(w.done)
	}
}

// liveGroupSet scans /proc once and returns the process groups that have a
// live (non-zombie) member. ok is false when /proc cannot be read: the caller
// must then treat every group as alive.
func (s *Service) liveGroupSet() (live map[int]struct{}, ok bool) {
	return s.liveGroupSetIn("/proc")
}

// liveGroupSetIn is liveGroupSet for the proc directory dir.
func (s *Service) liveGroupSetIn(dir string) (live map[int]struct{}, ok bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, false
	}
	live = map[int]struct{}{}
	for _, e := range entries {
		if e.Name() == "" || e.Name()[0] < '0' || e.Name()[0] > '9' {
			continue
		}
		data, err := os.ReadFile(dir + "/" + e.Name() + "/stat")
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			continue // ended during the scan: not evidence of life
		}
		if err != nil {
			// Out of descriptors or memory, say: what cannot be read proves
			// nothing, so no group may count as empty.
			return nil, false
		}
		_, rest, found := strings.CutLast(string(data), ")")
		fields := strings.Fields(rest)
		if !found || len(fields) < 3 {
			return nil, false
		}
		pgrp, err := strconv.Atoi(fields[2])
		if err != nil {
			return nil, false
		}
		if fields[0] != "Z" {
			live[pgrp] = struct{}{}
		}
	}
	return live, true
}
