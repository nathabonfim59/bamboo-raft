package outjournal

// Watch tells the collector which journals have news, without polling and
// without a pass over the others.
type Watch struct {
	s  *Store
	ch chan struct{}
	// Guarded by s.mu.
	pending []*Journal
	has     map[*Journal]struct{}
}

// Watch starts a watch. Its first Take returns every journal whose start is
// synced. Several watches can exist; each sees everything.
func (s *Store) Watch() *Watch {
	w := &Watch{s: s, ch: make(chan struct{}, 1), has: map[*Journal]struct{}{}}
	s.mu.Lock()
	s.watches[w] = struct{}{}
	s.mu.Unlock()
	// Registered first, so news during this pass is not lost; seeing a
	// journal twice is harmless.
	for _, j := range s.all("") {
		j.mu.Lock()
		j.notifyLocked()
		j.mu.Unlock()
	}
	return w
}

// C has a value when Take has something to return.
func (w *Watch) C() <-chan struct{} { return w.ch }

// Take returns the journals that changed since the last call, each once, in
// the order of their first change: more output or the end is synced, an ack
// moved, the journal was dropped. Read the news with Journal.Status.
func (w *Watch) Take() []*Journal {
	w.s.mu.Lock()
	defer w.s.mu.Unlock()
	out := w.pending
	w.pending = nil
	clear(w.has)
	return out
}

// Close ends the watch.
func (w *Watch) Close() {
	w.s.mu.Lock()
	defer w.s.mu.Unlock()
	delete(w.s.watches, w)
}

// notifyLocked reports news of j to the watches. Nothing is reported before
// the command's start is synced. Callers hold j.mu.
func (j *Journal) notifyLocked() {
	if j.syncSeg == 0 {
		return
	}
	j.s.mu.Lock()
	defer j.s.mu.Unlock()
	for w := range j.s.watches {
		if _, ok := w.has[j]; ok {
			continue
		}
		w.has[j] = struct{}{}
		w.pending = append(w.pending, j)
		select {
		case w.ch <- struct{}{}:
		default:
		}
	}
}
