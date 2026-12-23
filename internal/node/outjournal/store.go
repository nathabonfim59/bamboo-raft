package outjournal

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

const (
	block = 4096
	// maxSegment is the most a segment file grows to, its end aside.
	maxSegment = 8 << 20
	// journalCost is what a journal takes before its output needs a second
	// block: the directory, meta.json, state and a segment's first block.
	journalCost = 4 * block
	// syncEvery is how long written output may stay unsynced.
	syncEvery = time.Second
)

func blocksOf(n int64) int64 { return (n + block - 1) / block }

// Store keeps the journals of a node. Its methods are safe for concurrent
// use. One goroutine, ended by Close, syncs and deletes files.
//
// Locks are taken in the order Journal.mu, Store.mu. Nothing is synced under
// either; under Store.mu there is no I/O at all.
type Store struct {
	opts   Options
	fs     filesystem
	log    *slog.Logger
	segMax int64
	bufs   sync.Pool // *[]byte, bufLen long

	mu        sync.Mutex
	closed    bool
	sandboxes map[string]*sandbox
	used      int64 // output, in bytes of whole blocks
	meta      int64 // fixed costs
	order     uint64
	drops     uint64
	waiters   map[*waiter]struct{}
	watches   map[*Watch]struct{}
	collect   collectHub // collect.go; the zero value is ready

	// Work of the syncer.
	dirty  map[*Journal]struct{} // for the next tick
	urgent []*Journal            // for now
	trash  []trash
	wake   chan struct{}
	quit   chan struct{}
	done   chan struct{}
	// trashMu is held while the syncer deletes a dropped journal, so that
	// Erase can wait for it. It is taken before mu.
	trashMu sync.Mutex
}

// sandbox is what the store holds of one sandbox. Guarded by Store.mu.
type sandbox struct {
	id       string
	journals map[string]*Journal // by command id, also while being created
	used     int64
	meta     int64
	creating int
	erasing  int
	idle     chan struct{} // closed when creating drops to 0; nil without a waiter

	// What Open could not read and left for the next start; the one place that
	// says so (see ErrUnreadable). Erase clears both when it removed the files.
	unlisted bool                // the sandbox's directory could not be listed
	unread   map[string]struct{} // commands whose journal could not be read
}

// trash is a dropped journal whose files are still there.
type trash struct {
	sb   *sandbox
	path string
	used int64
}

// waiter is a WaitRoom call.
type waiter struct {
	j  *Journal
	ch chan struct{} // closed to wake it
}

// Open opens the store in opts.Dir and recovers the journals in it. Those of
// commands that did not end are in Unfinished; the caller goes on with them
// or finishes them. After a host crash the store itself finishes every
// started command as LOST, with what verifiably reached the disk. A journal
// that is damaged beyond use is moved aside and logged. One that can't be read
// because of an I/O error is logged and left alone for the next Open: until
// then it takes space, its command id stays taken and Read answers
// ErrUnreadable for it. So it does for every command of a sandbox whose
// directory could not be listed, except those the store has a journal for.
func Open(opts Options) (*Store, error) {
	fsys, err := openRootFS(opts.Dir)
	if err != nil {
		return nil, fmt.Errorf("outjournal: open: %w", err)
	}
	s, err := open(opts, fsys)
	if err != nil {
		return nil, errors.Join(err, fsys.close())
	}
	return s, nil
}

func open(opts Options, fsys filesystem) (*Store, error) {
	if opts.MaxSandboxBytes == 0 {
		opts.MaxSandboxBytes = opts.MaxBytes / 4
	}
	switch {
	case opts.MaxBytes > maxOffset:
		return nil, fmt.Errorf("outjournal: MaxBytes %d is too large", opts.MaxBytes)
	case opts.MaxSandboxBytes > opts.MaxBytes:
		return nil, fmt.Errorf("outjournal: MaxSandboxBytes %d is above MaxBytes %d", opts.MaxSandboxBytes, opts.MaxBytes)
	case opts.MaxSandboxBytes < MinSandboxBytes:
		return nil, fmt.Errorf("outjournal: MaxSandboxBytes %d is below %d", opts.MaxSandboxBytes, MinSandboxBytes)
	case opts.BootID == "":
		return nil, errors.New("outjournal: no boot id")
	case opts.Log == nil:
		return nil, errors.New("outjournal: no logger")
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	s := &Store{
		opts:      opts,
		fs:        fsys,
		log:       opts.Log,
		segMax:    min(maxSegment, int64(opts.MaxSandboxBytes/8)/block*block),
		bufs:      sync.Pool{New: func() any { return new(make([]byte, bufLen)) }},
		sandboxes: map[string]*sandbox{},
		waiters:   map[*waiter]struct{}{},
		watches:   map[*Watch]struct{}{},
		dirty:     map[*Journal]struct{}{},
		wake:      make(chan struct{}, 1),
		quit:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	if err := s.recover(); err != nil {
		return nil, err
	}
	go s.run()
	return s, nil
}

// checkIDs guards every path made from ids.
func checkIDs(sandbox, command string) error {
	if !ids.ValidSandbox(sandbox) {
		return fmt.Errorf("%w: sandbox %q", ErrBadID, sandbox)
	}
	if !validCommand(command) {
		return fmt.Errorf("%w: command %q", ErrBadID, command)
	}
	return nil
}

// ValidCommandID reports whether id can name a command's journal: what
// node.proto allows as a command_id.
func ValidCommandID(id string) bool { return validCommand(id) }

func validCommand(id string) bool {
	return len(id) >= 1 && len(id) <= 64 && !strings.ContainsFunc(id, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-')
	})
}

// Create makes the journal of a command that is about to start. Follow it
// with Start once the command runs, or with Abandon when it could not start.
// It syncs nothing: a host crash can lose a journal that is younger than a
// second. It works with the store at its bounds for output, but not above
// the ceiling for the number of journals (ErrFull).
func (s *Store) Create(spec Spec) (*Journal, error) {
	if err := checkIDs(spec.Sandbox, spec.Command); err != nil {
		return nil, err
	}
	j := newJournal(s, spec)
	j.created = s.opts.Now().UnixMilli()

	s.mu.Lock()
	sb, err := s.admitLocked(j)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}

	err = s.makeFiles(j)

	// Store.mu alone: nobody else can reach j yet.
	s.mu.Lock()
	defer s.mu.Unlock()
	if sb.creating--; sb.creating == 0 && sb.idle != nil {
		close(sb.idle)
		sb.idle = nil
	}
	if err == nil && s.closed {
		err = ErrClosed // the directory is harmless: an unstarted journal
	}
	if err != nil {
		delete(sb.journals, spec.Command)
		sb.meta -= journalCost
		s.meta -= journalCost
		s.forgetLocked(sb)
		return nil, err
	}
	j.creating = false
	j.dirty = true
	s.enqueueLocked(j, false)
	return j, nil
}

// admitLocked reserves j's ids and its fixed cost.
func (s *Store) admitLocked(j *Journal) (*sandbox, error) {
	if s.closed {
		return nil, ErrClosed
	}
	sb := s.sandboxLocked(j.spec.Sandbox)
	err := func() error {
		if sb.erasing > 0 {
			return ErrErasing
		}
		if sb.journals[j.spec.Command] != nil {
			return fmt.Errorf("%w: command %s", ErrExists, j.spec.Command)
		}
		if j.spec.ProcessID != 0 {
			for _, o := range sb.journals {
				if o.spec.ProcessID == j.spec.ProcessID {
					return fmt.Errorf("%w: process %d is command %s", ErrExists, j.spec.ProcessID, o.spec.Command)
				}
			}
		}
		if sb.meta+journalCost > int64(s.opts.MaxSandboxBytes/4) || s.meta+journalCost > int64(s.opts.MaxBytes/4) {
			return ErrFull
		}
		return nil
	}()
	if err != nil {
		s.forgetLocked(sb)
		return nil, err
	}
	s.addLocked(sb, j)
	j.creating = true
	sb.creating++
	return sb, nil
}

// addLocked puts j into sb and counts its fixed cost.
func (s *Store) addLocked(sb *sandbox, j *Journal) {
	s.order++
	j.order = s.order
	j.sb = sb
	sb.journals[j.spec.Command] = j
	sb.meta += journalCost
	s.meta += journalCost
}

// makeFiles creates j's directory and meta.json. On an error it leaves
// nothing that Open would take for a journal.
func (s *Store) makeFiles(j *Journal) error {
	var err error
	// The sandbox's directory goes away with its last journal, which can be
	// right now.
	for range 100 {
		if err = s.fs.mkdir(j.spec.Sandbox); err != nil && !errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("outjournal: create: %w", err)
		}
		if err = s.fs.mkdir(j.dir); !errors.Is(err, fs.ErrNotExist) {
			break
		}
	}
	if errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("%w: %s is on the disk", ErrExists, j.dir)
	}
	if err != nil {
		return fmt.Errorf("outjournal: create: %w", err)
	}
	if err := j.writeMeta(metaName); err != nil {
		if rerr := s.fs.removeAll(j.dir); rerr != nil {
			s.log.Error("output journal: can't remove a failed journal", "dir", j.dir, "error", rerr)
		}
		return fmt.Errorf("outjournal: create: %w", err)
	}
	return nil
}

// Get returns the journal of a command.
func (s *Store) Get(sandbox, command string) (*Journal, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sb := s.sandboxes[sandbox]; sb != nil {
		if j := sb.journals[command]; j != nil && !j.creating {
			return j, true
		}
	}
	return nil, false
}

// ByProcess returns the journal of a detached process.
func (s *Store) ByProcess(sandbox string, processID uint32) (*Journal, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sb := s.sandboxes[sandbox]; sb != nil && processID != 0 {
		for _, j := range sb.journals {
			if j.spec.ProcessID == processID && !j.creating {
				return j, true
			}
		}
	}
	return nil, false
}

// Unfinished returns the journals without an end, unstarted ones included,
// oldest first: a sandbox's, or with "" all.
func (s *Store) Unfinished(sandbox string) []*Journal {
	return slices.DeleteFunc(s.all(sandbox), (*Journal).Ended)
}

// all returns a sandbox's journals, or with "" all, in order of creation.
func (s *Store) all(sandbox string) []*Journal {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*Journal
	for id, sb := range s.sandboxes {
		if sandbox != "" && sandbox != id {
			continue
		}
		for _, j := range sb.journals {
			if !j.creating {
				out = append(out, j)
			}
		}
	}
	slices.SortFunc(out, func(a, b *Journal) int { return cmp.Compare(a.order, b.order) })
	return out
}

// Bytes is the disk space the journals use now, fixed costs included.
func (s *Store) Bytes() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(s.used + s.meta)
}

// Erase drops every journal of a sandbox and removes what the store's
// directory holds of it, copies that were moved aside included. Then it looks
// again and returns how many files and directories are left; only 0 without
// an error proves the erase. Create fails with ErrErasing meanwhile.
func (s *Store) Erase(ctx context.Context, sandboxID string) (remaining int, err error) {
	if !ids.ValidSandbox(sandboxID) {
		return 0, fmt.Errorf("%w: sandbox %q", ErrBadID, sandboxID)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, ErrClosed
	}
	sb := s.sandboxLocked(sandboxID)
	sb.erasing++
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		sb.erasing--
		s.forgetLocked(sb)
	}()
	for sb.creating > 0 {
		if sb.idle == nil {
			sb.idle = make(chan struct{})
		}
		idle := sb.idle
		s.mu.Unlock()
		select {
		case <-idle:
		case <-ctx.Done():
			return 0, context.Cause(ctx)
		}
		s.mu.Lock()
	}
	journals := slices.Collect(maps.Values(sb.journals))
	s.mu.Unlock()
	for _, j := range journals {
		j.Discard()
	}
	if err := s.awaitSenders(ctx, sandboxID); err != nil {
		return 0, err
	}
	// From here on only the syncer, deleting a dropped journal, still works
	// in this directory. Holding its lock keeps the counts right.
	s.trashMu.Lock()
	defer s.trashMu.Unlock()
	names, err := s.fs.readDir(sandboxID)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, fmt.Errorf("outjournal: erase: %w", err)
	}
	for _, e := range names {
		if ctx.Err() != nil {
			return 0, context.Cause(ctx)
		}
		if err := s.fs.removeAll(sandboxID + "/" + e.Name()); err != nil {
			s.log.Error("output journal: erase", "path", sandboxID+"/"+e.Name(), "error", err)
		}
	}
	if err := s.fs.remove(sandboxID); err != nil && !errors.Is(err, fs.ErrNotExist) {
		s.log.Error("output journal: erase", "path", sandboxID, "error", err)
	}
	if err := s.syncPath("."); err != nil {
		return 0, fmt.Errorf("outjournal: erase: %w", err)
	}
	remaining, blocks, err := s.walk(sandboxID)
	if err != nil {
		return 0, fmt.Errorf("outjournal: erase: look again: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.trash = slices.DeleteFunc(s.trash, func(t trash) bool { return t.sb == sb })
	s.meta -= sb.meta
	sb.meta = 0
	s.chargeLocked(sb, blocks*block-sb.used)
	if remaining == 0 {
		sb.unlisted, sb.unread = false, nil // the files are gone: not found, not unreadable
	}
	return remaining, nil
}

// walk counts what is at and below name, and the blocks it takes.
func (s *Store) walk(name string) (n int, blocks int64, err error) {
	entries, err := s.fs.readDir(name)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	n, blocks = 1, 1
	for _, e := range entries {
		path := name + "/" + e.Name()
		if e.IsDir() {
			dn, db, err := s.walk(path)
			if err != nil {
				return 0, 0, err
			}
			n, blocks = n+dn, blocks+db
			continue
		}
		n++
		if size, err := s.fs.size(path); err == nil {
			blocks += blocksOf(size)
		}
	}
	return n, blocks, nil
}

// Close syncs what was written, stops the syncer and closes every file.
// Journals take nothing afterwards: end or detach the writers first. It
// returns an error when something written could not be synced.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		<-s.done
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	journals := s.all("")
	for _, j := range journals {
		j.mu.Lock()
		j.closed = true
		j.mu.Unlock()
		s.wakeJournal(j)
	}
	close(s.quit)
	<-s.done
	var err error
	for _, j := range journals {
		err = errors.Join(err, j.closeFiles())
	}
	return errors.Join(err, s.fs.close())
}

// --- Accounting. Callers of the Locked functions hold s.mu. ---

func (s *Store) sandboxLocked(id string) *sandbox {
	sb := s.sandboxes[id]
	if sb == nil {
		sb = &sandbox{id: id, journals: map[string]*Journal{}}
		s.sandboxes[id] = sb
	}
	return sb
}

// unreadLocked reports whether Open left the journal of a command for the next
// start without having it in the store: Read answers ErrUnreadable.
func (s *Store) unreadLocked(sandbox, command string) bool {
	sb := s.sandboxes[sandbox]
	if sb == nil || sb.journals[command] != nil {
		return false
	}
	_, ok := sb.unread[command]
	return sb.unlisted || ok
}

// markUnreadLocked remembers that a command's journal was left unread, or with
// an empty command that the sandbox's directory could not be listed.
func (s *Store) markUnreadLocked(sb *sandbox, command string) {
	if command == "" {
		sb.unlisted = true
		return
	}
	if sb.unread == nil {
		sb.unread = map[string]struct{}{}
	}
	sb.unread[command] = struct{}{}
}

// forgetLocked drops an entry that holds nothing, and no memory of unread
// journals.
func (s *Store) forgetLocked(sb *sandbox) {
	if len(sb.journals) == 0 && sb.used == 0 && sb.meta == 0 && sb.creating == 0 && sb.erasing == 0 &&
		!sb.unlisted && len(sb.unread) == 0 && s.sandboxes[sb.id] == sb {
		delete(s.sandboxes, sb.id)
	}
}

// freeLocked is how many more blocks of output sb may take.
func (s *Store) freeLocked(sb *sandbox) int64 {
	return max(0, min(int64(s.opts.MaxBytes)-s.used, int64(s.opts.MaxSandboxBytes)-sb.used)/block)
}

// chargeLocked adds n bytes to what sb uses, less when n is negative, and
// wakes the followers that can go on.
func (s *Store) chargeLocked(sb *sandbox, n int64) {
	sb.used += n
	s.used += n
	if n >= 0 {
		return
	}
	for w := range s.waiters {
		if s.freeLocked(w.j.sb) > 0 {
			close(w.ch)
			delete(s.waiters, w)
		}
	}
}

// wakeJournal wakes the WaitRoom calls of one journal.
func (s *Store) wakeJournal(j *Journal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for w := range s.waiters {
		if w.j == j {
			close(w.ch)
			delete(s.waiters, w)
		}
	}
}
