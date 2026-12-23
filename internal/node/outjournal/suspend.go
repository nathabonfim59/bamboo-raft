package outjournal

// Suspended journals (node.proto, "Command output across a memory snapshot").
//
// A detached process whose VM was suspended into a memory snapshot is still
// alive in the snapshot's RAM. Its journal stays open, without an end, and is
// marked suspended: an empty file named suspendedName in the journal's
// directory, made durable with the directory before Suspend returns. A
// restarted store reads the mark back (recoverJournal), so the node can tell
// a journal it must leave open from one whose command it can no longer see.
// The mark is all this package keeps; what a suspended journal means for its
// end is the node's to decide: a memory resume calls Resume and follows the
// command on, any other end of the snapshot finishes the journal LOST.
//
// An ended journal is never suspended, whatever its directory holds.

import (
	"errors"
	"fmt"
	"io/fs"
)

// suspendedName is the mark of a suspended journal.
const suspendedName = "suspended"

// Suspend marks the journal suspended, durably: the mark and the journal's
// directory entry for it are synced before it returns. It is idempotent. A
// journal that ended or was dropped is not marked: ErrEnded.
func (j *Journal) Suspend() error {
	j.mu.Lock()
	gone := j.ended != nil || j.dropped || j.closed
	marked := j.suspended
	j.mu.Unlock()
	if gone {
		return ErrEnded
	}
	if !marked {
		name := j.dir + "/" + suspendedName
		f, err := j.s.fs.create(name)
		switch {
		case errors.Is(err, fs.ErrExist):
		case err != nil:
			return fmt.Errorf("outjournal: suspend %s: %w", j.dir, err)
		default:
			if err := errors.Join(f.Sync(), f.Close()); err != nil {
				return fmt.Errorf("outjournal: suspend %s: %w", j.dir, err)
			}
		}
		if err := j.s.syncPath(j.dir); err != nil {
			return fmt.Errorf("outjournal: suspend %s: %w", j.dir, err)
		}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.ended != nil || j.dropped {
		return ErrEnded
	}
	j.suspended = true
	return nil
}

// Suspended reports whether the journal is marked suspended and has no end.
func (j *Journal) Suspended() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.suspended && j.ended == nil && !j.dropped
}

// Resume removes the suspended mark, durably. A journal without one is left
// as it is.
func (j *Journal) Resume() error {
	j.mu.Lock()
	marked := j.suspended
	j.mu.Unlock()
	if !marked {
		return nil
	}
	if err := j.s.fs.remove(j.dir + "/" + suspendedName); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("outjournal: resume %s: %w", j.dir, err)
	}
	if err := j.s.syncPath(j.dir); err != nil {
		return fmt.Errorf("outjournal: resume %s: %w", j.dir, err)
	}
	j.mu.Lock()
	j.suspended = false
	j.mu.Unlock()
	return nil
}

// suspendMark reports whether the journal in dir carries the suspended mark.
func (s *Store) suspendMark(dir string) (bool, error) {
	_, err := s.fs.size(dir + "/" + suspendedName)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	}
	return false, err
}
