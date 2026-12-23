package outjournal

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

// state is what a journal remembers beside its segments. It is only a hint:
// the file is rewritten in place and never synced by itself, so after a host
// crash it can be old or gone. An old one makes the node repeat output that
// was acknowledged and check records it need not; it never claims more than
// was true when it was written.
type state struct {
	gen   uint64
	acked [2]int64
	// Everything up to position syncPos of segment syncSeg is synced, and
	// the streams were at syncOff there. syncSeg 0: nothing is.
	syncSeg   uint32
	syncPos   int64
	syncOff   [2]int64
	truncated bool
}

// The file holds two slots, written in turn, so a torn write leaves the
// older one. They are a sector apart.
const (
	stateSlot = 512
	stateLen  = 72
	stateName = "state"
)

func (st state) encode(seed uint32) []byte {
	le := binary.LittleEndian
	b := make([]byte, 4, stateLen)
	flags := uint32(0)
	if st.truncated {
		flags = 1
	}
	b = le.AppendUint32(b, flags)
	b = le.AppendUint64(b, st.gen)
	b = le.AppendUint64(b, uint64(st.acked[0]))
	b = le.AppendUint64(b, uint64(st.acked[1]))
	b = le.AppendUint64(b, uint64(st.syncSeg))
	b = le.AppendUint64(b, uint64(st.syncPos))
	b = le.AppendUint64(b, uint64(st.syncOff[0]))
	b = le.AppendUint64(b, uint64(st.syncOff[1]))
	b = le.AppendUint64(b, 0)
	le.PutUint32(b, crc32.Update(seed, castagnoli, b[4:]))
	return b
}

func decodeState(b []byte, seed uint32) (state, bool) {
	le := binary.LittleEndian
	if len(b) != stateLen || crc32.Update(seed, castagnoli, b[4:]) != le.Uint32(b) {
		return state{}, false
	}
	i := func(at int) int64 { return int64(le.Uint64(b[at:])) }
	st := state{
		truncated: le.Uint32(b[4:])&1 != 0,
		gen:       le.Uint64(b[8:]),
		acked:     [2]int64{i(16), i(24)},
		syncSeg:   le.Uint32(b[32:]),
		syncPos:   i(40),
		syncOff:   [2]int64{i(48), i(56)},
	}
	ok := st.gen != 0 && st.syncPos >= 0 && le.Uint32(b[36:]) == 0
	for s := range 2 {
		ok = ok && validOffset(st.acked[s]) && validOffset(st.syncOff[s])
	}
	return st, ok
}

// writeState writes st into its slot of the journal in dir.
func writeState(fsys filesystem, dir string, seed uint32, st state) error {
	f, err := fsys.openState(dir + "/" + stateName)
	if err != nil {
		return err
	}
	_, err = f.WriteAt(st.encode(seed), int64(st.gen%2)*stateSlot)
	return errors.Join(err, f.Close())
}

// readState returns the newest valid state of the journal in dir, if any.
func readState(fsys filesystem, dir string, seed uint32) (state, bool, error) {
	f, err := fsys.open(dir + "/" + stateName)
	if err != nil {
		return state{}, false, err
	}
	defer f.Close() // read-only
	var best state
	var found bool
	for slot := range int64(2) {
		b := make([]byte, stateLen)
		n, rerr := f.ReadAt(b, slot*stateSlot)
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			err = errors.Join(err, rerr)
		}
		if st, ok := decodeState(b[:n], seed); ok && st.gen > best.gen {
			best, found = st, true
		}
	}
	return best, found, err
}
